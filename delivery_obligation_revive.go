package panewire

// The one revived copy of an obligation whose text was never typed
// (awaitsIdleWake; hk 6820, hk 4289 T3, hk 11019). An idle wake only asks for
// it, on the obligation; the next pass takes it. The request and the copy are
// both durable, so a restart between them loses neither, and revived bounds the
// row to one such copy in its life. A copy a dialog refused typed nothing and is
// not counted.

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

const (
	// obligationReviveBackoff is the wait after a revived copy before the row
	// is read again. It is also how long an untaken request holds back the next
	// row of the pane, so one that cannot be queued does not starve the rest.
	obligationReviveBackoff = 5 * time.Minute
	// obligationReviveRecheck is the wait for a revive the node's own hold, an
	// open send or a registration still blocks. Each of these clears in moments.
	obligationReviveRecheck = 10 * time.Second
)

// dropWindowOpen reports whether a working-expired drop recorded at
// droppedAtMillis is inside the replay window. A revive's age is counted from
// the drop, not the receipt, since the node held the row up to
// relay.cmd_hold_max.
func dropWindowOpen(now time.Time, droppedAtMillis int64) bool {
	return now.Sub(time.UnixMilli(droppedAtMillis)) <= relayReplayMaxAge
}

// revivable reports whether a requested revive may still take its copy: it has
// not been taken, the text is not maybe typed, the lane's job has not ended,
// and the drop window is open.
func (o openObligation) revivable(now time.Time) bool {
	class := classifyObligationFault(o.fault)
	return o.reviveRequested > 0 && o.revived == 0 &&
		(class == obligationWorkingExpired || class == obligationSafe) &&
		dropWindowOpen(now, o.lastFaultAt)
}

// requestObligationRevive asks for the revived copy of one row: the oldest
// untyped row (awaitsIdleWake) of the pane still inside its window. lanes are
// the lanes routed to the pane, and childLanes the lanes whose parent is one of
// them, for the job reports typed into a parent. A lane.event qualifies for
// either untyped fault. A job.* report qualifies only when the account choice
// refused it (hk 11019): its working expiry has no revive (hk 6935). While a
// recent request among them is untaken no further row is asked for, so two
// rows are not queued into one idle turn. It reports whether a row was marked.
func (s *laneInboxStore) requestObligationRevive(parent context.Context, lanes []string, now time.Time, childLanes ...string) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	var args []any
	in := func(values []string) string {
		for _, value := range values {
			args = append(args, value)
		}
		return `IN (` + strings.TrimSuffix(strings.Repeat("?,", len(values)), ",") + `)`
	}
	// untyped holds the faults of a row that typed nothing; dialogs are those
	// that are a dialog refusal. Every IN list below is sized by its own values,
	// so a new dialog fault is one entry here (hk 12534).
	untyped := []string{relayDroppedWorkingExpired, relayDroppedAccountPrompt, relayDroppedAgyQuotaDialog, relayDroppedOmpDialog}
	dialogs := untyped[1:]
	rows := `(kind='lane.event' AND fault ` + in(untyped) + ` AND lane ` + in(lanes) + `)`
	rows += ` OR (fault ` + in(dialogs) + ` AND kind<>'lane.event' AND kind NOT ` + in(parentRoutedKinds) + ` AND lane ` + in(lanes) + `)`
	if len(childLanes) > 0 {
		rows += ` OR (fault ` + in(dialogs) + ` AND kind ` + in(parentRoutedKinds) + ` AND lane ` + in(childLanes) + `)`
	}
	dialogMarks := strings.TrimSuffix(strings.Repeat("?,", len(dialogs)), ",")
	// A revived copy refused at a dialog typed nothing, so its row gets the
	// revive back (hk 11019, hk 11940). The refusal is read from the row, whose
	// fault was recorded after the copy was taken (hk 11028): a failed write
	// here is made again at the next wake, which no report or drop has to repeat.
	if _, err := s.db.ExecContext(ctx, s.q(`UPDATE delivery_obligations
		SET revived=0,revive_requested=0,labelled=CASE WHEN labelled>0 THEN labelled-1 ELSE 0 END
		WHERE revived=1 AND fault IN (`+dialogMarks+`) AND revive_requested>0 AND last_fault_at>revive_requested AND `+obligationOpen+` AND (`+rows+`)`),
		append(anyStrings(dialogs), args...)...); err != nil {
		return false, err
	}
	eligible := obligationOpen + ` AND revived=0 AND (` + rows + `)`
	var pending int
	if err := s.db.QueryRowContext(ctx, s.q(`SELECT count(*) FROM delivery_obligations WHERE `+eligible+` AND revive_requested>?`),
		append(args, now.Add(-obligationReviveBackoff).UnixMilli())...).Scan(&pending); err != nil || pending > 0 {
		return false, err
	}
	var id int64
	err := s.db.QueryRowContext(ctx, s.q(`SELECT id FROM delivery_obligations WHERE `+eligible+` AND revive_requested=0 AND last_fault_at>=? ORDER BY relay_id,id LIMIT 1`),
		append(args, now.Add(-relayReplayMaxAge).UnixMilli())...).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	// next_at=0 puts the row at the head of the next pass.
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE delivery_obligations SET revive_requested=?,next_at=0,updated_at=?
		WHERE id=? AND fault IN (`+strings.TrimSuffix(strings.Repeat("?,", len(untyped)), ",")+`) AND revived=0 AND revive_requested=0 AND `+obligationOpen),
		append([]any{now.UnixMilli(), now.UnixMilli(), id}, anyStrings(untyped)...)...)
	if err != nil {
		return false, err
	}
	count, err := s.dialect.rowsMatched(result)
	return count == 1, err
}

// spendObligationRevive claims the one revived copy with a compare-and-swap,
// before any handoffkeep call or queue operation. It leaves spent alone: the
// revive is not a budget retry, so a spent budget does not refuse it.
//
// revive_requested becomes the time of the take, so only a fault recorded after
// it can give the revive back (hk 11028): a refusal writes the fault twice, and
// a wake can ask between the two. now was read before the caller's checks, so a
// fault recorded since then counts as before the take.
func (s *laneInboxStore) spendObligationRevive(parent context.Context, o openObligation, now, next time.Time) (bool, error) {
	ctx, done := s.op(parent)
	defer done()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE delivery_obligations
		SET state='`+obligationOwed+`',incident_id=0,revived=1,labelled=labelled+1,next_at=?,updated_at=?,
		    revive_requested=CASE WHEN last_fault_at>? THEN last_fault_at ELSE ? END
		WHERE id=? AND state=? AND revived=0 AND revive_requested=? AND spent=? AND labelled=? AND next_at=? AND fault=?`),
		next.UnixMilli(), now.UnixMilli(), now.UnixMilli(), now.UnixMilli(), o.id, o.state, o.reviveRequested, o.spent, o.labelled, o.nextAt, o.fault)
	if err != nil {
		return false, err
	}
	count, err := s.dialect.rowsMatched(result)
	return count == 1, err
}

// releaseObligationRevive returns the revive and its label when nothing was
// queued. The request stays with its own time, so a pass at due tries again and
// the pane's other rows are held back no longer than before the take.
func (s *laneInboxStore) releaseObligationRevive(parent context.Context, o openObligation, next, due time.Time) error {
	ctx, done := s.op(parent)
	defer done()
	_, err := s.db.ExecContext(ctx, s.q(`UPDATE delivery_obligations SET revived=0,revive_requested=?,labelled=labelled-1,next_at=?
		WHERE id=? AND state='`+obligationOwed+`' AND revived=1 AND labelled=? AND next_at=?`),
		o.reviveRequested, due.UnixMilli(), o.id, o.labelled+1, next.UnixMilli())
	return err
}

// anyStrings widens values for a query's argument list.
func anyStrings(values []string) []any {
	out := make([]any, len(values))
	for index, value := range values {
		out[index] = value
	}
	return out
}
