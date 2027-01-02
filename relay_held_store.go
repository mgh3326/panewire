package panewire

import (
	"context"
	"database/sql"
	"time"
)

// relayHeld is deliberately node-local.  eventID is handoffkeep's durable
// relay-event id, while recvSeq is the receiving node's FIFO ordering key.
type relayHeld struct {
	Pane, Lane, JobID, Text, DeliverPolicy string
	EventID                                int64
	HeldSince                              time.Time
	MaxWait                                time.Duration
	RecvSeq                                int64
	Edited                                 bool
	fresh                                  bool // precise local receipt time, never persisted.
	Attempts                               int  // #264 D1 inject-retry count, persisted so it survives the store round-trip a rearm makes.
	// Lease is #449's occupant identity captured from the same agent get that
	// decided the hold. The release gate compares it against the pane's
	// occupant at delivery time; '' marks a row no hold-time identity exists
	// for and is never treated as a match.
	Lease string
	// NotifyType is the relayed event's notify_type, "" when unknown. Unknown
	// counts as an order when the delivery is recorded.
	NotifyType string
	// staleScreen is the digest of the screen a release proved stale-working
	// (hk 3517) and is set on a row only for the one inject that follows. It is
	// never persisted.
	staleScreen string
	// steerSeen is the harness of a pane that can be steered and that this
	// send's caller read as working, or "". It is not stored: every release
	// reads the pane again.
	steerSeen string
}

func (s *Store) InsertRelayHeld(ctx context.Context, held relayHeld) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	next := held.RecvSeq
	if next == 0 {
		// Direct/legacy callers have no read-loop sequence; recovery uses the
		// persisted maximum only as their fallback.
		if err := tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(recv_seq),0)+1 FROM relay_held`).Scan(&next); err != nil {
			return false, err
		}
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO relay_held(pane,lane,event_id,job_id,text,held_since,deliver_policy,max_wait,recv_seq,edited,attempts,lease,notify_type)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(lane,event_id) DO NOTHING`, held.Pane, held.Lane, held.EventID, held.JobID, held.Text,
		held.HeldSince.UnixMilli(), held.DeliverPolicy, held.MaxWait.Milliseconds(), next, boolInt(held.Edited), held.Attempts, held.Lease, held.NotifyType)
	if err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	inserted, err := result.RowsAffected()
	if err == nil && inserted == 1 && s.relayHeldChanged != nil {
		s.relayHeldChanged()
	}
	return inserted == 1, err
}

// SetRelayHeldObserver registers fn to run after a relay_held row is added or
// removed, so the pane metadata publisher can republish a held count without
// waiting for its next tick. fn runs under the store lock: it must only signal
// and must not call the Store.
func (s *Store) SetRelayHeldObserver(fn func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.relayHeldChanged = fn
}

func (s *Store) RelayHeldForPane(ctx context.Context, pane string) ([]relayHeld, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT pane,lane,event_id,job_id,text,held_since,deliver_policy,max_wait,recv_seq,edited,attempts,lease,notify_type
FROM relay_held WHERE pane=? ORDER BY recv_seq`, pane)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRelayHeld(rows)
}

func (s *Store) RelayHeldAll(ctx context.Context) ([]relayHeld, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rows, err := s.db.QueryContext(ctx, `SELECT pane,lane,event_id,job_id,text,held_since,deliver_policy,max_wait,recv_seq,edited,attempts,lease,notify_type
FROM relay_held ORDER BY pane,recv_seq`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanRelayHeld(rows)
}

func (s *Store) RelayHeldByKey(ctx context.Context, lane string, eventID int64) (relayHeld, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var item relayHeld
	var heldSince, maxWait int64
	var edited int
	err := s.db.QueryRowContext(ctx, `SELECT pane,lane,event_id,job_id,text,held_since,deliver_policy,max_wait,recv_seq,edited,attempts,lease,notify_type
FROM relay_held WHERE lane=? AND event_id=?`, lane, eventID).Scan(&item.Pane, &item.Lane, &item.EventID, &item.JobID, &item.Text, &heldSince, &item.DeliverPolicy, &maxWait, &item.RecvSeq, &edited, &item.Attempts, &item.Lease, &item.NotifyType)
	if err == sql.ErrNoRows {
		return relayHeld{}, false, nil
	}
	if err != nil {
		return relayHeld{}, false, err
	}
	item.HeldSince, item.MaxWait, item.Edited = time.UnixMilli(heldSince), time.Duration(maxWait)*time.Millisecond, edited != 0
	return item, true, nil
}

func scanRelayHeld(rows *sql.Rows) ([]relayHeld, error) {
	var held []relayHeld
	for rows.Next() {
		var item relayHeld
		var heldSince, maxWait int64
		var edited int
		if err := rows.Scan(&item.Pane, &item.Lane, &item.EventID, &item.JobID, &item.Text, &heldSince, &item.DeliverPolicy, &maxWait, &item.RecvSeq, &edited, &item.Attempts, &item.Lease, &item.NotifyType); err != nil {
			return nil, err
		}
		item.HeldSince = time.UnixMilli(heldSince)
		item.MaxWait = time.Duration(maxWait) * time.Millisecond
		item.Edited = edited != 0
		held = append(held, item)
	}
	return held, rows.Err()
}

// ExtendRelayHeldMaxWait moves a held row's deadline (held_since + max_wait)
// later. It never shortens one, so a stale caller cannot pull a wait earlier.
func (s *Store) ExtendRelayHeldMaxWait(ctx context.Context, eventID int64, maxWait time.Duration) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.ExecContext(ctx, `UPDATE relay_held SET max_wait=? WHERE event_id=? AND max_wait<?`, maxWait.Milliseconds(), eventID, maxWait.Milliseconds())
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	return n == 1, err
}

func (s *Store) DeleteRelayHeld(ctx context.Context, eventID int64) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	result, err := s.db.ExecContext(ctx, `DELETE FROM relay_held WHERE event_id=?`, eventID)
	if err != nil {
		return false, err
	}
	n, err := result.RowsAffected()
	if err == nil && n > 0 && s.relayHeldChanged != nil {
		s.relayHeldChanged()
	}
	return n == 1, err
}
