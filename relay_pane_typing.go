package panewire

import (
	"context"
	"database/sql"
	"log/slog"
	"sync"
	"time"
)

// relayPaneTyping is what the relay is typing into panes, which its journals
// hold only once the submission is over. The pane sweep reads it before it
// completes a consult from its report (docs/pane-sweep.md, "A consult that
// left its report"). This half is in memory: what is in flight, and what was
// typed even if the pane_typed row could not be written.
type relayPaneTyping struct {
	mu       sync.Mutex
	open     map[string]int
	typed    map[string]time.Time
	versions map[string]uint64
	next     uint64
}

// relayPaneTypingMark is one installed typed time and the state it replaced,
// so a proven rejection can retract only that mark.
type relayPaneTypingMark struct {
	at              time.Time
	version         uint64
	installed       bool
	previousAt      time.Time
	previousVersion uint64
	hadPrevious     bool
}

// begin marks a delivery to pane as in flight until the returned func runs,
// which must be after the delivery's journal row is written.
func (t *relayPaneTyping) begin(pane string) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open == nil {
		t.open = map[string]int{}
	}
	t.open[pane]++
	return func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		if t.open[pane]--; t.open[pane] <= 0 {
			delete(t.open, pane)
		}
	}
}

// mark records that text may have reached pane at at, proven or not.
func (t *relayPaneTyping) mark(pane string, at time.Time) relayPaneTypingMark {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.typed == nil {
		t.typed = map[string]time.Time{}
	}
	if t.versions == nil {
		t.versions = map[string]uint64{}
	}
	mark := relayPaneTypingMark{at: at}
	if current, ok := t.typed[pane]; ok {
		mark.previousAt = current
		mark.previousVersion = t.versions[pane]
		mark.hadPrevious = true
		if !at.After(current) {
			mark.at = current
			mark.version = mark.previousVersion
			return mark
		}
	}
	t.next++
	t.typed[pane] = at
	t.versions[pane] = t.next
	mark.version = t.next
	mark.installed = true
	return mark
}

// unmark retracts mark when no later mark replaced it.
func (t *relayPaneTyping) unmark(pane string, mark relayPaneTypingMark) {
	if !mark.installed {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.versions[pane] != mark.version {
		return
	}
	if mark.hadPrevious {
		t.typed[pane] = mark.previousAt
		t.versions[pane] = mark.previousVersion
		return
	}
	delete(t.typed, pane)
	delete(t.versions, pane)
}

func (t *relayPaneTyping) read(pane string) (inFlight bool, typed time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.open[pane] > 0, t.typed[pane]
}

// relayPaneTypedRecord is the pre-typing evidence one inject wrote. A clean
// rejection retracts exactly that evidence; a crash or an uncertain outcome
// leaves it in place.
type relayPaneTypedRecord struct {
	pane             string
	at               time.Time
	memory           relayPaneTypingMark
	storePrevious    time.Time
	storeHadPrevious bool
	storeWritten     bool
}

// recordPaneTyped records that text may have reached pane, in memory and in the
// node store: an unproven relay has no delivery row, and the mark has to
// outlive a restart.
func (client *HubClient) recordPaneTyped(ctx context.Context, pane string) relayPaneTypedRecord {
	at := client.nowUTC()
	record := relayPaneTypedRecord{pane: pane, at: at, memory: client.paneTyping.mark(pane, at)}
	if store := client.relayStore(); store != nil {
		previous, hadPrevious, err := store.recordPaneTypedWithPrevious(context.WithoutCancel(ctx), pane, at)
		if err != nil {
			slog.Warn("typed pane not recorded", "pane", pane, "error", err)
		} else {
			record.storePrevious = previous
			record.storeHadPrevious = hadPrevious
			record.storeWritten = true
		}
	}
	return record
}

// retractPaneTyped removes a pre-typing record only after herdr proved that
// the send was rejected and nothing was typed.
func (client *HubClient) retractPaneTyped(ctx context.Context, record relayPaneTypedRecord) {
	client.paneTyping.unmark(record.pane, record.memory)
	if !record.storeWritten {
		return
	}
	if store := client.relayStore(); store != nil {
		if err := store.restorePaneTyped(context.WithoutCancel(ctx), record.pane, record.at, record.storePrevious, record.storeHadPrevious); err != nil {
			slog.Warn("rejected typed pane mark not retracted", "pane", record.pane, "error", err)
		}
	}
}

// RecordPaneTyped keeps the newest time pane may have been typed into.
func (s *Store) RecordPaneTyped(ctx context.Context, pane string, at time.Time) error {
	_, _, err := s.recordPaneTypedWithPrevious(ctx, pane, at)
	return err
}

// recordPaneTypedWithPrevious keeps the newest time and returns the time it
// replaced, in one store lock so no same-process write comes between them.
func (s *Store) recordPaneTypedWithPrevious(ctx context.Context, pane string, at time.Time) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(at_ms) FROM pane_typed WHERE pane = ?`, pane).Scan(&last); err != nil {
		return time.Time{}, false, err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO pane_typed(pane, at_ms) VALUES(?, ?)
  ON CONFLICT(pane) DO UPDATE SET at_ms = MAX(at_ms, excluded.at_ms)`, pane, at.UnixMilli())
	if err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}

// restorePaneTyped puts back the time a rejected pre-typing mark replaced. The
// mark's own time is the condition, so a newer mark is never overwritten.
func (s *Store) restorePaneTyped(ctx context.Context, pane string, marked, previous time.Time, hadPrevious bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if hadPrevious {
		_, err := s.db.ExecContext(ctx, `UPDATE pane_typed SET at_ms = ? WHERE pane = ? AND at_ms = ?`, previous.UnixMilli(), pane, marked.UnixMilli())
		return err
	}
	_, err := s.db.ExecContext(ctx, `DELETE FROM pane_typed WHERE pane = ? AND at_ms = ?`, pane, marked.UnixMilli())
	return err
}

// PaneTypedLastAt is the newest time RecordPaneTyped kept for pane.
func (s *Store) PaneTypedLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(at_ms) FROM pane_typed WHERE pane = ?`, pane).Scan(&last); err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}
