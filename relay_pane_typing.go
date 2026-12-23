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
	mu    sync.Mutex
	open  map[string]int
	typed map[string]time.Time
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
func (t *relayPaneTyping) mark(pane string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.typed == nil {
		t.typed = map[string]time.Time{}
	}
	if current, ok := t.typed[pane]; !ok || at.After(current) {
		t.typed[pane] = at
	}
}

func (t *relayPaneTyping) read(pane string) (inFlight bool, typed time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.open[pane] > 0, t.typed[pane]
}

// recordPaneTyped records that text may have reached pane, in memory and in the
// node store: an unproven relay has no delivery row, and the mark has to
// outlive a restart.
func (client *HubClient) recordPaneTyped(ctx context.Context, pane string) {
	at := client.nowUTC()
	client.paneTyping.mark(pane, at)
	if store := client.relayStore(); store != nil {
		if err := store.RecordPaneTyped(context.WithoutCancel(ctx), pane, at); err != nil {
			slog.Warn("typed pane not recorded", "pane", pane, "error", err)
		}
	}
}

// RecordPaneTyped keeps the newest time pane may have been typed into.
func (s *Store) RecordPaneTyped(ctx context.Context, pane string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `INSERT INTO pane_typed(pane, at_ms) VALUES(?, ?)
  ON CONFLICT(pane) DO UPDATE SET at_ms = MAX(at_ms, excluded.at_ms)`, pane, at.UnixMilli())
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
