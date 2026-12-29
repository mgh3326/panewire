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
	// held has one channel per pane the pane sweep holds, closed on release.
	held map[string]chan struct{}
}

// hold keeps a delivery to pane from starting until the returned func runs,
// so none starts between the sweep's last delivery read and its close of the
// pane. It answers false while one is in flight or the pane is held already.
func (t *relayPaneTyping) hold(pane string) (func(), bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.open[pane] > 0 || t.held[pane] != nil {
		return nil, false
	}
	if t.held == nil {
		t.held = map[string]chan struct{}{}
	}
	freed := make(chan struct{})
	t.held[pane] = freed
	return sync.OnceFunc(func() {
		t.mu.Lock()
		defer t.mu.Unlock()
		delete(t.held, pane)
		close(freed)
	}), true
}

// begin marks a delivery to pane as in flight until the returned func runs,
// which must be after the delivery's journal row is written. It waits while
// the pane sweep holds the pane.
func (t *relayPaneTyping) begin(pane string) func() {
	t.mu.Lock()
	defer t.mu.Unlock()
	for freed := t.held[pane]; freed != nil; freed = t.held[pane] {
		t.mu.Unlock()
		<-freed
		t.mu.Lock()
	}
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

// mark records that text may have reached pane at at, proven or not. The later
// time stays: concurrent deliveries can mark out of order.
func (t *relayPaneTyping) mark(pane string, at time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.typed == nil {
		t.typed = map[string]time.Time{}
	}
	if at.After(t.typed[pane]) {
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
// outlive a restart. It answers the store's refusal, which it has logged.
func (client *HubClient) recordPaneTyped(ctx context.Context, pane string) error {
	at := client.nowUTC()
	client.paneTyping.mark(pane, at)
	store := client.relayStore()
	if store == nil {
		return nil
	}
	err := store.RecordPaneTyped(context.WithoutCancel(ctx), pane, at)
	if err != nil {
		slog.Warn("typed pane not recorded", "pane", pane, "error", err)
	}
	return err
}

// beginPaneSend keeps a row for one send that is about to type into pane, so a
// node stopped before the outcome is recorded still counts the pane as typed.
// It adds the row's id to sends; a refused row is logged and the send goes on.
func (client *HubClient) beginPaneSend(ctx context.Context, pane string, sends []int64) []int64 {
	store := client.relayStore()
	if store == nil {
		return sends
	}
	id, err := store.insertPaneSend(context.WithoutCancel(ctx), pane, client.nowUTC())
	if err != nil {
		slog.Warn("pane send not recorded", "pane", pane, "error", err)
		return sends
	}
	return append(sends, id)
}

// endPaneSends removes one delivery's rows once its outcome needs them no
// longer. A row that stays only holds a completion back.
func (client *HubClient) endPaneSends(ctx context.Context, pane string, sends []int64) {
	store := client.relayStore()
	if store == nil {
		return
	}
	for _, id := range sends {
		if err := store.deletePaneSend(context.WithoutCancel(ctx), id); err != nil {
			slog.Warn("ended pane send not removed", "pane", pane, "error", err)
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

func (s *Store) insertPaneSend(ctx context.Context, pane string, at time.Time) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	row, err := s.db.ExecContext(ctx, `INSERT INTO pane_typing_sends(pane, at_ms) VALUES(?, ?)`, pane, at.UnixMilli())
	if err != nil {
		return 0, err
	}
	return row.LastInsertId()
}

func (s *Store) deletePaneSend(ctx context.Context, id int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := s.db.ExecContext(ctx, `DELETE FROM pane_typing_sends WHERE id = ?`, id)
	return err
}

// PaneTypedLastAt is the newest time pane may have been typed into: what
// RecordPaneTyped kept, or a send whose row is still there.
func (s *Store) PaneTypedLastAt(ctx context.Context, pane string) (time.Time, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var last sql.NullInt64
	if err := s.db.QueryRowContext(ctx, `SELECT MAX(at_ms) FROM (
  SELECT at_ms FROM pane_typed WHERE pane = ?
  UNION ALL SELECT at_ms FROM pane_typing_sends WHERE pane = ?)`, pane, pane).Scan(&last); err != nil {
		return time.Time{}, false, err
	}
	if !last.Valid {
		return time.Time{}, false, nil
	}
	return time.UnixMilli(last.Int64), true, nil
}
