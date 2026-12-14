package panewire

import (
	"context"
	"io"
	"log/slog"
	"testing"
	"time"
)

// newWindowDedupeManager is a quota-stop manager over a fresh store.
func newWindowDedupeManager(t *testing.T) *quotaStopManager {
	t.Helper()
	store := NewMemoryStore(t)
	t.Cleanup(func() { _ = store.Close() })
	q, err := newQuotaStopManager(store, t.TempDir(), false, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	return q
}

// windowStop inserts the undecided row of a stop observed in attempt at at,
// then records its decision for window and reports whether it was written.
func windowStop(t *testing.T, q *quotaStopManager, id, attempt, window, reset string, at time.Time) bool {
	t.Helper()
	c := idleWakeCandidate{EventID: id, PaneID: "workspace:pane-1"}
	if _, err := q.store.db.Exec(`INSERT INTO quota_stop_decisions(event_id,job,pane,label,created,attempt) VALUES(?,?,?,?,?,?)`, id, "job-active", c.PaneID, "worker-synthetic", at.UnixMilli(), attempt); err != nil {
		t.Fatal(err)
	}
	recorded, err := q.recordDecisionFor(context.Background(), c, "", at, "devin", reset, "handover", "reset_unknown", "", 0, "", window)
	if err != nil {
		t.Fatal(err)
	}
	return recorded
}

// A daily stop with an unknown reset must not hide a weekly stop from a new
// attempt on the same pane in the same hour (hk 9034, mergewake on #1089).
func TestQuotaStopDedupeKeepsWeeklyStopOfNewAttemptInTheHour_hk9034(t *testing.T) {
	q := newWindowDedupeManager(t)
	at := time.Date(2026, 12, 14, 10, 5, 0, 0, time.UTC)
	if !windowStop(t, q, "daily-stop", "attempt-1", "1d", "unknown", at) {
		t.Fatal("daily stop was not recorded")
	}
	if !windowStop(t, q, "weekly-stop", "attempt-2", "7d", "unknown", at.Add(10*time.Minute)) {
		t.Fatal("weekly stop of a new attempt was skipped as a duplicate of the daily stop")
	}
}

// The same stop observed again (same reset, window and attempt) is recorded once.
func TestQuotaStopDedupeRecordsTheSameStopOnce_hk9034(t *testing.T) {
	q := newWindowDedupeManager(t)
	at := time.Date(2026, 12, 14, 10, 5, 0, 0, time.UTC)
	if !windowStop(t, q, "first", "attempt-1", "7d", "unknown", at) {
		t.Fatal("first stop was not recorded")
	}
	if windowStop(t, q, "again", "attempt-1", "7d", "unknown", at.Add(time.Minute)) {
		t.Fatal("the same stop observed again was recorded a second time")
	}
}

// A different window on the same attempt is a new stop and is recorded.
func TestQuotaStopDedupeRecordsADifferentWindowOfTheSameAttempt_hk9034(t *testing.T) {
	q := newWindowDedupeManager(t)
	at := time.Date(2026, 12, 14, 10, 5, 0, 0, time.UTC)
	if !windowStop(t, q, "daily", "attempt-1", "1d", "unknown", at) {
		t.Fatal("daily stop was not recorded")
	}
	if !windowStop(t, q, "weekly", "attempt-1", "7d", "unknown", at.Add(time.Minute)) {
		t.Fatal("weekly stop of the same attempt was skipped as a duplicate")
	}
}

// A row written before quota_window existed has an empty window, which equals
// an empty-window stop, so the same attempt still dedupes as it did.
func TestQuotaStopDedupeEmptyWindowMatchesOldRows_hk9034(t *testing.T) {
	q := newWindowDedupeManager(t)
	at := time.Date(2026, 12, 14, 10, 5, 0, 0, time.UTC)
	if !windowStop(t, q, "old-row", "attempt-1", "", "unknown", at) {
		t.Fatal("first empty-window stop was not recorded")
	}
	if windowStop(t, q, "new-stop", "attempt-1", "", "unknown", at.Add(time.Minute)) {
		t.Fatal("empty-window stop on the same attempt was recorded beside an old empty-window row")
	}
}
