package panewire

import (
	"context"
	"testing"
	"time"
)

func TestStallSafetyEpisode(t *testing.T) {
	store := NewMemoryStore(t)
	defer store.Close()
	state, err := newStallSafetyState(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	start := time.Date(2026, 11, 12, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		at            time.Duration
		working, busy bool
		want          bool
	}{
		{0, false, false, false},
		{29 * time.Minute, false, false, false},
		{31 * time.Minute, false, true, false},
		{60 * time.Minute, false, false, false},
		{62 * time.Minute, false, false, true},
	} {
		due, err := state.observe(ctx, "job", "pane", "attempt-1", tc.working, tc.busy, 1, start.Add(tc.at), 30*time.Minute)
		if err != nil || due != tc.want {
			t.Fatalf("at %s: due=%v err=%v; want %v", tc.at, due, err, tc.want)
		}
	}
	if saved, err := state.recordExamination(ctx, "job", "pane", "attempt-1", start.Add(31*time.Minute).UnixMilli(), start.Add(31*time.Minute), "last lines token=secretvalue123", "idle", ""); err != nil || !saved {
		t.Fatalf("record: saved=%v err=%v", saved, err)
	}
	if saved, err := state.recordExamination(ctx, "job", "pane", "attempt-1", start.Add(31*time.Minute).UnixMilli(), start.Add(31*time.Minute), "different", "different", ""); err != nil || !saved {
		t.Fatalf("reused episode start: saved=%v err=%v", saved, err)
	}
	state, err = newStallSafetyState(store)
	if err != nil {
		t.Fatal(err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-1", false, false, 1, start.Add(2*time.Hour), 30*time.Minute); err != nil || due {
		t.Fatalf("repeat: due=%v err=%v", due, err)
	}
	for _, tc := range []struct {
		seq int64
		at  time.Time
	}{
		{2, start.Add(2*time.Hour + time.Minute)},
		{3, start.Add(2*time.Hour + 32*time.Minute)},
	} {
		if due, err := state.observe(ctx, "job", "pane", "attempt-1", false, false, tc.seq, tc.at, 30*time.Minute); err != nil || due {
			t.Fatalf("non-working transition: due=%v err=%v", due, err)
		}
	}
	if err := state.markWorking(ctx, "pane"); err != nil {
		t.Fatal(err)
	}
	var screen, explanation string
	if err := store.db.QueryRowContext(ctx, `SELECT screen,explanation FROM stall_safety_examinations WHERE job=? AND pane=?`, "job", "pane").Scan(&screen, &explanation); err != nil || screen != "last lines [redacted]" || explanation != "idle" {
		t.Fatalf("evidence: screen=%q explanation=%q err=%v", screen, explanation, err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-1", false, false, 1, start.Add(4*time.Hour), 30*time.Minute); err != nil || due {
		t.Fatalf("new episode: due=%v err=%v", due, err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-1", false, false, 2, start.Add(4*time.Hour+31*time.Minute), 30*time.Minute); err != nil || due {
		t.Fatalf("unseen state transition: due=%v err=%v", due, err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-1", false, false, 2, start.Add(5*time.Hour+2*time.Minute), 30*time.Minute); err != nil || !due {
		t.Fatalf("new interval after transition: due=%v err=%v", due, err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-2", false, false, 2, start.Add(5*time.Hour+3*time.Minute), 30*time.Minute); err != nil || due {
		t.Fatalf("new attempt: due=%v err=%v", due, err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-2", false, false, 2, start.Add(5*time.Hour+34*time.Minute), 30*time.Minute); err != nil || !due {
		t.Fatalf("new attempt after limit: due=%v err=%v", due, err)
	}
	if err := state.retainPanes(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if due, err := state.observe(ctx, "job", "pane", "attempt-2", false, false, 2, start.Add(5*time.Hour+35*time.Minute), 30*time.Minute); err != nil || due {
		t.Fatalf("reappearing pane: due=%v err=%v", due, err)
	}
}
