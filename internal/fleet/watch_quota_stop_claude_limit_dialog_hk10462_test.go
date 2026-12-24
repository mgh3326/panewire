package fleet

import (
	"context"
	"os"
	"testing"
	"time"
)

// hk 10462: a reviewer on Claude's limit dialog ends with the claude pool and
// the dialog's reset. The watcher no longer detects a reviewer's stop by itself
// (hk 5690); it reads the screen to finish a recorded close intent, so the stop
// here is the one the watcher reads from the captured screen.
func TestWatcherReviewerClaudeLimitDialogEndsWithItsReset(t *testing.T) {
	for _, name := range []string{"after_tool_row", "under_user_turn", "after_reply", "comma_reset"} {
		t.Run(name, func(t *testing.T) {
			screen, err := os.ReadFile("../quotastop/testdata/claude_limit_dialog_" + name + ".txt")
			if err != nil {
				t.Fatal(err)
			}
			a, _, h, _ := quotaStopFixture(t, "reviewer", "idle", string(screen))
			now := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
			a.Now = func() time.Time { return now }
			t.Setenv("PANEWIRE_COMPLETION_TIMEOUT_S", "600")

			j, err := a.job("j")
			if err != nil {
				t.Fatal(err)
			}
			stop, seen := a.readQuotaStopScreen(context.Background(), j, Agent{Pane: "w:p1", Kind: "claude", Status: "idle"}, nil)
			if seen != quotaStopFound {
				t.Fatalf("the watcher read no stop on the screen: seen=%v", seen)
			}
			if err := a.recordQuotaIntent(context.Background(), j, stop); err != nil {
				t.Fatal(err)
			}
			if err := a.watch(context.Background(), []string{"j"}); err != nil {
				t.Fatal(err)
			}
			const want = "quota_stop pool=claude reset_at=2026-12-26T17:00:00Z"
			if rec := h.record(t, "j"); str(rec, "state") != "lost" || str(rec, "end_reason") != want {
				t.Fatalf("hk record %v, want lost with %q", rec, want)
			}
		})
	}
}
