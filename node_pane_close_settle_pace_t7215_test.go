package panewire

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A settle step that waits on a held end lock must not hold back the daemon
// pass: the liveness tick is what the hub's stale rule reads, and a pass that
// waits on the step ticks late.
func TestSlowSettleStepDoesNotStallPasses_t7215(t *testing.T) {
	inbox := t.TempDir()
	client := closeOpNode(t, inbox, idlePaneHerdr())
	client.hubCloseSettleEvery = 20 * time.Millisecond
	dir := filepath.Join(inbox, "jobs", closeOpJob)
	// An open hub-close intent on the job: the pass visits it and its step
	// waits for the end lock, which this test holds for the whole run.
	intent := `{"kind":"job.hub_close_intent","created_at":"2026-11-29T00:00:02Z","payload":{"request_id":"close-7215","attempt":"00002-job.spawned.json","pane_id":"w1:p1","label":"job-a","end_reason":"quota_stop pool=x replaced_by=y"}}`
	if err := os.WriteFile(filepath.Join(dir, "events", "00003-job.hub_close_intent.json"), []byte(intent), 0o600); err != nil {
		t.Fatal(err)
	}
	unlock, err := fleet.LockJobEnd(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer unlock()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); client.runHubCloseSettle(ctx) }()
	// Each pass ticks the loop ledger; with the step blocked, passes must
	// keep ticking at the pace, not once per step budget.
	eventually(t, 5*time.Second, "passes ticking while a settle step waits", func() bool {
		return client.nodeLoopSnapshot()[nodeHubCloseSettle].Ticks >= 10
	})
	cancel()
	<-done
}
