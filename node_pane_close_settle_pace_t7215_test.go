package panewire

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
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
	client.hubCloseSettleEvery = 200 * time.Millisecond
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

// slowSettleHubClose makes each settle step take a while, as a slow herdr or
// a busy end lock does, and counts the settle steps each job gets.
type slowSettleHubClose struct {
	*fakeHubClose
	delay time.Duration
	mu    sync.Mutex
	count map[string]int
}

func (s *slowSettleHubClose) Settle(ctx context.Context, job string) (fleet.HubCloseState, error) {
	time.Sleep(s.delay) // simulated herdr latency for the settle step
	s.mu.Lock()
	s.count[job]++
	s.mu.Unlock()
	return s.fakeHubClose.Settle(ctx, job)
}

// With more open jobs than settle slots, and fence steps queued every tick,
// every open job must still get settle steps: a fence never shadows one.
func TestSettleIsNotStarvedByFences_t7215(t *testing.T) {
	inbox := t.TempDir()
	client := closeOpNode(t, inbox, idlePaneHerdr())
	client.hubCloseSettleEvery = 200 * time.Millisecond
	intent := `{"kind":"job.hub_close_intent","created_at":"2026-11-29T00:00:02Z","payload":{"request_id":"close-7215","attempt":"00002-job.spawned.json","pane_id":"w1:p1","label":"job-a","end_reason":"quota_stop pool=x replaced_by=y"}}`
	jobs := []string{closeOpJob}
	for i := 2; i <= 12; i++ {
		id := fmt.Sprintf("job-%d", i)
		seedCloseOpJobAt(t, inbox, id)
		jobs = append(jobs, id)
	}
	for _, id := range jobs {
		dir := filepath.Join(inbox, "jobs", id, "events")
		if err := os.WriteFile(filepath.Join(dir, "00003-job.hub_close_intent.json"), []byte(intent), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	slow := &slowSettleHubClose{fakeHubClose: client.nodeHubClose.(*fakeHubClose), delay: 500 * time.Millisecond, count: map[string]int{}}
	client.nodeHubClose = slow
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); client.runHubCloseSettle(ctx) }()
	// Three settle steps each: the first round is not enough to show a job
	// is never starved behind a fence queued at pass time.
	eventually(t, 15*time.Second, "every open job settled three times", func() bool {
		slow.mu.Lock()
		defer slow.mu.Unlock()
		for _, id := range jobs {
			if slow.count[id] < 3 {
				return false
			}
		}
		return true
	})
	cancel()
	<-done
}

// seedCloseOpJobAt seeds a job ledger like seedCloseOpJob, for a job id.
func seedCloseOpJobAt(t *testing.T, inbox, id string) {
	t.Helper()
	dir := filepath.Join(inbox, "jobs", id, "events")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string]string{
		"00001-job.claim.json":   `{"kind":"job.claim","created_at":"2026-11-14T00:00:00Z","payload":{"owner_lane":"owner"}}`,
		"00002-job.spawned.json": `{"kind":"job.spawned","created_at":"2026-11-14T00:00:01Z","payload":{"pane_id":"w1:p1","label":"job-a","role":"reviewer","herdr_session":"fleet"}}`,
	} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}
