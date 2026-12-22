package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// scanJobs is an hk fake that logs each read and can delay or fail the reads of
// chosen records.
type scanJobs struct {
	*quotaJobs
	mu    sync.Mutex
	delay map[string]time.Duration
	fail  map[string]bool
	reads []string
}

func useScanJobs(f *quotaReplaceFixture) *scanJobs {
	s := &scanJobs{quotaJobs: f.jobs, delay: map[string]time.Duration{}, fail: map[string]bool{}}
	f.hub.spawnNewApp = func(io.Writer, io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: s, Out: io.Discard, Err: io.Discard}, nil
	}
	return s
}

func (s *scanJobs) Get(ctx context.Context, id string) (map[string]any, error) {
	s.mu.Lock()
	s.reads = append(s.reads, id)
	delay, fail := s.delay[id], s.fail[id]
	s.mu.Unlock()
	if delay > 0 {
		timer := time.NewTimer(delay) // Simulated hk latency.
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
	if fail {
		return nil, errors.New("hk unavailable")
	}
	return s.quotaJobs.Get(ctx, id)
}

func (s *scanJobs) setDelay(id string, delay time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.delay[id] = delay
}

func (s *scanJobs) setFail(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.fail[id] = true
}

// takeReadsOf returns, in order, the reads of the listed records since the last
// call.
func (s *scanJobs) takeReadsOf(ids []string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []string
	for _, id := range s.reads {
		if slices.Contains(ids, id) {
			out = append(out, id)
		}
	}
	s.reads = nil
	return out
}

// addQuotaScanSuccessor stores a placed reviewer of old on task, its live hk
// record and a replacement claimed at created. A sent successor is placed; the
// other stays queued. The reviewer's node is not connected, so the scan reads hk
// for the pair but its pane probe is unknown and it writes nothing.
func addQuotaScanSuccessor(t *testing.T, f *quotaReplaceFixture, old, task string, created time.Time, sent bool) {
	t.Helper()
	store := f.hub.inbox.store
	request := quotaHolderRequest("reviewer", old)
	request.Args[slices.Index(request.Args, "--task")+1] = task
	var err error
	if request.RequestID, err = fleet.NewRequestID(); err != nil {
		t.Fatal(err)
	}
	holder, _, err := store.claimSpawn(t.Context(), request, old, "parent", created)
	if err != nil {
		t.Fatal(err)
	}
	outcome := hubSpawnOutcome{RC: 0, Stage: "done", Host: "offline-node", Pane: "w3:p1"}
	if _, err := store.completeSpawn(t.Context(), holder, outcome, created); err != nil {
		t.Fatal(err)
	}
	if err := store.releaseCompletedSpawnRole(t.Context(), request.RequestID, task+":reviewer:p1"); err != nil {
		t.Fatal(err)
	}
	next := old + "-q1"
	replacement, err := quotaReplacementRequest(request, old, next, "claude", "claude", "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	successor, _, err := store.claimSpawnFrom(t.Context(), replacement, next, "parent", created, old)
	if err != nil {
		t.Fatal(err)
	}
	if sent {
		if _, err := store.completeSpawn(t.Context(), successor, t9640Placed, created); err != nil {
			t.Fatal(err)
		}
		// Only one reviewer of a task role can be live at a time.
		if err := store.releaseCompletedSpawnRole(t.Context(), replacement.RequestID, task+":reviewer:p1"); err != nil {
			t.Fatal(err)
		}
	}
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	f.jobs.records[old] = map[string]any{"job_id": old, "state": "spawned", "pool": "claude"}
}

// A scan over a slow hk must reach a due replacement inside the watcher's grace
// before the newer ones use up that grace (hk 9760).
func TestQuotaScanWritesDueSuccessorBeforeSlowNewerOnes(t *testing.T) {
	const job, next = "mwr-9760-due-p1", "mwr-9760-due-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	// Claimed 7 minutes ago: older than every other one, still inside the grace.
	t9640PlaceSuccessor(t, f, job, next, t9640Placed)
	jobs := useScanJobs(f)
	var newer []string
	for i := range 100 {
		old := fmt.Sprintf("mwr-9760-newer-%03d-p1", i)
		addQuotaScanSuccessor(t, f, old, fmt.Sprint(1000+i), time.Now().Add(-time.Minute), true)
		jobs.setDelay(old, 2*time.Millisecond)
		newer = append(newer, old)
	}

	wrote := make(chan int, 1)
	go func() { wrote <- f.hub.reconcileQuotaReplacements(t.Context()) }()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	mark := nodeCommandRead(t, f.node)
	if reads := jobs.takeReadsOf(newer); len(reads) != 0 {
		t.Fatalf("%d hk reads of newer successors came before the due pointer", len(reads))
	}
	var args nodeJobMarkLostArgs
	want := fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
	if err := json.Unmarshal(mark["args"], &args); err != nil || args.EndReason != want {
		t.Fatalf("mark reason = %q, err=%v, want %q", args.EndReason, err, want)
	}
	nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case got := <-wrote:
		if got != 1 {
			t.Fatalf("wrote %d pointers, want 1", got)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("quota reconcile did not finish")
	}
}
