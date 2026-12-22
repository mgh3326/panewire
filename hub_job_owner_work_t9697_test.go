package panewire

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

const (
	wantOwnerSweepSeedLimit = 4
	wantOwnerLiveSeedLimit  = 8
)

type ownerSeedBoundStore struct {
	mu          sync.Mutex
	active      int
	peak        int
	reads       map[string]int
	deadlines   chan time.Time
	entered     chan string
	release     chan struct{}
	failFirst   map[string]bool
	assignments map[string]fleet.JobOwner
	ignoreCtx   bool
}

func newOwnerSeedBoundStore() *ownerSeedBoundStore {
	return &ownerSeedBoundStore{
		reads:       make(map[string]int),
		deadlines:   make(chan time.Time, 256),
		entered:     make(chan string, 256),
		release:     make(chan struct{}),
		failFirst:   make(map[string]bool),
		assignments: make(map[string]fleet.JobOwner),
	}
}

func (s *ownerSeedBoundStore) Claim(context.Context, string, string, string) error { return nil }
func (s *ownerSeedBoundStore) Put(_ context.Context, job string, fields map[string]any) error {
	if owner, ok := fields["owner"].(fleet.JobOwner); ok {
		s.mu.Lock()
		s.assignments[job] = owner
		s.mu.Unlock()
	}
	if owner, ok := fields["owner"].(map[string]any); ok {
		node, _ := owner["node"].(string)
		epoch, _ := owner["epoch"].(float64)
		s.mu.Lock()
		s.assignments[job] = fleet.JobOwner{Node: node, Epoch: uint64(epoch)}
		s.mu.Unlock()
	}
	return nil
}
func (s *ownerSeedBoundStore) Get(ctx context.Context, job string) (map[string]any, error) {
	deadline, _ := ctx.Deadline()
	s.deadlines <- deadline
	s.mu.Lock()
	s.active++
	if s.active > s.peak {
		s.peak = s.active
	}
	s.reads[job]++
	read := s.reads[job]
	owner := s.assignments[job]
	fail := s.failFirst[job] && read == 1
	if owner == (fleet.JobOwner{}) && !s.failFirst[job] {
		owner = fleet.JobOwner{Node: "machine-a", Epoch: 1}
	}
	s.mu.Unlock()
	s.entered <- job
	defer func() {
		s.mu.Lock()
		s.active--
		s.mu.Unlock()
	}()
	if s.ignoreCtx {
		<-s.release
	} else {
		select {
		case <-s.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	if fail {
		return nil, &fleet.BackendError{Status: http.StatusServiceUnavailable, Code: "backend_unavailable"}
	}
	return map[string]any{"state": "spawned", "owner_node": owner.Node, "owner_epoch": float64(owner.Epoch)}, nil
}

func (s *ownerSeedBoundStore) stats() (int, int, map[string]int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	reads := make(map[string]int, len(s.reads))
	for job, count := range s.reads {
		reads[job] = count
	}
	return s.active, s.peak, reads
}

func ownerSeedBoundHub(t *testing.T, store *ownerSeedBoundStore) *HubServer {
	t.Helper()
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": t14OperatorToken},
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	hub.ownerTransferDir = t.TempDir()
	hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: store, Out: out, Err: errout}, nil
	}
	return hub
}

func ownerSeedBoundAssignment(t *testing.T, hub *HubServer, job string) {
	t.Helper()
	if err := hub.saveOwnerAssignment(hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: 1}, false); err != nil {
		t.Fatal(err)
	}
}

func awaitOwnerSeedReads(t *testing.T, store *ownerSeedBoundStore, count int) {
	t.Helper()
	for range count {
		select {
		case <-store.entered:
		case <-time.After(3 * time.Second):
			t.Fatalf("only %d of %d owner reads entered", count-len(store.entered), count)
		}
	}
}

func waitOwnerSeedsDone(t *testing.T, hub *HubServer) {
	t.Helper()
	eventually(t, 3*time.Second, "owner seeds to finish", func() bool {
		hub.ownerWork.mu.Lock()
		defer hub.ownerWork.mu.Unlock()
		return len(hub.ownerWork.seeding) == 0
	})
}

func TestJobOwnerSeedSweepIsBoundedT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	hub := ownerSeedBoundHub(t, store)
	for i := range 40 {
		ownerSeedBoundAssignment(t, hub, fmt.Sprintf("job-%02d", i))
	}
	done := make(chan struct{})
	go func() { hub.sweepOwnerAssignments(t.Context()); close(done) }()
	awaitOwnerSeedReads(t, store, wantOwnerSweepSeedLimit)
	// This window proves no fifth sweep read starts while all four slots are held.
	if waitUntil(100*time.Millisecond, func() bool { active, _, _ := store.stats(); return active > wantOwnerSweepSeedLimit }) {
		t.Fatal("sweep exceeded four held reads")
	}
	active, peak, reads := store.stats()
	if active != wantOwnerSweepSeedLimit || peak != wantOwnerSweepSeedLimit || len(reads) != wantOwnerSweepSeedLimit {
		t.Fatalf("held sweep reads: active=%d peak=%d jobs=%d, want exactly %d", active, peak, len(reads), wantOwnerSweepSeedLimit)
	}
	close(store.release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("sweep did not finish")
	}
	waitOwnerSeedsDone(t, hub)
	_, peak, reads = store.stats()
	if peak != wantOwnerSweepSeedLimit || len(reads) != 40 {
		t.Fatalf("sweep reads: peak=%d jobs=%d, want peak %d and 40 jobs", peak, len(reads), wantOwnerSweepSeedLimit)
	}
	for job, count := range reads {
		if count != 1 {
			t.Errorf("%s read %d times, want once", job, count)
		}
	}
}

func TestJobOwnerLiveSeedBypassesHeldSweepT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	hub := ownerSeedBoundHub(t, store)
	for i := range 6 {
		ownerSeedBoundAssignment(t, hub, fmt.Sprintf("job-%02d", i))
	}
	go hub.sweepOwnerAssignments(t.Context())
	awaitOwnerSeedReads(t, store, wantOwnerSweepSeedLimit)
	ownerSeedBoundAssignment(t, hub, "job-live")
	returned := make(chan struct{})
	go func() {
		hub.scheduleOwnerSeed(hubOwnerAssignment{Job: "job-live", Node: "machine-a", Epoch: 1})
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(time.Second):
		t.Fatal("scheduleOwnerSeed waited for the sweep")
	}
	eventually(t, 2*time.Second, "live owner read during held sweep", func() bool {
		_, _, reads := store.stats()
		return reads["job-live"] == 1
	})
	_, peak, _ := store.stats()
	if peak != wantOwnerSweepSeedLimit+1 {
		t.Fatalf("peak reads=%d, want %d with one live seed", peak, wantOwnerSweepSeedLimit+1)
	}
	close(store.release)
	waitOwnerSeedsDone(t, hub)
}

func TestJobOwnerLiveSeedsAreBoundedT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	hub := ownerSeedBoundHub(t, store)
	for i := range 30 {
		job := fmt.Sprintf("job-%02d", i)
		ownerSeedBoundAssignment(t, hub, job)
		hub.scheduleOwnerSeed(hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: 1})
	}
	awaitOwnerSeedReads(t, store, wantOwnerLiveSeedLimit)
	// This window proves no ninth live read starts while all eight slots are held.
	if waitUntil(100*time.Millisecond, func() bool { active, _, _ := store.stats(); return active > wantOwnerLiveSeedLimit }) {
		t.Fatal("live seeds exceeded eight held reads")
	}
	active, peak, reads := store.stats()
	if active != wantOwnerLiveSeedLimit || peak != wantOwnerLiveSeedLimit || len(reads) != wantOwnerLiveSeedLimit {
		t.Fatalf("held live reads: active=%d peak=%d jobs=%d, want exactly %d", active, peak, len(reads), wantOwnerLiveSeedLimit)
	}
	close(store.release)
	waitOwnerSeedsDone(t, hub)
	_, peak, reads = store.stats()
	if peak != wantOwnerLiveSeedLimit || len(reads) != 30 {
		t.Fatalf("live reads: peak=%d jobs=%d, want peak %d and 30 jobs", peak, len(reads), wantOwnerLiveSeedLimit)
	}
}

func TestJobOwnerQueuedSeedGetsFreshTimeoutT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	store.ignoreCtx = true
	hub := ownerSeedBoundHub(t, store)
	for i := range wantOwnerLiveSeedLimit + 1 {
		job := fmt.Sprintf("job-%02d", i)
		ownerSeedBoundAssignment(t, hub, job)
		hub.scheduleOwnerSeed(hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: 1})
	}
	awaitOwnerSeedReads(t, store, wantOwnerLiveSeedLimit)
	firstDeadline := <-store.deadlines
	if !firstDeadline.After(time.Now()) || time.Until(firstDeadline) > nodeLoopHKTimeout {
		t.Fatalf("first read deadline=%s, want about %s from now", firstDeadline, nodeLoopHKTimeout)
	}
	// This simulated slow read holds slots past the configured timeout; queued work must stay queued.
	if waitUntil(nodeLoopHKTimeout+100*time.Millisecond, func() bool { _, _, reads := store.stats(); return len(reads) == wantOwnerLiveSeedLimit+1 }) {
		t.Fatal("queued seed entered hk before a slot was released")
	}
	close(store.release)
	eventually(t, 3*time.Second, "queued seed to enter hk", func() bool {
		_, _, reads := store.stats()
		return len(reads) == wantOwnerLiveSeedLimit+1
	})
	waitOwnerSeedsDone(t, hub)
	deadlines := []time.Time{firstDeadline}
	for len(deadlines) < wantOwnerLiveSeedLimit+1 {
		select {
		case deadline := <-store.deadlines:
			deadlines = append(deadlines, deadline)
		case <-time.After(3 * time.Second):
			t.Fatalf("received %d context deadlines", len(deadlines))
		}
	}
	latest := deadlines[len(deadlines)-1]
	if remaining := time.Until(latest); remaining < nodeLoopHKTimeout-500*time.Millisecond {
		t.Fatalf("queued seed deadline has only %s remaining, want a fresh %s timeout", remaining, nodeLoopHKTimeout)
	}
}

func TestJobOwnerCloseCancelsQueuedSeedsT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	hub := ownerSeedBoundHub(t, store)
	for i := range wantOwnerLiveSeedLimit + 5 {
		job := fmt.Sprintf("job-%02d", i)
		ownerSeedBoundAssignment(t, hub, job)
		hub.scheduleOwnerSeed(hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: 1})
	}
	awaitOwnerSeedReads(t, store, wantOwnerLiveSeedLimit)
	hub.closeCancel()
	done := make(chan struct{})
	go func() { hub.closeOwnerWork(); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("closeOwnerWork waited for queued seeds")
	}
	_, _, reads := store.stats()
	if len(reads) != wantOwnerLiveSeedLimit {
		t.Fatalf("read %d jobs, queued seeds made hk calls", len(reads)-wantOwnerLiveSeedLimit)
	}
	hub.ownerWork.mu.Lock()
	queued := 0
	for job := range hub.ownerWork.seeding {
		if reads[job] == 0 {
			queued++
		}
	}
	hub.ownerWork.mu.Unlock()
	if queued != 0 {
		t.Fatalf("%d queued seeds remained marked seeding after close", queued)
	}
}

func TestJobOwnerSweepFailureRetriesOnHeartbeatT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	store.failFirst["job-fail"] = true
	hub := ownerSeedBoundHub(t, store)
	ownerSeedBoundAssignment(t, hub, "job-fail")
	go hub.sweepOwnerAssignments(t.Context())
	awaitOwnerSeedReads(t, store, 1)
	close(store.release)
	waitOwnerSeedsDone(t, hub)
	assignment, found, err := hub.ownerAssignment("job-fail")
	if err != nil || !found || assignment.Ended {
		t.Fatalf("failed seed assignment=%+v found=%v err=%v, want live", assignment, found, err)
	}
	store.mu.Lock()
	store.release = make(chan struct{})
	store.mu.Unlock()
	hub.scheduleOwnerSeed(assignment)
	awaitOwnerSeedReads(t, store, 1)
	close(store.release)
	waitOwnerSeedsDone(t, hub)
	store.mu.Lock()
	owner := store.assignments["job-fail"]
	reads := store.reads["job-fail"]
	store.mu.Unlock()
	if owner != (fleet.JobOwner{Node: "machine-a", Epoch: 1}) || reads < 2 {
		t.Fatalf("heartbeat retry owner=%+v reads=%d, want adopted after retry", owner, reads)
	}
}

func TestJobOwnerSweepSeedDedupesWhileWaitingT9697(t *testing.T) {
	store := newOwnerSeedBoundStore()
	hub := ownerSeedBoundHub(t, store)
	for i := range wantOwnerSweepSeedLimit + 1 {
		job := fmt.Sprintf("job-%02d", i)
		ownerSeedBoundAssignment(t, hub, job)
	}
	done := make(chan struct{})
	go func() { hub.sweepOwnerAssignments(t.Context()); close(done) }()
	awaitOwnerSeedReads(t, store, wantOwnerSweepSeedLimit)
	eventually(t, time.Second, "fifth sweep seed reservation", func() bool {
		hub.ownerWork.mu.Lock()
		defer hub.ownerWork.mu.Unlock()
		return len(hub.ownerWork.seeding) == wantOwnerSweepSeedLimit+1
	})
	hub.scheduleOwnerSeed(hubOwnerAssignment{Job: "job-04", Node: "machine-a", Epoch: 1})
	close(store.release)
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("sweep did not finish after releasing a slot")
	}
	waitOwnerSeedsDone(t, hub)
	_, _, reads := store.stats()
	if reads["job-04"] != 1 {
		t.Fatalf("waiting sweep job read %d times, want once", reads["job-04"])
	}
}
