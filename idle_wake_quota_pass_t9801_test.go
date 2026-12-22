package panewire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

const (
	quotaPassPane1 = "workspace:pane-1"
	quotaPassPane2 = "workspace:pane-2"
	quotaPassPane3 = "workspace:pane-3"
)

var errQuotaPassScreen = errors.New("fixture screen unavailable")

func newQuotaPassRig(t *testing.T) (*idleWakeTestRig, *quotaStopManager) {
	t.Helper()
	rig := newIdleWakeTestRig(t, time.Second)
	q, err := newQuotaStopManager(rig.store, rig.manager.inboxRoot, false, rig.manager.logger)
	if err != nil {
		t.Fatal(err)
	}
	q.hk = quotaStopHKDown(nil)
	q.read = func(context.Context, string) (string, error) { return "", errQuotaPassScreen }
	q.enqueue = func(hubScannedRelayEvent) bool { return true }
	rig.manager.quota = q
	return rig, q
}

func quotaPassJob(t *testing.T, q *quotaStopManager, pane, id string) {
	t.Helper()
	dir := filepath.Join(q.root, "jobs", id, "events")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	stamp := time.Now().UTC().Format(time.RFC3339)
	writeMode0600(t, dir, "00001-job.claimed.json", fmt.Sprintf(
		`{"kind":"job.claimed","type":"job.claimed","created_at":%q,"agent_label":"worker-synthetic","owner_lane":"owner","epoch":1}`, stamp))
	writeMode0600(t, dir, "00002-job.spawned.json", fmt.Sprintf(
		`{"kind":"job.spawned","type":"job.spawned","created_at":%q,"pane_id":%q}`, stamp, pane))
}

func quotaPassObservation(pane, status string, seq int64) HerdrAgentState {
	return HerdrAgentState{PaneID: pane, Status: status, Label: "worker-synthetic", Revision: seq, SourceStateChangeSeq: seq}
}

func quotaPassObserve(t *testing.T, rig *idleWakeTestRig, pane, status string, seq int64, at time.Time) {
	t.Helper()
	if err := rig.manager.Observe(t.Context(), quotaPassObservation(pane, status, seq), at); err != nil {
		t.Fatal(err)
	}
}

func quotaPassCandidate(t *testing.T, rig *idleWakeTestRig, pane string, seq int64, at time.Time, assigned bool) hubIdleWakeRouteEvent {
	t.Helper()
	quotaPassObserve(t, rig, pane, "working", seq-1, at.Add(-time.Second))
	quotaPassObserve(t, rig, pane, "idle", seq, at)
	candidates, err := rig.store.dueIdleWakeCandidates(t.Context(), at.Add(time.Second))
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range candidates {
		if candidate.PaneID == pane && candidate.ChangedAt.Equal(at) {
			route := hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: candidate.EventID, Pane: pane, Eligible: assigned}
			if assigned {
				route.Lane, route.Text = "owner", "idle wake"
			} else {
				route.Reason = idleWakeReasonDesignLane
			}
			return route
		}
	}
	t.Fatalf("no settled candidate for %s at %v", pane, at)
	return hubIdleWakeRouteEvent{}
}

func quotaPassAssign(t *testing.T, rig *idleWakeTestRig, route hubIdleWakeRouteEvent) {
	t.Helper()
	if _, _, err := rig.store.decideIdleWakeRoute(t.Context(), route); err != nil {
		t.Fatal(err)
	}
}

func quotaPassDecision(t *testing.T, rig *idleWakeTestRig, id string, wantSeq int64) {
	t.Helper()
	var seq int64
	err := rig.store.db.QueryRowContext(t.Context(), `SELECT herdr_seq FROM quota_stop_decisions WHERE event_id=?`, id).Scan(&seq)
	if wantSeq == 0 {
		if !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("decision %s: sequence=%d error=%v, want no reservation", id, seq, err)
		}
	} else if err != nil || seq != wantSeq {
		t.Fatalf("decision %s: sequence=%d error=%v, want %d", id, seq, err, wantSeq)
	}
}

func quotaPassDaemon(t *testing.T, rig *idleWakeTestRig) (context.Context, context.CancelFunc, *Daemon) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	d := &Daemon{store: rig.store, idleWake: rig.manager, cancel: cancel}
	d.startQuotaPasses(ctx)
	t.Cleanup(func() {
		cancel()
		if err := d.Stop(); err != nil {
			t.Error(err)
		}
	})
	return ctx, cancel, d
}

func quotaPassAsync(t *testing.T, run func()) <-chan struct{} {
	t.Helper()
	done := make(chan struct{})
	go func() {
		defer close(done)
		run()
	}()
	t.Cleanup(func() {
		eventually(t, 6*time.Second, "test operation to exit", func() bool {
			select {
			case <-done:
				return true
			default:
				return false
			}
		})
	})
	return done
}

func quotaPassAwait[T any](t *testing.T, ch <-chan T, label string) T {
	t.Helper()
	var value T
	eventually(t, 2*time.Second, label, func() bool {
		select {
		case value = <-ch:
			return true
		default:
			return false
		}
	})
	return value
}

func TestT9801T1TickAndRouteDeliverDuringScreenRead(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	quotaPassJob(t, q, quotaPassPane1, "job-first")
	first := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
	second := quotaPassCandidate(t, rig, quotaPassPane2, 2, rig.now, true)
	quotaPassAssign(t, rig, first)

	entered, release := make(chan struct{}), make(chan struct{})
	q.read = func(ctx context.Context, _ string) (string, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return "", errQuotaPassScreen
	}
	ctx, _, _ := quotaPassDaemon(t, rig)
	tick := quotaPassAsync(t, func() { rig.manager.Tick(ctx, rig.now.Add(2*time.Second)) })
	defer close(release)
	quotaPassAwait(t, entered, "first quota read")
	quotaPassAwait(t, tick, "Tick to return during the read")
	if len(rig.emitted) != 1 || rig.emitted[0].EventID != first.EventID {
		t.Fatalf("wakes during first read = %+v", rig.emitted)
	}
	route := quotaPassAsync(t, func() { rig.manager.ApplyRoute(ctx, second) })
	quotaPassAwait(t, route, "ApplyRoute to return during the read")
	if len(rig.emitted) != 2 || rig.emitted[1].EventID != second.EventID {
		t.Fatalf("wakes during second delivery = %+v", rig.emitted)
	}
}

func TestT9801T2MergesAdvanceAndLatestTime(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	quotaPassJob(t, q, quotaPassPane1, "job-first")
	quotaPassJob(t, q, quotaPassPane2, "job-blocked")
	quotaPassJob(t, q, quotaPassPane3, "job-blocked-later")
	first := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
	quotaPassAssign(t, rig, first)
	for i, pane := range []string{quotaPassPane2, quotaPassPane3} {
		quotaPassObserve(t, rig, pane, "working", 1, rig.now)
		quotaPassObserve(t, rig, pane, "blocked", 2, rig.now.Add(time.Duration(5+i)*time.Second))
	}

	reads, release := make(chan string, 3), make(chan struct{})
	q.read = func(ctx context.Context, pane string) (string, error) {
		reads <- pane
		if pane == quotaPassPane1 {
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return "", errQuotaPassScreen
	}
	ctx, cancel, d := quotaPassDaemon(t, rig)
	firstTick := quotaPassAsync(t, func() { rig.manager.RetrySettled(ctx, rig.now.Add(2*time.Second)) })
	defer cancel()
	if pane := quotaPassAwait(t, reads, "screen read in the first pass"); pane != quotaPassPane1 {
		t.Fatalf("first read = %s", pane)
	}
	advance := quotaPassAsync(t, func() { rig.manager.Tick(ctx, rig.now.Add(4*time.Second)) })
	quotaPassAwait(t, advance, "advance request during the first pass")
	// Both blocked wakes become due after the advance request. The merged
	// pass must use the retry request's later time and retain advance.
	latest := rig.now.Add(8 * time.Second)
	retry := quotaPassAsync(t, func() { rig.manager.RetrySettled(ctx, latest) })
	quotaPassAwait(t, retry, "retry request during the first pass")
	close(release)
	quotaPassAwait(t, firstTick, "first Tick to return")
	if pane := quotaPassAwait(t, reads, "due blocked wake in the merged pass"); pane != quotaPassPane2 {
		t.Fatalf("merged pass read %s first", pane)
	}
	// This window proves the coalesced requests do not drain another blocked
	// candidate. A separate advance below is required for that candidate.
	select {
	case pane := <-reads:
		t.Fatalf("merged requests read a second blocked pane: %s", pane)
	case <-time.After(50 * time.Millisecond):
	}
	rig.manager.Tick(ctx, latest.Add(time.Second))
	if pane := quotaPassAwait(t, reads, "second blocked wake after a separate advance"); pane != quotaPassPane3 {
		t.Fatalf("separate advance read %s", pane)
	}
	cancel()
	quotaPassAwait(t, d.quotaDone, "quota worker to finish")
	var created int64
	if err := rig.store.db.QueryRowContext(t.Context(), `SELECT created FROM quota_stop_decisions WHERE pane=?`, quotaPassPane2).Scan(&created); err != nil || created != latest.UnixMilli() {
		t.Fatalf("merged blocked reservation created=%d err=%v, want %d", created, err, latest.UnixMilli())
	}
}

func TestT9801T3ReadsAssignedAndSuppressedAcrossIdleToDone(t *testing.T) {
	for _, assigned := range []bool{true, false} {
		t.Run(fmt.Sprintf("assigned=%t", assigned), func(t *testing.T) {
			rig, q := newQuotaPassRig(t)
			quotaPassJob(t, q, quotaPassPane1, "job-current")
			reads := 0
			q.read = func(context.Context, string) (string, error) { reads++; return "", errQuotaPassScreen }
			route := quotaPassCandidate(t, rig, quotaPassPane1, 102, rig.now, assigned)
			quotaPassObserve(t, rig, quotaPassPane1, "done", 103, rig.now.Add(2*time.Second))
			rig.manager.ApplyRoute(t.Context(), route)
			rig.manager.Tick(t.Context(), rig.now.Add(4*time.Second))
			if reads != 1 {
				t.Fatalf("reads = %d, want 1", reads)
			}
			quotaPassDecision(t, rig, route.EventID, 103)
		})
	}
}

func TestT9801T4DropsEndedEpisodes(t *testing.T) {
	for _, next := range []string{"working", "missing", "reset", "changes during earlier read"} {
		t.Run(next, func(t *testing.T) {
			rig, q := newQuotaPassRig(t)
			quotaPassJob(t, q, quotaPassPane2, "job-current")
			old := quotaPassCandidate(t, rig, quotaPassPane2, 102, rig.now, true)
			quotaPassAssign(t, rig, old)
			at := rig.now.Add(3 * time.Second)
			var wantReads int
			var current hubIdleWakeRouteEvent
			endEpisode := func() error {
				obs := quotaPassObservation(quotaPassPane2, "done", 1)
				obs.Authoritative = true
				return rig.manager.Observe(t.Context(), obs, at)
			}
			switch next {
			case "working":
				current = quotaPassCandidate(t, rig, quotaPassPane2, 104, at, true)
				quotaPassAssign(t, rig, current)
				wantReads = 1
			case "missing":
				if err := rig.manager.ObserveSnapshot(t.Context(), nil, at); err != nil {
					t.Fatal(err)
				}
			case "reset":
				if err := endEpisode(); err != nil {
					t.Fatal(err)
				}
			case "changes during earlier read":
				quotaPassJob(t, q, quotaPassPane1, "job-earlier")
				first := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, false)
				quotaPassAssign(t, rig, first)
				wantReads = 1
			}
			var reads []string
			q.read = func(_ context.Context, pane string) (string, error) {
				reads = append(reads, pane)
				if pane == quotaPassPane1 {
					if err := endEpisode(); err != nil {
						t.Fatal(err)
					}
				}
				return "", errQuotaPassScreen
			}
			rig.manager.Tick(t.Context(), at.Add(2*time.Second))
			if len(reads) != wantReads {
				t.Fatalf("reads = %v, want %d", reads, wantReads)
			}
			quotaPassDecision(t, rig, old.EventID, 0)
			if current.EventID != "" {
				quotaPassDecision(t, rig, current.EventID, 104)
			}
		})
	}
}

func TestT9801T5RetriesAssignedCandidateWithNoJob(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	reads := 0
	q.read = func(context.Context, string) (string, error) { reads++; return "", errQuotaPassScreen }
	route := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
	quotaPassAssign(t, rig, route)
	at := rig.now.Add(2 * time.Second)
	rig.manager.Tick(t.Context(), at)
	if len(rig.emitted) != 1 || rig.emitted[0].EventID != route.EventID || reads != 0 {
		t.Fatalf("first tick wakes=%+v reads=%d", rig.emitted, reads)
	}
	quotaPassDecision(t, rig, route.EventID, 0)
	quotaPassJob(t, q, quotaPassPane1, "job-appeared")
	rig.manager.RetrySettled(t.Context(), at.Add(5*time.Minute-time.Millisecond))
	if reads != 0 {
		t.Fatalf("read before the retry was due: %d", reads)
	}
	rig.manager.RetrySettled(t.Context(), at.Add(5*time.Minute))
	rig.manager.RetrySettled(t.Context(), at.Add(10*time.Minute))
	if reads != 1 || len(rig.emitted) != 1 {
		t.Fatalf("after retry: reads=%d wakes=%d", reads, len(rig.emitted))
	}
	quotaPassDecision(t, rig, route.EventID, 2)
}

func TestT9801T6StallActionSharesQuotaLockWithoutHoldingDelivery(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	const jobID = "job-stall"
	quotaPassJob(t, q, quotaPassPane1, jobID)
	quotaPassObserve(t, rig, quotaPassPane1, "working", 1, rig.now)
	quotaPassObserve(t, rig, quotaPassPane1, "blocked", 2, rig.now.Add(time.Second))
	route := quotaPassCandidate(t, rig, quotaPassPane2, 2, rig.now, true)
	quotaPassAssign(t, rig, route)
	at := rig.now.Add(3 * time.Second)

	m, err := newStallSafetyManager(q, rig.manager, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	job, ok := q.jobForPane(t.Context(), quotaPassPane1)
	if !ok {
		t.Fatal("missing fixture job")
	}
	lookup := make(chan struct{})
	m.lookup = func(context.Context, string) (HubActiveJob, bool) { close(lookup); return job, true }
	m.signalled = func(context.Context, HubActiveJob) (string, bool, error) { return "test-attempt", false, nil }
	m.escalated = func(context.Context, HubActiveJob) (bool, error) { return false, nil }
	exam := stallSafetyExamination{job: jobID, pane: quotaPassPane1, attempt: "test-attempt", since: rig.now.UnixMilli()}
	if _, err := rig.store.db.ExecContext(t.Context(), `INSERT INTO stall_safety_episodes(job,pane,attempt,since_ms,state_seq,examined) VALUES(?,?,?,?,2,1)`, exam.job, exam.pane, exam.attempt, exam.since); err != nil {
		t.Fatal(err)
	}
	entered, release := make(chan struct{}), make(chan struct{})
	q.read = func(ctx context.Context, _ string) (string, error) {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
		}
		return "", errQuotaPassScreen
	}

	ctx, cancel, _ := quotaPassDaemon(t, rig)
	pass := quotaPassAsync(t, func() { q.tick(ctx, at, true) })
	defer cancel()
	quotaPassAwait(t, entered, "blocked wake holding the quota lock")
	ready, result := make(chan struct{}), make(chan error, 1)
	quotaPassAsync(t, func() {
		close(ready)
		detail := stallSafetyDetails{Quota: true, Attempt: exam.attempt, Stop: quotastop.Stop{Pool: "codex"}}
		outcome, err := m.act(ctx, exam, detail, "quota-pass-stall", at)
		if err == nil && outcome != "quota stop submitted to policy" {
			err = fmt.Errorf("stall action outcome: %s", outcome)
		}
		result <- err
	})
	quotaPassAwait(t, ready, "stall action to start")
	// This window proves the stall action cannot start its lookup while the
	// pass owns the lock.
	select {
	case <-lookup:
		t.Fatal("stall action entered while the quota pass owned the lock")
	case <-time.After(50 * time.Millisecond):
	}
	tick := quotaPassAsync(t, func() { rig.manager.Tick(ctx, at) })
	quotaPassAwait(t, tick, "Tick to deliver while the stall action waits")
	if len(rig.emitted) != 1 || rig.emitted[0].EventID != route.EventID {
		t.Fatalf("wakes while stall action waits = %+v", rig.emitted)
	}
	close(release)
	quotaPassAwait(t, pass, "quota pass to return")
	if err := quotaPassAwait(t, result, "stall quota action to finish"); err != nil {
		t.Fatal(err)
	}
	quotaPassDecision(t, rig, "stall:quota-pass-stall", 2)
}

func TestT9801T7EpisodeMigrationBackfillsOnce(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	for _, stmt := range []string{
		`CREATE TABLE idle_wake_panes (
			pane_id TEXT PRIMARY KEY, workspace_id TEXT NOT NULL DEFAULT '', label TEXT NOT NULL DEFAULT '',
			agent_status TEXT NOT NULL, state_change_seq INTEGER NOT NULL, upstream_revision INTEGER NOT NULL DEFAULT 0,
			upstream_state_change_seq INTEGER NOT NULL DEFAULT 0, upstream_generation INTEGER NOT NULL DEFAULT 1,
			changed_at INTEGER NOT NULL
		)`,
		`INSERT INTO idle_wake_panes (pane_id, agent_status, state_change_seq, changed_at) VALUES ('idle','idle',7,0), ('working','working',9,0)`,
	} {
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	check := func(store *Store, pane string, want int64) {
		t.Helper()
		var episode int64
		err := store.db.QueryRowContext(t.Context(), `SELECT episode_seq FROM idle_wake_panes WHERE pane_id=?`, pane).Scan(&episode)
		if err != nil || episode != want {
			t.Fatalf("pane %s episode=%d err=%v, want %d", pane, episode, err, want)
		}
	}
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	check(store, "idle", 7)
	check(store, "working", 9)
	// Simulate the idle -> done transition that leaves episode_seq behind.
	if _, err := store.db.ExecContext(t.Context(), `UPDATE idle_wake_panes SET state_change_seq=8,agent_status='done' WHERE pane_id='idle'`); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	check(reopened, "idle", 7)
	check(reopened, "working", 9)
}

func TestT9801T8ShutdownWaitsForCanceledQuotaRead(t *testing.T) {
	rig, q := newQuotaPassRig(t)
	quotaPassJob(t, q, quotaPassPane1, "job-canceled")
	first := quotaPassCandidate(t, rig, quotaPassPane1, 2, rig.now, true)
	quotaPassAssign(t, rig, first)
	quotaPassJob(t, q, quotaPassPane2, "job-next")
	second := quotaPassCandidate(t, rig, quotaPassPane2, 2, rig.now, true)
	quotaPassAssign(t, rig, second)
	entered, canceled := make(chan struct{}), make(chan struct{})
	release := make(chan struct{})
	q.read = func(ctx context.Context, pane string) (string, error) {
		if pane != quotaPassPane1 {
			return "", errQuotaPassScreen
		}
		close(entered)
		<-ctx.Done()
		close(canceled)
		<-release
		return "", ctx.Err()
	}
	ctx, cancel, d := quotaPassDaemon(t, rig)
	quotaPassAsync(t, func() { rig.manager.Tick(ctx, rig.now.Add(2*time.Second)) })
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	quotaPassAwait(t, entered, "quota screen read to start")
	workerDone := d.quotaDone
	cancel()
	quotaPassAwait(t, canceled, "read to observe daemon cancellation")
	stopped := make(chan error, 1)
	quotaPassAsync(t, func() { stopped <- d.Stop() })
	// This window proves shutdown does not close SQLite before the canceled
	// read returns and the observation can record its cancellation.
	select {
	case err := <-stopped:
		t.Fatalf("daemon stopped before the read finished: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	if err := rig.store.db.PingContext(t.Context()); err != nil {
		t.Fatalf("store closed before the quota worker exited: %v", err)
	}
	close(release)
	quotaPassAwait(t, workerDone, "quota worker to exit")
	if err := quotaPassAwait(t, stopped, "daemon shutdown"); err != nil {
		t.Fatal(err)
	}
	// The read has kept its reservation and recorded the original cancellation reason.
	reopened, err := OpenStore(rig.store.path)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	var reason string
	if err := reopened.db.QueryRowContext(t.Context(), `SELECT reason FROM quota_stop_decisions WHERE event_id=?`, first.EventID).Scan(&reason); err != nil || reason != "observation_canceled" {
		t.Fatalf("canceled observation reason=%q err=%v", reason, err)
	}
	var count int
	if err := reopened.db.QueryRowContext(t.Context(), `SELECT count(*) FROM quota_stop_decisions WHERE event_id=?`, second.EventID).Scan(&count); err != nil || count != 0 {
		t.Fatalf("reservation after cancellation: count=%d err=%v", count, err)
	}
	restarted, err := newQuotaStopManager(reopened, q.root, false, q.logger)
	if err != nil {
		t.Fatal(err)
	}
	restarted.hk = quotaStopHKDown(nil)
	var reads []string
	restarted.read = func(_ context.Context, pane string) (string, error) {
		reads = append(reads, pane)
		return "", errQuotaPassScreen
	}
	restarted.tick(t.Context(), rig.now.Add(3*time.Second), false)
	if len(reads) != 1 || reads[0] != quotaPassPane2 {
		t.Fatalf("reads after restart = %v, want only %s", reads, quotaPassPane2)
	}
}
