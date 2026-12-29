package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"
)

const windowRestartSettle = 60 * time.Second

// windowRestartRig is suppressedWorkerRig (a local worker job on the pane, a
// quota manager that counts reads of a limit screen) with the shipped settle
// time and a captured log.
type windowRestartRig struct {
	*idleWakeTestRig
	t     *testing.T
	start time.Time
	reads *int
	log   *bytes.Buffer
}

func newWindowRestartRig(t *testing.T) *windowRestartRig {
	t.Helper()
	rig, reads := suppressedWorkerRig(t)
	r := &windowRestartRig{idleWakeTestRig: rig, t: t, start: rig.now, reads: reads, log: &bytes.Buffer{}}
	rig.manager.settle = windowRestartSettle
	rig.manager.logger = slog.New(slog.NewTextHandler(r.log, nil))
	return r
}

func (r *windowRestartRig) at(offset time.Duration) time.Time { return r.start.Add(offset) }

func windowState(status string, revision, sequence int64) HerdrAgentState {
	return HerdrAgentState{PaneID: quotaPassPane1, Label: "worker-synthetic", Status: status, Revision: revision, SourceStateChangeSeq: sequence}
}

// snapshot applies one authoritative agent.list view, as the node does on every
// poll and after a stream reconnect.
func (r *windowRestartRig) snapshot(status string, revision, sequence int64, offset time.Duration) {
	r.t.Helper()
	r.now = r.at(offset)
	if err := r.manager.ObserveSnapshot(r.t.Context(), []HerdrAgentState{windowState(status, revision, sequence)}, r.now); err != nil {
		r.t.Fatal(err)
	}
}

// stream applies one status-changed event over the daemon's own path.
func (r *windowRestartRig) stream(status string, revision, sequence int64, offset time.Duration) {
	r.t.Helper()
	r.now = r.at(offset)
	d := &Daemon{idleWake: r.manager}
	d.observeIdleWakeStatus(r.t.Context(), HerdrEvent{PaneID: quotaPassPane1, Revision: revision, StateChangeSeq: sequence}, status, r.now)
}

func (r *windowRestartRig) tick(offset time.Duration) {
	r.t.Helper()
	r.now = r.at(offset)
	r.manager.Tick(r.t.Context(), r.now)
}

type windowRow struct {
	eventID, reason, decision     string
	sequence, changedAt, dueAt    int64
	settledAt                     int64
	count, generation, episodeSeq int64
}

func (r *windowRestartRig) row() windowRow {
	r.t.Helper()
	var row windowRow
	if err := r.store.db.QueryRowContext(r.t.Context(), `SELECT upstream_generation,episode_seq FROM idle_wake_panes WHERE pane_id=?`, quotaPassPane1).Scan(&row.generation, &row.episodeSeq); err != nil {
		r.t.Fatal(err)
	}
	if err := r.store.db.QueryRowContext(r.t.Context(), `SELECT COUNT(*) FROM idle_wake_candidates`).Scan(&row.count); err != nil {
		r.t.Fatal(err)
	}
	if row.count == 0 {
		return row
	}
	if err := r.store.db.QueryRowContext(r.t.Context(), `SELECT event_id,state_change_seq,changed_at,due_at,COALESCE(settled_at,0),decision,decision_reason FROM idle_wake_candidates ORDER BY state_change_seq LIMIT 1`).Scan(&row.eventID, &row.sequence, &row.changedAt, &row.dueAt, &row.settledAt, &row.decision, &row.reason); err != nil {
		r.t.Fatal(err)
	}
	return row
}

// decisions reports the quota decisions recorded so far, one string per row.
func (r *windowRestartRig) decisions() []string {
	r.t.Helper()
	rows, err := r.store.db.QueryContext(r.t.Context(), `SELECT event_id||' '||pool||' '||decision||' '||reason FROM quota_stop_decisions ORDER BY event_id`)
	if err != nil {
		r.t.Fatal(err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			r.t.Fatal(err)
		}
		out = append(out, line)
	}
	if err := rows.Err(); err != nil {
		r.t.Fatal(err)
	}
	return out
}

func (r *windowRestartRig) restartLines() int {
	return strings.Count(r.log.String(), "idle-wake window restarted after source reset")
}

// wantSettleAt proves the candidate settles exactly one settle time after the
// window's start, then routes it and returns the one route request.
func (r *windowRestartRig) wantSettleAt(windowStart time.Duration) idleWakeRouteRequest {
	r.t.Helper()
	r.tick(windowStart + windowRestartSettle - time.Millisecond)
	if len(r.requests) != 0 || *r.reads != 0 {
		r.t.Fatalf("before the window ended: requests=%d reads=%d, want none", len(r.requests), *r.reads)
	}
	r.tick(windowStart + windowRestartSettle)
	if len(r.requests) != 1 {
		r.t.Fatalf("route requests at the window's end=%d, want 1", len(r.requests))
	}
	r.route(0, "owner")
	return r.requests[0]
}

// wantOneWake checks that one idle stretch gave one wake to the owner and one
// quota observation. windowEnd is when the window settled; the later ticks stay
// inside the screen's 29 s wait, whose due resume reads the screen again.
func (r *windowRestartRig) wantOneWake(windowEnd time.Duration) {
	r.t.Helper()
	r.tick(windowEnd + time.Second)
	r.tick(windowEnd + idleWakeRouteRetry + time.Second)
	if len(r.requests) != 1 || len(r.emitted) != 1 || *r.reads != 1 || len(r.decisions()) != 1 {
		r.t.Fatalf("requests=%d wakes=%d reads=%d decisions=%v, want one of each", len(r.requests), len(r.emitted), *r.reads, r.decisions())
	}
}

// windowDecision is the decision for the same stretch without any reset: the
// ordinary decision a restarted window must still give.
func windowDecision(t *testing.T) string {
	t.Helper()
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	r.wantSettleAt(time.Second)
	got := r.decisions()
	if len(got) != 1 {
		t.Fatalf("control decisions=%v, want one", got)
	}
	_, decision, _ := strings.Cut(got[0], " ")
	return decision
}

// The stream reconnected inside the 60 s and herdr's counters started again.
// The pane is still done, so the window starts again from that snapshot: the
// same candidate settles 60 s later and its limit screen is read once (hk
// 11786).
func TestIdleWakeWindowRestartObservesLimitScreenAfterReconnect(t *testing.T) {
	want := windowDecision(t)
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	before := r.row()

	const reset = 53 * time.Second
	r.snapshot("done", 1, 1, reset)
	after := r.row()
	if after.generation != 2 {
		t.Fatalf("source generation=%d, want 2: the snapshot must show a reset", after.generation)
	}
	if after.count != 1 || after.eventID != before.eventID || after.sequence != before.sequence || after.decision != "" || after.settledAt != 0 {
		t.Fatalf("candidate before=%+v after=%+v, want the same unsettled row", before, after)
	}
	if after.changedAt != r.at(reset).UnixMilli() || after.dueAt != r.at(reset+windowRestartSettle).UnixMilli() {
		t.Fatalf("window=%+v, want it to start at the snapshot", after)
	}
	if got := r.log.String(); r.restartLines() != 1 || !strings.Contains(got, `level=INFO msg="idle-wake window restarted after source reset" pane=workspace:pane-1 waited_seconds=52`) {
		t.Fatalf("log=%s", got)
	}

	request := r.wantSettleAt(reset)
	if request.EventID != before.eventID || request.ChangedAt != r.at(reset).Format(time.RFC3339Nano) || !validIdleWakeRouteRequest(request) {
		t.Fatalf("route request=%+v", request)
	}
	if got := r.decisions(); len(got) != 1 || got[0] != before.eventID+" "+want {
		t.Fatalf("decisions=%v, want %q for %s", got, want, before.eventID)
	}
	r.wantOneWake(reset + windowRestartSettle)
}

// Every way a snapshot shows a reset restarts the window, whether it says done
// or idle where the stream said done, and the restarted row stays readable by
// the settle step, the route and the quota scan.
func TestIdleWakeWindowRestartForEveryNamespaceReset(t *testing.T) {
	// A working snapshot at (102, workingSequence), then the stream's done at
	// (103, doneSequence), then the reset snapshot. idleFlip adds a
	// done-to-idle stream event before the reset.
	type resetCase struct {
		name             string
		workingSequence  int64
		doneSequence     int64
		snapshotRevision int64
		snapshotSequence int64
		statuses         []string
		idleFlip         bool
	}
	both := []string{"done", "idle"}
	for _, tc := range []resetCase{
		{name: "lower revision", workingSequence: 102, doneSequence: 103, snapshotRevision: 1, snapshotSequence: 104, statuses: both},
		{name: "lower state sequence", workingSequence: 102, doneSequence: 103, snapshotRevision: 104, snapshotSequence: 1, statuses: both},
		{name: "collision with the working snapshot's sequence", workingSequence: 102, snapshotRevision: 103, snapshotSequence: 102, statuses: both},
		{name: "collision with the stream's done sequence", workingSequence: 102, doneSequence: 103, snapshotRevision: 103, snapshotSequence: 103, statuses: []string{"idle"}},
		{name: "first sequence after none", snapshotRevision: 103, snapshotSequence: 103, statuses: both},
		{name: "after a done to idle flip", workingSequence: 102, snapshotRevision: 1, snapshotSequence: 1, statuses: []string{"idle"}, idleFlip: true},
	} {
		for _, status := range tc.statuses {
			t.Run(tc.name+"/"+status, func(t *testing.T) {
				r := newWindowRestartRig(t)
				r.snapshot("working", 102, tc.workingSequence, 0)
				r.stream("done", 103, tc.doneSequence, time.Second)
				if tc.idleFlip {
					r.stream("idle", 103, 0, 2*time.Second)
				}
				before := r.row()
				const reset = 53 * time.Second
				r.snapshot(status, tc.snapshotRevision, tc.snapshotSequence, reset)
				after := r.row()
				if after.generation != 2 {
					t.Fatalf("source generation=%d, want 2: the snapshot must show a reset", after.generation)
				}
				if after.count != 1 || after.eventID != before.eventID || after.sequence != before.sequence || after.decision != "" || after.episodeSeq != before.sequence || after.dueAt != r.at(reset+windowRestartSettle).UnixMilli() {
					t.Fatalf("candidate before=%+v after=%+v", before, after)
				}
				// The next poll shows the same counters: not another reset.
				r.snapshot(status, tc.snapshotRevision, tc.snapshotSequence, reset+5*time.Second)
				request := r.wantSettleAt(reset)
				if request.EventID != before.eventID || !validIdleWakeRouteRequest(request) {
					t.Fatalf("route request=%+v", request)
				}
				r.wantOneWake(reset + windowRestartSettle)
				if r.restartLines() != 1 {
					t.Fatalf("restart log lines=%d, want 1: %s", r.restartLines(), r.log.String())
				}
			})
		}
	}
}

func TestIdleWakeWindowRestartCancelsWhenNamespaceResetShowsAnotherStatus(t *testing.T) {
	for _, status := range []string{"working", "unknown", "blocked"} {
		t.Run(status, func(t *testing.T) {
			r := newWindowRestartRig(t)
			r.snapshot("working", 102, 102, 0)
			r.stream("done", 103, 103, time.Second)
			before := r.row()
			r.snapshot(status, 1, 1, 53*time.Second)
			after := r.row()
			if after.decision != idleWakeDecisionCancelled || after.reason != "source_namespace_reset" || after.changedAt != before.changedAt || after.dueAt != before.dueAt {
				t.Fatalf("candidate=%+v, want cancelled as source_namespace_reset", after)
			}
			r.tick(3 * windowRestartSettle)
			if len(r.requests) != 0 || *r.reads != 0 || r.restartLines() != 0 {
				t.Fatalf("requests=%d reads=%d log=%s", len(r.requests), *r.reads, r.log.String())
			}
		})
	}
}

// A second reset inside the new window starts it again: one settle, 60 s after
// the second one.
func TestIdleWakeWindowRestartAgainOnSecondNamespaceReset(t *testing.T) {
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	before := r.row()
	r.snapshot("done", 50, 50, 30*time.Second)
	r.snapshot("done", 1, 1, 70*time.Second)
	if got := r.row(); got.generation != 3 || got.eventID != before.eventID || got.decision != "" || got.dueAt != r.at(130*time.Second).UnixMilli() {
		t.Fatalf("candidate=%+v", got)
	}
	if got := r.log.String(); r.restartLines() != 2 || !strings.Contains(got, "waited_seconds=29") || !strings.Contains(got, "waited_seconds=40") {
		t.Fatalf("log=%s", got)
	}
	r.wantSettleAt(70 * time.Second)
	r.wantOneWake(130 * time.Second)
}

// A pane that works before the restarted window ends cancels it as any flap.
func TestIdleWakeWindowRestartNamespaceFlapCancels(t *testing.T) {
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	r.snapshot("done", 1, 1, 53*time.Second)
	r.snapshot("working", 2, 2, 83*time.Second)
	if got := r.row(); got.decision != idleWakeDecisionCancelled || got.reason != "state_flap" {
		t.Fatalf("candidate=%+v, want state_flap", got)
	}
	r.tick(3 * windowRestartSettle)
	if len(r.requests) != 0 || *r.reads != 0 || len(r.decisions()) != 0 {
		t.Fatalf("requests=%d reads=%d decisions=%v", len(r.requests), *r.reads, r.decisions())
	}
}

// The restarted window is journalled: a node that restarts between the reset
// and the settle keeps it, and still gives one wake and one observation.
func TestIdleWakeWindowRestartSurvivesNodeRestartAfterNamespaceReset(t *testing.T) {
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	before := r.row()
	const reset = 53 * time.Second
	r.snapshot("done", 1, 1, reset)

	old := r.manager
	path := r.store.Path()
	if err := r.store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err := OpenStore(path)
	if err != nil {
		t.Fatal(err)
	}
	r.store = store
	manager, err := newIdleWakeManager(store, old.inboxRoot, old.settle, old.request, old.enqueue, old.logger)
	if err != nil {
		t.Fatal(err)
	}
	quota, err := newQuotaStopManager(store, old.inboxRoot, true, old.logger)
	if err != nil {
		t.Fatal(err)
	}
	quota.read, quota.hk, quota.send, quota.enqueue = old.quota.read, old.quota.hk, old.quota.send, old.quota.enqueue
	manager.now, manager.quota = old.now, quota
	r.manager = manager

	// Startup recovery never settles a merely due candidate.
	manager.RetrySettled(context.Background(), r.at(reset+2*windowRestartSettle))
	if len(r.requests) != 0 {
		t.Fatalf("route requests from startup recovery=%d", len(r.requests))
	}
	r.snapshot("done", 1, 1, reset+10*time.Second)
	if request := r.wantSettleAt(reset); request.EventID != before.eventID {
		t.Fatalf("route request=%+v, want %s", request, before.eventID)
	}
	r.wantOneWake(reset + windowRestartSettle)
}

func TestIdleWakeWindowRestartLeavesSettledCandidateOnNamespaceReset(t *testing.T) {
	r := newWindowRestartRig(t)
	r.snapshot("working", 102, 102, 0)
	r.stream("done", 103, 103, time.Second)
	r.tick(time.Second + windowRestartSettle)
	before := r.row()
	if before.settledAt == 0 || len(r.requests) != 1 {
		t.Fatalf("candidate=%+v requests=%d, want settled", before, len(r.requests))
	}
	r.snapshot("done", 1, 1, 70*time.Second)
	after := r.row()
	before.generation = 2
	if after != before || r.restartLines() != 0 {
		t.Fatalf("settled candidate before=%+v after=%+v log=%s", before, after, r.log.String())
	}
}

func TestIdleWakeWindowRestartMakesNothingForBaselineNamespaceReset(t *testing.T) {
	r := newWindowRestartRig(t)
	r.snapshot("done", 102, 102, 0)
	r.snapshot("done", 1, 1, 5*time.Second)
	if got := r.row(); got.generation != 2 || got.count != 0 || r.restartLines() != 0 {
		t.Fatalf("baseline reset=%+v log=%s", got, r.log.String())
	}
}
