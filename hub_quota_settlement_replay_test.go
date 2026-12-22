package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestQuotaSettlementRestartsAfterConfirmedMark(t *testing.T) {
	const job, next = "mwr-9740-restart-p1", "mwr-9740-restart-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 2)
	repair := breakQuotaAssignmentAfterMark(t, f, next)
	restartPoolActionHub(t, f)
	if f.hub.jobs[job] != nil {
		t.Fatal("restart restored the predecessor before replay")
	}
	repair()
	// The quota pass must still replay confirmed rows if hk setup fails.
	f.hub.spawnNewApp = func(io.Writer, io.Writer) (*fleet.App, error) {
		return nil, errors.New("hk unavailable")
	}
	f.hub.reconcileQuotaReplacements(t.Context())
	assertQuotaSettlementFinished(t, f, 2)
}

func breakQuotaAssignmentAfterMark(t *testing.T, f *quotaReplaceFixture, next string) func() {
	t.Helper()
	t9640PlaceSuccessor(t, f, f.job, next, t9640Placed)
	done := make(chan int, 1)
	go func() { done <- f.hub.reconcileQuotaReplacements(t.Context()) }()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	command := nodeCommandRead(t, f.node)
	var args nodeJobMarkLostArgs
	want := fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
	if err := json.Unmarshal(command["args"], &args); err != nil || args.EndReason != want {
		t.Fatalf("mark reason = %q, err=%v, want %q", args.EndReason, err, want)
	}
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["state"], f.jobs.records[f.job]["end_reason"] = "lost", args.EndReason
	f.jobs.mu.Unlock()
	repair := t9640BreakAssignment(t, f.hub, f.job)
	nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case got := <-done:
		if got != 1 {
			t.Fatalf("wrote %d pointers, want 1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("quota reconcile did not finish")
	}
	return repair
}

func saveTestQuotaSettlement(t *testing.T, h *HubServer, job, node string, epoch uint64, confirmed bool) quotaSettlement {
	t.Helper()
	next := job + "-q1"
	row, err := h.inbox.store.saveQuotaSettlement(t.Context(), quotaSettlement{
		quotaSettlementKey: quotaSettlementKey{Job: job, Node: node, Epoch: epoch},
		Successor:          next, SuccessorRequest: next + "-request",
		EndReason: fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next),
		Data:      quotaSettlementData{Label: job, Owner: "parent"},
	}, h.now())
	if err != nil {
		t.Fatal(err)
	}
	if confirmed {
		ok, err := h.inbox.store.confirmQuotaSettlement(t.Context(), row.quotaSettlementKey, row.SuccessorRequest)
		if err != nil || !ok {
			t.Fatalf("confirm settlement: matched=%v err=%v", ok, err)
		}
		row.Confirmed = true
	}
	return row
}

func quotaSettlementRows(t *testing.T, h *HubServer) []quotaSettlement {
	t.Helper()
	rows, err := h.inbox.store.dueQuotaSettlements(t.Context(), 100)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// Fill a valid assignment so adding Ended and Lost exceeds the write limit.
func makeQuotaAssignmentEndFail(t *testing.T, h *HubServer, job string, epoch uint64) func() {
	t.Helper()
	assignment := hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: epoch, Fenced: []string{"z"}}
	body, err := json.Marshal(assignment)
	if err != nil {
		t.Fatal(err)
	}
	for range (hubOwnerAssignmentMaxBytes - len(body)) / len(`,"z"`) {
		assignment.Fenced = append(assignment.Fenced, "z")
	}
	if err := h.saveOwnerAssignment(assignment, false); err != nil {
		t.Fatal(err)
	}
	return func() {
		assignment.Fenced = []string{"z"}
		if err := h.saveOwnerAssignment(assignment, false); err != nil {
			t.Fatal(err)
		}
	}
}

func assertQuotaSettlementFinished(t *testing.T, f *quotaReplaceFixture, epoch uint64) {
	t.Helper()
	t9640AssertEnded(t, f.hub, f.job)
	t9656AssertAssignment(t, f.hub, f.job, "machine-a", epoch, true)
	if rows := quotaSettlementRows(t, f.hub); len(rows) != 0 {
		t.Fatalf("finished quota settlements still stored: %+v", rows)
	}
}

func TestQuotaSettlementRestartsAfterPaneClose(t *testing.T) {
	const job, next = "mwr-9740-before-pointer-p1", "mwr-9740-before-pointer-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 2)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.hub.replaceQuotaStopped(ctx, "machine-a", quotaStopEvent(job, "claude"))
	}()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
	capture := nodeCommandRead(t, f.node)
	rows := quotaSettlementRows(t, f.hub)
	want := fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
	if len(rows) != 1 || rows[0].Confirmed || rows[0].Job != job || rows[0].Node != "machine-a" || rows[0].Epoch != 2 ||
		rows[0].Successor != next || rows[0].EndReason != want || rows[0].Data != (quotaSettlementData{Label: job, Owner: "parent", SpawnRequest: f.holder.Request.RequestID}) {
		t.Fatalf("before pane close, stored settlements = %+v", rows)
	}
	nodeCommandReplyTo(t, f.node, capture, map[string]any{"result": map[string]any{"outcome": nodeCaptureScreen, "saved": "/jobs/" + job + "/pane-screen.txt"}})
	nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodePaneClosed}})
	eventually(t, 2*time.Second, "the successor claim before the pointer", func() bool {
		return len(spawnOperations(t, f.hub, next)) == 1
	})
	cancel()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("replacement did not stop at the restart")
	}
	restartPoolActionHub(t, f)
	if f.hub.jobs[job] != nil {
		t.Fatal("restart has a predecessor record")
	}
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil || task.Request.RequestID != rows[0].SuccessorRequest {
		t.Fatalf("successor claim = %+v, err=%v", task, err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, t9640Placed, f.hub.now()); err != nil {
		t.Fatal(err)
	}
	wrote := make(chan int, 1)
	go func() { wrote <- f.hub.reconcileQuotaReplacements(t.Context()) }()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	mark := nodeCommandRead(t, f.node)
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", want
	f.jobs.mu.Unlock()
	nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case got := <-wrote:
		if got != 1 {
			t.Fatalf("wrote %d pointers, want 1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("quota reconcile did not finish")
	}
	assertQuotaSettlementFinished(t, f, 2)
}

func TestQuotaSettlementRestartsWithUnconfirmedMark(t *testing.T) {
	for _, successor := range []string{"failed", "removed"} {
		t.Run(successor, func(t *testing.T) {
			const job, next = "mwr-9740-lost-reply-p1", "mwr-9740-lost-reply-p1-q1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			t9656SaveAssignment(t, f.hub, job, "machine-a", 2)
			t9640PlaceSuccessor(t, f, job, next, t9640Placed)
			wrote := make(chan int, 1)
			go func() { wrote <- f.hub.reconcileQuotaReplacements(t.Context()) }()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
			mark := nodeCommandRead(t, f.node)
			f.jobs.mu.Lock()
			f.jobs.records[job]["state"] = "lost"
			f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
			f.jobs.failGets = 10
			f.jobs.mu.Unlock()
			nodeCommandReplyTo(t, f.node, mark, map[string]any{"error": "mark_lost_failed"})
			select {
			case got := <-wrote:
				if got != 0 {
					t.Fatalf("wrote %d pointers after lost reply, want 0", got)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("quota reconcile did not finish")
			}
			restartPoolActionHub(t, f)
			if f.hub.jobs[job] != nil {
				t.Fatal("restart has a predecessor record")
			}
			store := f.hub.inbox.store
			query := `UPDATE spawn_operations SET status='failed' WHERE job=?`
			if successor == "removed" {
				query = `UPDATE spawn_operations SET replaced_from=NULL WHERE job=?`
			}
			if _, err := store.db.ExecContext(t.Context(), store.q(query), next); err != nil {
				t.Fatal(err)
			}
			f.hub.reconcileQuotaReplacements(t.Context())
			if rows := quotaSettlementRows(t, f.hub); len(rows) != 1 || rows[0].Confirmed {
				t.Fatalf("during hk outage, stored settlements = %+v", rows)
			}
			t9656AssertAssignment(t, f.hub, job, "machine-a", 2, false)
			f.jobs.mu.Lock()
			f.jobs.failGets = 0
			f.jobs.mu.Unlock()
			f.hub.reconcileQuotaReplacements(t.Context())
			assertQuotaSettlementFinished(t, f, 2)
		})
	}
}

func TestQuotaSettlementSaveFailureKeepsStopUnacknowledged(t *testing.T) {
	for _, claimed := range []bool{false, true} {
		t.Run(fmt.Sprintf("successor claimed=%v", claimed), func(t *testing.T) {
			const job, next = "mwr-9740-save-failure-p1", "mwr-9740-save-failure-p1-q1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			t9656SaveAssignment(t, f.hub, job, "machine-a", 2)
			if claimed {
				t9640PlaceSuccessor(t, f, job, next, t9640Placed)
			}
			if _, err := f.hub.inbox.store.db.ExecContext(t.Context(), `DROP TABLE quota_settlements`); err != nil {
				t.Fatal(err)
			}
			type result struct{ placed, acked bool }
			done := make(chan result, 1)
			go func() {
				var got result
				_, got.placed = f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { got.acked = true }, nil)
				done <- got
			}()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
			// A capture, close or mark command would block waiting for a reply.
			select {
			case got := <-done:
				if got != (result{}) {
					t.Fatalf("save failure produced %+v", got)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("replacement did not return before touching the pane")
			}
			f.jobs.mu.Lock()
			state := f.jobs.records[job]["state"]
			f.jobs.mu.Unlock()
			if state != "spawned" {
				t.Fatalf("predecessor state = %v, want spawned", state)
			}
			t9656AssertAssignment(t, f.hub, job, "machine-a", 2, false)
		})
	}
}

func TestQuotaSettlementReplayDropsMovedOrDifferentlyEndedAssignment(t *testing.T) {
	for _, state := range []string{"other node", "other epoch", "back to same node", "hk owner moved", "other end", "completed"} {
		t.Run(state, func(t *testing.T) {
			const job = "mwr-9740-moved-p1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			confirmed := state == "other node" || state == "other epoch" || state == "back to same node"
			row := saveTestQuotaSettlement(t, h, job, "machine-a", 1, confirmed)
			restartPoolActionHub(t, f)
			h = f.hub
			if h.jobs[job] != nil {
				t.Fatal("restart has a predecessor record")
			}
			node, epoch := row.Node, row.Epoch
			switch state {
			case "other node":
				node, epoch = "machine-b", 2
			case "other epoch":
				epoch = 2
			case "back to same node":
				t9656SaveAssignment(t, h, job, "machine-b", 2)
				epoch = 3
			}
			t9656SaveAssignment(t, h, job, node, epoch)
			f.jobs.mu.Lock()
			record := f.jobs.records[job]
			switch state {
			case "hk owner moved":
				record["owner_node"], record["owner_epoch"] = "machine-a", 2
			case "other end":
				record["state"], record["end_reason"] = "lost", row.EndReason+"-different"
			case "completed":
				record["state"] = "completed"
			}
			f.jobs.mu.Unlock()
			h.reconcileQuotaReplacements(t.Context())
			t9656AssertAssignment(t, h, job, node, epoch, false)
			if jobs := h.ownJobs("parent"); len(jobs) != 0 {
				t.Fatalf("replay rebuilt a nonmatching predecessor: %+v", jobs)
			}
			if rows := quotaSettlementRows(t, h); len(rows) != 0 {
				t.Fatalf("replay kept a nonmatching row: %+v", rows)
			}
		})
	}
}

func TestQuotaSettlementUnconfirmedMoveSkipsHK(t *testing.T) {
	for _, source := range []string{"registry", "disk"} {
		t.Run(source, func(t *testing.T) {
			const job = "mwr-9740-local-move-p1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			saveTestQuotaSettlement(t, h, job, "machine-a", 1, false)
			if source == "registry" {
				t9640Seed(f, job, "machine-b", roleHeldPane)
			} else {
				t9656SaveAssignment(t, h, job, "machine-b", 2)
				t9656SaveAssignment(t, h, job, "machine-a", 3)
			}
			f.jobs.mu.Lock()
			f.jobs.failGets = 1
			f.jobs.mu.Unlock()
			h.reconcileQuotaReplacements(t.Context())
			f.jobs.mu.Lock()
			unusedReads := f.jobs.failGets
			f.jobs.mu.Unlock()
			if rows := quotaSettlementRows(t, h); len(rows) != 0 || unusedReads != 1 {
				t.Fatalf("moved assignment kept %d rows and made %d hk reads, want zero of each", len(rows), 1-unusedReads)
			}
			if source == "registry" {
				t9640AssertLive(t, h, job)
			} else {
				t9656AssertAssignment(t, h, job, "machine-a", 3, false)
			}
		})
	}
}

func TestQuotaSettlementSameEndedGrantRestoresRegistry(t *testing.T) {
	const job = "mwr-9740-local-ended-p1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	h := f.hub
	t9656SaveAssignment(t, h, job, "machine-a", 1)
	row := saveTestQuotaSettlement(t, h, job, "machine-a", 1, false)
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", row.EndReason
	f.jobs.mu.Unlock()
	if err := h.endOwnerAssignmentAs(job, "machine-a", 1, true); err != nil {
		t.Fatal(err)
	}
	restartPoolActionHub(t, f)
	if f.hub.jobs[job] != nil {
		t.Fatal("restart already has a predecessor record")
	}
	f.hub.reconcileQuotaReplacements(t.Context())
	assertQuotaSettlementFinished(t, f, 1)
}

func TestQuotaSettlementExpiresMissingRecordOnHubClock(t *testing.T) {
	const job = "mwr-9740-expiry-p1"
	var logs synchronizedBuffer
	var ms atomic.Int64
	ms.Store(quotaSettlementStart.UnixMilli())
	clock := func() time.Time { return time.UnixMilli(ms.Load()) }
	f := newQuotaReplaceFixtureConfigured(t, "reviewer", job, nil, slog.New(slog.NewTextHandler(&logs, nil)), clock)
	h := f.hub
	f.jobs.mu.Lock()
	delete(f.jobs.records, job)
	f.jobs.mu.Unlock()
	saveTestQuotaSettlement(t, h, job, "machine-a", 1, false)
	ms.Add(quotaSettlementMaxAge.Milliseconds())
	h.reconcileQuotaReplacements(t.Context())
	if rows := quotaSettlementRows(t, h); len(rows) != 1 {
		t.Fatalf("at 7 days stored rows = %+v, want one", rows)
	}
	ms.Add(1)
	h.reconcileQuotaReplacements(t.Context())
	h.reconcileQuotaReplacements(t.Context())
	if rows := quotaSettlementRows(t, h); len(rows) != 0 {
		t.Fatalf("expired settlements = %+v", rows)
	}
	if got := strings.Count(logs.String(), "quota-stop predecessor settlement expired"); got != 1 {
		t.Fatalf("expiry warnings = %d, want one", got)
	}
}

func TestQuotaSettlementImplementerUsesDiskGrantAfterRestart(t *testing.T) {
	testQuotaImplementerLostReply(t, true)
}

func TestQuotaSettlementReplayKeepsHeartbeatSuccessorAndRole(t *testing.T) {
	const job, next = "mwr-9740-heartbeat-p1", "mwr-9740-heartbeat-p1-q1"
	f := newQuotaReplaceFixture(t, "implementer", job)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	store := f.hub.inbox.store
	request, err := quotaReplacementRequest(f.holder.Request, job, next, "claude", "claude", "implementer")
	if err != nil {
		t.Fatal(err)
	}
	reason := fleet.QuotaStopEndReason("claude", time.Time{}, "handed_over_to", next)
	row, err := f.hub.saveQuotaClose(t.Context(), quotaSettlementKey{Job: job, Node: "machine-a", Epoch: 1}, f.holder, job, next, request.RequestID, reason)
	if err != nil || !f.hub.confirmQuotaSettlement(t.Context(), row) {
		t.Fatalf("save and confirm settlement: %v", err)
	}
	if err := store.releaseCompletedSpawnRole(t.Context(), f.holder.Request.RequestID, "42:implementer"); err != nil {
		t.Fatal(err)
	}
	successor, _, err := store.claimSpawnFrom(t.Context(), request, next, "parent", f.hub.now(), job)
	if err != nil {
		t.Fatal(err)
	}
	placeSuccessor(t, f, next)
	t9656SaveAssignment(t, f.hub, next, "machine-b", 1)
	restartPoolActionHub(t, f)
	h := f.hub
	if h.jobs[job] != nil {
		t.Fatal("restart has a predecessor record")
	}
	h.observeActiveJobsContext(t.Context(), "machine-b", []HubActiveJob{{JobID: next, AgentLabel: next, Epoch: 1, OwnerLane: "parent"}}, h.now())
	t9640AssertLive(t, h, next)
	role := taskRoleOf(t, h, successor.Request.RequestID)
	if role == "" {
		t.Fatal("successor has no role before replay")
	}
	// Confirmed replay runs even if the successor scan cannot read the store.
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `ALTER TABLE spawn_operations RENAME TO unavailable_spawn_operations`); err != nil {
		t.Fatal(err)
	}
	h.reconcileQuotaReplacements(t.Context())
	if _, err := h.inbox.store.db.ExecContext(t.Context(), `ALTER TABLE unavailable_spawn_operations RENAME TO spawn_operations`); err != nil {
		t.Fatal(err)
	}
	assertQuotaSettlementFinished(t, f, 1)
	t9640AssertLive(t, h, next)
	if got := taskRoleOf(t, h, successor.Request.RequestID); role != got {
		t.Fatalf("replay released successor role %q, got %q", role, got)
	}

	// A retry after the end already reached the registry emits no second event.
	saveTestQuotaSettlement(t, h, job, "machine-a", 1, true)
	h.reconcilePoolActions(t.Context())
	assertQuotaSettlementFinished(t, f, 1)
}

type slowQuotaSettlementJobs struct {
	*quotaJobs
	mu    sync.Mutex
	delay time.Duration
	reads []string
}

func (s *slowQuotaSettlementJobs) Get(ctx context.Context, id string) (map[string]any, error) {
	if !strings.HasPrefix(id, "pending-9740-") {
		return s.quotaJobs.Get(ctx, id)
	}
	s.mu.Lock()
	s.reads = append(s.reads, id)
	delay := s.delay
	s.mu.Unlock()
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return s.quotaJobs.Get(ctx, id)
	}
}

func (s *slowQuotaSettlementJobs) takeReads() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	reads := s.reads
	s.reads = nil
	return reads
}

func TestQuotaSettlementPassWritesFirstAndReachesEveryRow(t *testing.T) {
	const job, next = "mwr-9740-due-p1", "mwr-9740-due-p1-q1"
	fixed := func() time.Time { return quotaSettlementStart }
	f := newQuotaReplaceFixtureConfigured(t, "reviewer", job, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), fixed)
	h := f.hub
	h.quotaRetryBudget = 70 * time.Millisecond
	t9656SaveAssignment(t, h, job, "machine-a", 1)
	t9640PlaceSuccessor(t, f, job, next, t9640Placed)
	for i := range 60 {
		saveTestQuotaSettlement(t, h, fmt.Sprintf("pending-9740-%02d", i), "machine-a", 1, false)
	}
	slow := &slowQuotaSettlementJobs{quotaJobs: f.jobs, delay: 25 * time.Millisecond}
	h.spawnNewApp = func(io.Writer, io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: slow, Out: io.Discard, Err: io.Discard}, nil
	}
	wrote := make(chan int, 1)
	go func() { wrote <- h.reconcileQuotaReplacements(t.Context()) }()
	roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	mark := nodeCommandRead(t, f.node)
	if reads := slow.takeReads(); len(reads) != 0 {
		t.Fatalf("pending settlements read before the due pointer: %v", reads)
	}
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"] = "lost"
	f.jobs.mu.Unlock()
	start := time.Now()
	nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
	select {
	case got := <-wrote:
		if got != 1 {
			t.Fatalf("wrote %d pointers, want 1", got)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("quota reconcile did not finish")
	}
	if elapsed := time.Since(start); elapsed > 10*h.quotaRetryBudget {
		t.Fatalf("settlement reads took %v, budget %v", elapsed, h.quotaRetryBudget)
	}
	first := slow.takeReads()
	// With 25 ms reads and a 70 ms budget, the pass cannot finish three reads.
	if len(first) == 0 || len(first) > 3 || first[0] != "pending-9740-00" {
		t.Fatalf("first budgeted reads = %v", first)
	}
	h.quotaRetryBudget = time.Second
	slow.mu.Lock()
	slow.delay = 0
	slow.mu.Unlock()
	seen := map[string]bool{}
	for _, id := range first {
		seen[id] = true
	}
	for range 3 {
		h.reconcileQuotaReplacements(t.Context())
		reads := slow.takeReads()
		if len(reads) != 50 {
			t.Fatalf("read %d settlements, want 50", len(reads))
		}
		for _, id := range reads {
			seen[id] = true
		}
	}
	if len(seen) != 60 {
		t.Fatalf("passes reached %d distinct rows, want 60", len(seen))
	}
}

func TestQuotaSettlementCapturesTheExactAssignment(t *testing.T) {
	for _, test := range []struct {
		name, residentNode, diskNode   string
		resident, disk, hk, want       uint64
		diskEnded, unreadable, wantErr bool
	}{
		{name: "memory only", residentNode: "machine-a", resident: 3, want: 3},
		{name: "memory and disk agree", residentNode: "machine-a", diskNode: "machine-a", resident: 3, disk: 3, want: 3},
		{name: "disk only", diskNode: "machine-a", disk: 3, want: 3},
		{name: "disk already ended", diskNode: "machine-a", disk: 3, diskEnded: true, hk: 3},
		{name: "unreadable disk with memory", residentNode: "machine-a", resident: 3, unreadable: true, want: 3},
		{name: "unreadable disk with hk grant", unreadable: true, hk: 3, want: 3},
		{name: "unreadable disk without grant", unreadable: true, wantErr: true},
		{name: "disk names another host", residentNode: "machine-a", diskNode: "machine-b", resident: 3, disk: 3},
		{name: "memory names another host", residentNode: "machine-b", diskNode: "machine-a", resident: 3, disk: 3},
		{name: "disk names another epoch", residentNode: "machine-a", diskNode: "machine-a", resident: 3, disk: 4},
		{name: "hk only", hk: 3, want: 3},
		{name: "holder host only"},
	} {
		t.Run(test.name, func(t *testing.T) {
			const job = "mwr-9740-capture-p1"
			h := &HubServer{jobs: make(map[string]*hubJobRecord), ownerTransferDir: t.TempDir()}
			holder := hubSpawnTask{Job: job, Outcome: hubSpawnOutcome{Host: "machine-a"}}
			if test.resident != 0 {
				h.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{Epoch: test.resident}, Node: test.residentNode}
			}
			if test.disk != 0 {
				if err := h.saveOwnerAssignment(hubOwnerAssignment{Job: job, Node: test.diskNode, Epoch: test.disk, Ended: test.diskEnded}, false); err != nil {
					t.Fatal(err)
				}
			}
			if test.unreadable {
				t9640BreakAssignment(t, h, job)
			}
			record := map[string]any{}
			if test.hk != 0 {
				record["owner_node"], record["owner_epoch"] = "machine-a", test.hk
			}
			want := quotaSettlementKey{}
			if test.want != 0 {
				want = quotaSettlementKey{Job: job, Node: "machine-a", Epoch: test.want}
			}
			if got, err := h.quotaCloseAssignment(holder, record); got != want || (err != nil) != test.wantErr {
				t.Fatalf("captured %+v, err=%v, want %+v with read error=%v", got, err, want, test.wantErr)
			}
		})
	}
}

func TestQuotaSettlementCommittedPointerSaveFailureKeepsStopUnacknowledged(t *testing.T) {
	const job, next = "mwr-9740-legacy-save-p1", "mwr-9740-legacy-save-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9640PlaceSuccessor(t, f, job, next, hubSpawnOutcome{RC: 1, Stage: "failed", Host: quotaPlaced})
	reason := fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", reason
	f.jobs.mu.Unlock()
	store := f.hub.inbox.store
	if _, err := store.db.ExecContext(t.Context(), `ALTER TABLE quota_settlements RENAME TO unavailable_quota_settlements`); err != nil {
		t.Fatal(err)
	}
	acked := false
	f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { acked = true }, nil)
	if acked {
		t.Fatal("stop was acknowledged while the committed pointer's settlement could not be stored")
	}
	if lines := ownerLines(t, f.hub, "quota-giveup:"); len(lines) != 0 {
		t.Fatalf("committed replacement generated a give-up notice: %v", lines)
	}
	if _, err := store.db.ExecContext(t.Context(), `ALTER TABLE unavailable_quota_settlements RENAME TO quota_settlements`); err != nil {
		t.Fatal(err)
	}
	f.hub.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { acked = true }, nil)
	if !acked {
		t.Fatal("the committed replacement was not acknowledged after storage recovered")
	}
	assertQuotaSettlementFinished(t, f, 1)
}

func TestQuotaSettlementLegacyCommittedPointerOutlivesStartProof(t *testing.T) {
	const job = "mwr-9740-legacy-proof-p1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9640Seed(f, job, "machine-a", roleHeldPane)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	successor := f.bindSuccessor(t, f.quotaClaimedSuccessor(t, "accepted"), true)
	if _, proven := f.hub.quotaStartProof(t.Context(), successor.Request.RequestID); proven {
		t.Fatal("the successor already has a start proof")
	}
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"] = "lost"
	f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", successor.Job)
	f.jobs.mu.Unlock()
	if wrote := f.hub.reconcileQuotaReplacements(t.Context()); wrote != 0 {
		t.Fatalf("wrote %d pointers, want none", wrote)
	}
	assertQuotaSettlementFinished(t, f, 1)
}

func TestQuotaSettlementUnreadableAssignmentBeforeClose(t *testing.T) {
	for _, path := range []struct {
		name                            string
		memory, hkGrant, claimed, moved bool
	}{
		{name: "memory survives restart", memory: true},
		{name: "memory followed by a different disk epoch", memory: true, moved: true},
		{name: "hk grant on claimed successor", hkGrant: true, claimed: true},
		{name: "no proof"},
		{name: "no proof on claimed successor", claimed: true},
	} {
		t.Run(path.name, func(t *testing.T) {
			const job, next = "mwr-9740-unreadable-p1", "mwr-9740-unreadable-p1-q1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			if path.memory {
				t9640Seed(f, job, "machine-a", roleHeldPane)
			}
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			if path.hkGrant {
				f.jobs.mu.Lock()
				f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = "machine-a", 1
				f.jobs.mu.Unlock()
			}
			repair := t9640BreakAssignment(t, h, job)
			if path.claimed {
				t9640PlaceSuccessor(t, f, job, next, t9640Placed)
			}
			done := make(chan bool, 1)
			go func() {
				acked := false
				h.replaceQuotaStoppedAck(t.Context(), "machine-a", quotaStopEvent(job, "claude"), func() { acked = true }, nil)
				done <- acked
			}()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
			if !path.memory && !path.hkGrant {
				select {
				case acked := <-done:
					if acked {
						t.Fatal("unreadable assignment was acknowledged without an epoch")
					}
				case <-time.After(3 * time.Second):
					t.Fatal("replacement tried to close the pane without an epoch")
				}
				if rows := quotaSettlementRows(t, h); len(rows) != 0 {
					t.Fatalf("no grant, got settlements %+v", rows)
				}
				repair()
				t9656AssertAssignment(t, h, job, "machine-a", 1, false)
				return
			}

			capture := nodeCommandRead(t, f.node)
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].Epoch != 1 || rows[0].Node != "machine-a" || rows[0].Confirmed {
				t.Fatalf("before pane close, stored settlements = %+v, want an unconfirmed row at machine-a epoch 1", rows)
			}
			nodeCommandReplyTo(t, f.node, capture, map[string]any{"result": map[string]any{"outcome": nodeCaptureScreen, "saved": "/jobs/" + job + "/pane-screen.txt"}})
			nodeCommandReplyTo(t, f.node, nodeCommandRead(t, f.node), map[string]any{"result": map[string]any{"outcome": nodePaneClosed}})
			if !path.claimed {
				eventually(t, 2*time.Second, "the successor claim", func() bool {
					return len(spawnOperations(t, h, next)) == 1
				})
				placeSuccessor(t, f, next)
			}
			mark := nodeCommandRead(t, f.node)
			f.jobs.mu.Lock()
			f.jobs.records[job]["state"] = "lost"
			f.jobs.records[job]["end_reason"] = fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
			f.jobs.mu.Unlock()
			nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
			select {
			case acked := <-done:
				if !acked {
					t.Fatal("replacement with a durable settlement kept the stop unacknowledged")
				}
			case <-time.After(3 * time.Second):
				t.Fatal("replacement did not finish")
			}
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || !rows[0].Confirmed {
				t.Fatalf("unreadable assignment after mark, stored settlements = %+v, want one confirmed row", rows)
			}
			restartPoolActionHub(t, f)
			h = f.hub
			if h.jobs[job] != nil {
				t.Fatal("restart has a predecessor record")
			}
			h.reconcilePoolActions(t.Context())
			if rows := quotaSettlementRows(t, h); len(rows) != 1 {
				t.Fatalf("assignment still unreadable after restart, got %+v", rows)
			}
			repair()
			if path.moved {
				t9656SaveAssignment(t, h, job, "machine-a", 2)
			}
			h.reconcilePoolActions(t.Context())
			if path.moved {
				t9656AssertAssignment(t, h, job, "machine-a", 2, false)
				if h.jobs[job] != nil || len(quotaSettlementRows(t, h)) != 0 {
					t.Fatal("replay restored a loss for the earlier epoch or kept its settlement")
				}
			} else {
				assertQuotaSettlementFinished(t, f, 1)
			}
		})
	}
}

func TestQuotaSettlementExpiredAgeAndHKReadOutcome(t *testing.T) {
	for _, state := range []string{"live", "lost"} {
		t.Run(state, func(t *testing.T) {
			const job, next = "mwr-9740-old-pointer-p1", "mwr-9740-old-pointer-p1-q1"
			var logs synchronizedBuffer
			var ms atomic.Int64
			ms.Store(quotaSettlementStart.UnixMilli())
			clock := func() time.Time { return time.UnixMilli(ms.Load()) }
			f := newQuotaReplaceFixtureConfigured(t, "reviewer", job, nil, slog.New(slog.NewTextHandler(&logs, nil)), clock)
			h := f.hub
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			row := saveTestQuotaSettlement(t, h, job, "machine-a", 1, false)
			ms.Add(quotaSettlementMaxAge.Milliseconds() + 1)
			f.jobs.mu.Lock()
			f.jobs.failGets = 1
			f.jobs.mu.Unlock()
			h.reconcileQuotaReplacements(t.Context())
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].Confirmed {
				t.Fatalf("after failed hk read, settlements = %+v, want one unconfirmed row", rows)
			}
			if state == "lost" {
				f.jobs.mu.Lock()
				f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", row.EndReason
				f.jobs.mu.Unlock()
				h.reconcileQuotaReplacements(t.Context())
				assertQuotaSettlementFinished(t, f, 1)
				return
			}
			h.reconcileQuotaReplacements(t.Context())
			if rows := quotaSettlementRows(t, h); len(rows) != 0 {
				t.Fatalf("after successful live read, settlements = %+v, want none", rows)
			}
			if got := strings.Count(logs.String(), "quota-stop predecessor settlement expired"); got != 1 {
				t.Fatalf("expiry warnings = %d, want one", got)
			}
			t9640PlaceSuccessor(t, f, job, next, t9640Placed)
			wrote := make(chan int, 1)
			go func() { wrote <- h.reconcileQuotaReplacements(t.Context()) }()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
			mark := nodeCommandRead(t, f.node)
			var args nodeJobMarkLostArgs
			if err := json.Unmarshal(mark["args"], &args); err != nil || args.EndReason != row.EndReason {
				t.Fatalf("later mark reason = %q, err=%v, want %q", args.EndReason, err, row.EndReason)
			}
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].CreatedMS != ms.Load() || rows[0].Confirmed {
				t.Fatalf("later mark, settlements = %+v, want a fresh unconfirmed row", rows)
			}
			f.jobs.mu.Lock()
			f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", args.EndReason
			f.jobs.mu.Unlock()
			nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
			select {
			case got := <-wrote:
				if got != 1 {
					t.Fatalf("later reconcile wrote %d pointers, want 1", got)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("later quota reconcile did not finish")
			}
			assertQuotaSettlementFinished(t, f, 1)
		})
	}
}

func TestQuotaSettlementCompletedReplyUsesTerminalRecord(t *testing.T) {
	for _, state := range []string{"unavailable", "saved pointer", "completed"} {
		t.Run(state, func(t *testing.T) {
			const job, next = "mwr-9740-terminal-p1", "mwr-9740-terminal-p1-q1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			t9640PlaceSuccessor(t, f, job, next, t9640Placed)
			successor, err := h.inbox.store.latestSpawnForJob(t.Context(), next)
			if err != nil {
				t.Fatal(err)
			}
			app, err := h.newSpawnApp(io.Discard, io.Discard)
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan bool, 1)
			go func() { done <- h.reconcileQuotaReplacement(t.Context(), app, successor, job) }()
			roleReplyPanes(t, f.node, nodeCommandRead(t, f.node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
			mark := nodeCommandRead(t, f.node)
			reason := fleet.QuotaStopEndReason("claude", time.Time{}, "replaced_by", next)
			reads := 0
			f.jobs.mu.Lock()
			f.jobs.afterGet = func(string) { reads++ }
			switch state {
			case "unavailable":
				f.jobs.failGets = 2
			case "saved pointer":
				f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", reason
			case "completed":
				f.jobs.records[job]["state"] = "completed"
			}
			f.jobs.mu.Unlock()
			nodeCommandReplyTo(t, f.node, mark, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostCompleted}})
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatal("quota pointer finalizer did not return")
			}
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].Confirmed {
				t.Fatalf("settlements immediately after completed reply = %+v, want one unconfirmed row", rows)
			}
			f.jobs.mu.Lock()
			gotReads, pendingFailures := reads, f.jobs.failGets
			f.jobs.mu.Unlock()
			if state == "unavailable" {
				if gotReads != 0 || pendingFailures != 1 {
					t.Fatalf("completion check made %d successful reads with %d failures left, want one failed lookup", gotReads, pendingFailures)
				}
			} else if gotReads != 1 {
				t.Fatalf("completion check made %d hk reads, want the existing terminal lookup only", gotReads)
			}
			if state == "unavailable" {
				restartPoolActionHub(t, f)
				h = f.hub
				if h.jobs[job] != nil {
					t.Fatal("restart has a predecessor record")
				}
				if err := h.replayQuotaSettlements(t.Context(), app); err != nil {
					t.Fatal(err)
				}
				if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].Confirmed {
					t.Fatalf("settlements after unavailable replay = %+v, want one unconfirmed row", rows)
				}
				f.jobs.mu.Lock()
				f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", reason
				f.jobs.mu.Unlock()
			}
			if err := h.replayQuotaSettlements(t.Context(), app); err != nil {
				t.Fatal(err)
			}
			if state == "completed" {
				t9656AssertAssignment(t, h, job, "machine-a", 1, false)
				if rows := quotaSettlementRows(t, h); len(rows) != 0 {
					t.Fatalf("settlements after a different terminal result = %+v, want none", rows)
				}
			} else {
				assertQuotaSettlementFinished(t, f, 1)
			}
		})
	}
}

func TestQuotaSettlementFillsRestoredPredecessorMetadata(t *testing.T) {
	const job, next = "mwr-9740-restore-p1", "mwr-9740-restore-p1-q1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	assignment := hubOwnerAssignment{Job: job, Node: "machine-a", Epoch: 2}
	if err := f.hub.saveOwnerAssignment(assignment, false); err != nil {
		t.Fatal(err)
	}
	f.jobs.mu.Lock()
	f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = assignment.Node, assignment.Epoch
	f.jobs.mu.Unlock()
	restartPoolActionHub(t, f)
	if !f.hub.restoreOwnerAssignment(t.Context(), assignment) {
		t.Fatal("failed to restore the active grant from disk")
	}
	t9640ReconcileWrite(t, f, job, next)
	assertQuotaSettlementFinished(t, f, 2)
	f.hub.mu.Lock()
	label := f.hub.jobs[job].AgentLabel
	f.hub.mu.Unlock()
	if label != job {
		t.Fatalf("restored job label = %q, want %q", label, job)
	}
}

func TestQuotaSettlementConfirmedTransferProofSurvivesRestart(t *testing.T) {
	for _, confirmed := range []bool{true, false} {
		t.Run(fmt.Sprintf("initially confirmed=%t", confirmed), func(t *testing.T) {
			const job = "mwr-9740-transfer-p1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			t9656SaveAssignment(t, h, job, "machine-a", 1)
			intent := hubOwnerTransfer{Job: job, From: "machine-a", To: "offline-node", Epoch: 1}
			if err := h.saveOwnerTransfer(intent); err != nil {
				t.Fatal(err)
			}
			row := saveTestQuotaSettlement(t, h, job, "machine-a", 1, confirmed)
			f.jobs.mu.Lock()
			f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", row.EndReason
			f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = row.Node, row.Epoch
			f.jobs.mu.Unlock()
			var repair func()
			if !confirmed {
				repair = makeQuotaAssignmentEndFail(t, h, job, 1)
				h.reconcileQuotaReplacements(t.Context())
				if rows := quotaSettlementRows(t, h); len(rows) != 1 || !rows[0].Confirmed {
					t.Fatalf("after failed assignment write, settlements = %+v, want one confirmed row", rows)
				}
			}
			restartPoolActionHub(t, f)
			h = f.hub
			if h.jobs[job] != nil {
				t.Fatal("restart has a predecessor record")
			}
			if repair != nil {
				repair()
			}
			f.jobs.mu.Lock()
			f.jobs.failGets = 1
			f.jobs.mu.Unlock()
			h.reconcilePoolActions(t.Context())
			f.jobs.mu.Lock()
			readMisses := f.jobs.failGets
			f.jobs.mu.Unlock()
			if readMisses != 1 {
				t.Fatal("confirmed-only pass read hk")
			}
			h.reconcileQuotaReplacements(t.Context())
			if rows := quotaSettlementRows(t, h); len(rows) != 1 || !rows[0].Confirmed {
				t.Fatalf("after temporary hk outage, settlements = %+v, want one confirmed row", rows)
			}
			t9656AssertAssignment(t, h, job, "machine-a", 1, false)
			reads := 0
			f.jobs.mu.Lock()
			f.jobs.afterGet = func(string) { reads++ }
			f.jobs.mu.Unlock()
			h.reconcileQuotaReplacements(t.Context())
			f.jobs.mu.Lock()
			gotReads := reads
			f.jobs.mu.Unlock()
			if gotReads != 1 {
				t.Fatalf("confirmed transfer proof read hk %d times, want one", gotReads)
			}
			assertQuotaSettlementFinished(t, f, 1)
			if found, err := h.hasOwnerTransfer(intent); err != nil || found {
				t.Fatalf("offline destination transfer remains: found=%v err=%v", found, err)
			}
		})
	}
}

func TestQuotaSettlementConfirmedWithoutTransferSkipsHK(t *testing.T) {
	const job = "mwr-9740-offline-hk-p1"
	f := newQuotaReplaceFixture(t, "reviewer", job)
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	saveTestQuotaSettlement(t, f.hub, job, "machine-a", 1, true)
	restartPoolActionHub(t, f)
	f.jobs.mu.Lock()
	f.jobs.failGets = 1
	f.jobs.mu.Unlock()
	f.hub.reconcileQuotaReplacements(t.Context())
	assertQuotaSettlementFinished(t, f, 1)
	f.jobs.mu.Lock()
	pendingFailures := f.jobs.failGets
	f.jobs.mu.Unlock()
	if pendingFailures != 1 {
		t.Fatal("hk-enabled pass read hk for a confirmed row without a transfer")
	}
}

func TestQuotaSettlementPoolPassPreservesTransferQueuePosition(t *testing.T) {
	const job = "mwr-9740-transfer-queue-p1"
	var ms atomic.Int64
	ms.Store(quotaSettlementStart.UnixMilli())
	clock := func() time.Time { return time.UnixMilli(ms.Load()) }
	f := newQuotaReplaceFixtureConfigured(t, "reviewer", job, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), clock)
	h := f.hub
	t9656SaveAssignment(t, h, job, "machine-a", 1)
	intent := hubOwnerTransfer{Job: job, From: "machine-a", To: "offline-node", Epoch: 1}
	if err := h.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}
	transfer := saveTestQuotaSettlement(t, h, job, intent.From, intent.Epoch, true)
	f.jobs.mu.Lock()
	f.jobs.records[job]["state"], f.jobs.records[job]["end_reason"] = "lost", transfer.EndReason
	f.jobs.records[job]["owner_node"], f.jobs.records[job]["owner_epoch"] = transfer.Node, transfer.Epoch
	f.jobs.failGets = 1
	f.jobs.mu.Unlock()

	ms.Add(time.Second.Milliseconds())
	const backlog = quotaSettlementLimit + 10
	for i := range backlog {
		pending := fmt.Sprintf("pending-9740-%02d", i)
		saveTestQuotaSettlement(t, h, pending, "machine-a", 1, false)
		f.jobs.mu.Lock()
		f.jobs.records[pending] = map[string]any{"state": "spawned", "pool": "claude"}
		f.jobs.mu.Unlock()
	}

	// The first quota pass sees an hk failure for the oldest row and defers
	// it. It also defers the live records it reaches during that pass.
	ms.Add(time.Second.Milliseconds())
	h.reconcileQuotaReplacements(t.Context())
	deferred, err := h.inbox.store.loadQuotaSettlement(t.Context(), transfer.quotaSettlementKey)
	if err != nil || !deferred.Confirmed || deferred.UpdatedMS != ms.Load() {
		t.Fatalf("after the first quota pass, confirmed row = %+v, err=%v", deferred, err)
	}

	// The local pass has no transfer proof. Repeated local passes must leave
	// the row ahead of the newer live backlog for the next hk-enabled pass.
	for range 3 {
		ms.Add(poolActionInterval.Milliseconds())
		h.reconcilePoolActions(t.Context())
	}
	afterLocal, err := h.inbox.store.loadQuotaSettlement(t.Context(), transfer.quotaSettlementKey)
	if err != nil || afterLocal.UpdatedMS != deferred.UpdatedMS {
		t.Errorf("local pass updated transfer row from %d to %d, err=%v", deferred.UpdatedMS, afterLocal.UpdatedMS, err)
	}

	ms.Add(time.Second.Milliseconds())
	h.reconcileQuotaReplacements(t.Context())
	t9656AssertAssignment(t, h, job, "machine-a", 1, true)
	t9640AssertEnded(t, h, job)
	if found, err := h.hasOwnerTransfer(intent); err != nil || found {
		t.Fatalf("offline destination transfer remains: found=%v err=%v", found, err)
	}
	if rows := quotaSettlementRows(t, h); len(rows) != backlog {
		t.Fatalf("remaining rows = %d, want the %d live records only", len(rows), backlog)
	}
}

// saveQuotaTransferSettlement stores a confirmed row whose assignment has an open
// owner transfer: only a pass with hk can prove it and end it.
func saveQuotaTransferSettlement(t *testing.T, f *quotaReplaceFixture, job string) hubOwnerTransfer {
	t.Helper()
	t9656SaveAssignment(t, f.hub, job, "machine-a", 1)
	intent := hubOwnerTransfer{Job: job, From: "machine-a", To: "offline-node", Epoch: 1}
	if err := f.hub.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}
	row := saveTestQuotaSettlement(t, f.hub, job, intent.From, intent.Epoch, true)
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	f.jobs.records[job] = map[string]any{"state": "lost", "end_reason": row.EndReason, "owner_node": row.Node, "owner_epoch": row.Epoch}
	return intent
}

// The passes without hk must not send a transfer row behind the unconfirmed
// rows, which a pass with hk reaches 50 at a time (hk 9765).
func TestQuotaSettlementTransferRowFinishesAtFirstHKPass(t *testing.T) {
	for _, localPasses := range []int{0, 12} {
		t.Run(fmt.Sprintf("local passes=%d", localPasses), func(t *testing.T) {
			const job = "mwr-9765-transfer-p1"
			f := newQuotaReplaceFixture(t, "reviewer", job)
			h := f.hub
			intent := saveQuotaTransferSettlement(t, f, job)
			for i := range 60 {
				pending := fmt.Sprintf("pending-9765-%02d", i)
				saveTestQuotaSettlement(t, h, pending, "machine-a", 1, false)
				f.jobs.mu.Lock()
				f.jobs.records[pending] = map[string]any{"state": "spawned", "pool": "claude"}
				f.jobs.mu.Unlock()
			}
			for range localPasses {
				h.reconcilePoolActions(t.Context())
			}
			h.reconcileQuotaReplacements(t.Context())
			t9656AssertAssignment(t, h, job, "machine-a", 1, true)
			if found, err := h.hasOwnerTransfer(intent); err != nil || found {
				t.Fatalf("transfer remains after the first hk pass: found=%v err=%v", found, err)
			}
			if rows := quotaSettlementRows(t, h); len(rows) != 60 {
				t.Fatalf("remaining rows = %d, want the 60 unconfirmed ones", len(rows))
			}
		})
	}
}

// With hk down, rows that cannot finish must not hide one behind them that needs
// no hk, and the pass without hk moves none of them (hk 9765).
func TestQuotaSettlementLocalPassTriesEveryConfirmedRow(t *testing.T) {
	const stuck, local = "m-stuck-9765", "z-local-9765"
	var ms atomic.Int64
	ms.Store(quotaSettlementStart.UnixMilli())
	clock := func() time.Time { return time.UnixMilli(ms.Add(1)) }
	f := newQuotaReplaceFixtureConfigured(t, "reviewer", "mwr-9765-local-p1", nil, slog.New(slog.NewTextHandler(io.Discard, nil)), clock)
	h := f.hub
	for i := range 55 {
		saveQuotaTransferSettlement(t, f, fmt.Sprintf("a-transfer-9765-%02d", i))
	}
	makeQuotaAssignmentEndFail(t, h, stuck, 1)
	saveTestQuotaSettlement(t, h, stuck, "machine-a", 1, true)
	t9656SaveAssignment(t, h, local, "machine-a", 1)
	saveTestQuotaSettlement(t, h, local, "machine-a", 1, true)
	before := quotaSettlementRows(t, h)
	f.jobs.mu.Lock()
	f.jobs.failGets = 1000
	f.jobs.mu.Unlock()
	ms.Add(time.Minute.Milliseconds())

	h.reconcilePoolActions(t.Context())

	t9656AssertAssignment(t, h, local, "machine-a", 1, true)
	want := slices.DeleteFunc(before, func(row quotaSettlement) bool { return row.Job == local })
	if rows := quotaSettlementRows(t, h); !slices.Equal(rows, want) {
		t.Fatalf("after one local pass, rows = %+v, want every other row unmoved: %+v", rows, want)
	}
}

// slowWarnings delays one warning, to stand for an attempt that fails slowly.
type slowWarnings struct {
	slog.Handler
	message string
	delay   time.Duration
}

func (s slowWarnings) Handle(ctx context.Context, record slog.Record) error {
	if record.Message == s.message {
		time.Sleep(s.delay) // Simulated latency of the failed write.
	}
	return s.Handler.Handle(ctx, record)
}

// With hk unavailable, a row that keeps failing and uses up a pass's budget
// must not be the first one tried by every later pass (hk 9765).
func TestQuotaSettlementLocalPassGetsPastRowsThatUseItsBudget(t *testing.T) {
	const stuck, local = "m-stuck-9765", "z-local-9765"
	var ms atomic.Int64
	ms.Store(quotaSettlementStart.UnixMilli())
	clock := func() time.Time { return time.UnixMilli(ms.Add(1)) }
	logger := slog.New(slowWarnings{Handler: slog.NewTextHandler(io.Discard, nil), message: "job assignment end unavailable", delay: 250 * time.Millisecond})
	f := newQuotaReplaceFixtureConfigured(t, "reviewer", "mwr-9765-budget-p1", nil, logger, clock)
	h := f.hub
	makeQuotaAssignmentEndFail(t, h, stuck, 1)
	saveTestQuotaSettlement(t, h, stuck, "machine-a", 1, true)
	t9656SaveAssignment(t, h, local, "machine-a", 1)
	saveTestQuotaSettlement(t, h, local, "machine-a", 1, true)
	h.quotaRetryBudget = 200 * time.Millisecond

	h.reconcilePoolActions(t.Context())
	t9656AssertAssignment(t, h, local, "machine-a", 1, false)
	h.reconcilePoolActions(t.Context())
	t9656AssertAssignment(t, h, local, "machine-a", 1, true)
	if rows := quotaSettlementRows(t, h); len(rows) != 1 || rows[0].Job != stuck {
		t.Fatalf("after two local passes, rows = %+v, want only the stuck one", rows)
	}
}
