package panewire

import (
	"context"
	"encoding/json"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 9016: a quota-stop successor must not replace a job its owner closed or
// revoked. The decision table is in the brief's rows 1-4 (hub_quota_withdraw.go).

// closedPredecessorFixture is a reviewer fixture whose logs the test reads.
func closedPredecessorFixture(t *testing.T, job string) (*quotaReplaceFixture, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	return newQuotaReplaceFixtureLogged(t, "reviewer", job, nil, logs), logs
}

// claimQuotaSuccessor places the successor row the way replaceQuotaStoppedAck
// does (the holder's task role released, then claimSpawnFrom), or as the owner
// would (claimSpawn, no lineage) when byOwner is set. The row stays accepted.
func (f *quotaReplaceFixture) claimQuotaSuccessor(t *testing.T, byOwner bool) hubSpawnTask {
	t.Helper()
	next, _, ok := quotaReplacementJob(f.job)
	if !ok {
		t.Fatal("no successor name")
	}
	request, err := quotaReplacementRequest(f.holder.Request, f.job, next, "claude", "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	prior, err := fleet.ValidateSubmission(f.holder.Request)
	if err != nil {
		t.Fatal(err)
	}
	store := f.hub.inbox.store
	if err := store.releaseCompletedSpawnRole(t.Context(), f.holder.Request.RequestID, prior.RoleKey()); err != nil {
		t.Fatal(err)
	}
	var task hubSpawnTask
	if byOwner {
		task, _, err = store.claimSpawn(t.Context(), request, next, "parent", time.Now())
	} else {
		task, _, err = store.claimSpawnFrom(t.Context(), request, next, "parent", time.Now(), f.job)
	}
	if err != nil {
		t.Fatal(err)
	}
	return task
}

// land marks the successor placed on machine-a with its hk record live.
func (f *quotaReplaceFixture) landQuotaSuccessor(t *testing.T, task hubSpawnTask) {
	t.Helper()
	outcome := hubSpawnOutcome{RC: 0, Stage: "done", Host: "machine-a", Pane: roleHeldPane}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, outcome, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.jobs.mu.Lock()
	f.jobs.records[task.Job] = map[string]any{"state": "spawned", "pool": "claude"}
	f.jobs.mu.Unlock()
}

// registerPredecessor records the predecessor in the hub's job table, current on
// machine-a at epoch 1, as a heartbeat does: the record a revocation is fenced by.
func (f *quotaReplaceFixture) registerPredecessor(t *testing.T) {
	t.Helper()
	f.hub.mu.Lock()
	f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, AgentLabel: f.job, Epoch: 1, OwnerLane: "parent"}, Node: "machine-a", FencedNodes: map[string]uint64{}}
	f.hub.mu.Unlock()
}

// revoke sends the node's relayed job.revoked of the predecessor: what
// `panewire job close` produces once the owning node wrote its record.
func (f *quotaReplaceFixture) revoke(t *testing.T) { f.revokeEpoch(t, 1) }

func (f *quotaReplaceFixture) revokeEpoch(t *testing.T, epoch int) {
	t.Helper()
	raw := []byte(`{"job_id":"` + f.job + `","epoch":` + strconv.Itoa(epoch) + `,"owner_lane":"parent","reason":"reviewer-replaced-close"}`)
	if err := wsjson.Write(t.Context(), f.node, hubClientWireEvent(hubClientEvent{Kind: "job.revoked", Payload: raw})); err != nil {
		t.Fatal(err)
	}
}

// Row 1: a predecessor whose hk record is already closed is skipped at the first
// read, as before.
func TestQuotaStopClosedPredecessorRow1RecordClosedAtFirstReadIsSkipped(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-91-p1")
	f.jobs.records[f.job]["state"] = "lost"
	if got, ok := f.hub.replaceQuotaStopped(t.Context(), "machine-a", quotaStopEvent(f.job, "claude")); ok || got != "" {
		t.Fatalf("replaced a closed job: %q %v", got, ok)
	}
	if lines := logs.lines("quota-stop replacement skipped"); len(lines) != 1 || !strings.Contains(lines[0], "reason=job_record") || !strings.Contains(lines[0], "state=lost") {
		t.Fatalf("skip lines %q", lines)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), "mwr-91-p1-q1"); err == nil {
		t.Fatal("a successor was claimed")
	}
}

// Row 2: the owner closes the job after the first read, while the held pane is
// probed and closed. The re-read before the claim sees it: no successor, no
// pointer.
func TestQuotaStopClosedPredecessorRow2ClosedBeforeTheClaimGetsNoSuccessor(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-92-p1")
	reads := 0
	f.jobs.afterGet = func(id string) {
		// Under f.jobs.mu, after the first read copied the live record.
		if reads++; reads == 1 {
			f.jobs.records[id]["state"] = "lost"
		}
	}
	done := make(chan quotaReplaceResult, 1)
	go func() {
		job, ok := f.hub.replaceQuotaStopped(t.Context(), "machine-a", quotaStopEvent(f.job, "claude"))
		done <- quotaReplaceResult{job, ok}
	}()
	commands := f.serveCommands(t, 3) // probe, capture, close
	select {
	case result := <-done:
		if result.ok {
			t.Fatalf("replaced a job closed before the claim: %+v", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("the replacement did not finish")
	}
	if len(commands) != 3 {
		t.Fatalf("commands %d", len(commands))
	}
	if lines := logs.lines("reason=predecessor_closed"); len(lines) != 1 || !strings.Contains(lines[0], "quota-stop replacement skipped") || !strings.Contains(lines[0], "state=lost") {
		t.Fatalf("skip lines %q", lines)
	}
	t.Log(logs.lines("reason=predecessor_closed")[0])
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), "mwr-92-p1-q1"); err == nil {
		t.Fatal("a successor was claimed for a closed job")
	}
	// No pointer: the old record was not written (no job.mark_lost was sent).
	if f.jobs.records[f.job]["state"] != "lost" || f.jobs.records[f.job]["end_reason"] != nil {
		t.Fatalf("old record %v", f.jobs.records[f.job])
	}
}

// Row 3, successor not yet bound: the owner's job.revoked cancels the queued
// request.
func TestQuotaStopClosedPredecessorRow3RevokedWhileSuccessorUnboundIsCancelled(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-93-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.revoke(t)
	eventually(t, 3*time.Second, "the unbound successor to be cancelled", func() bool {
		got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
		return err == nil && got.Status == "cancelled"
	})
	eventually(t, 3*time.Second, "the withdrawal to be logged", func() bool { return len(logs.lines("quota-stop successor withdrawn")) == 1 })
	line := logs.lines("quota-stop successor withdrawn")[0]
	t.Log(line)
	for _, want := range []string{"job=mwr-93-p1", "successor=mwr-93-p1-q1", "reason=predecessor_revoked"} {
		if !strings.Contains(line, want) {
			t.Fatalf("%q lacks %q", line, want)
		}
	}
	// A reconcile pass must not point the old job at the withdrawn successor.
	if written := f.hub.reconcileQuotaReplacements(t.Context()); written != 0 {
		t.Fatalf("reconcile wrote %d pointers", written)
	}
}

// serveWithdrawal answers the node commands of a landed successor's withdrawal
// until want ops were seen, rejecting any command the real node would refuse to
// decode (decodeNodeCommandArgs is the node's own validation).
func (f *quotaReplaceFixture) serveWithdrawal(t *testing.T, task hubSpawnTask, paneStatus string, want int, closeResult hubJobCloseResult) []string {
	t.Helper()
	var ops []string
	for range want {
		command := nodeCommandRead(t, f.node)
		op := strings.Trim(string(command["op"]), `"`)
		ops = append(ops, op)
		if _, ok := decodeNodeCommandArgs(op, command["args"]); !ok {
			t.Fatalf("the node would refuse %s: %s", op, command["args"])
		}
		switch op {
		case "agents.list":
			roleReplyPanes(t, f.node, command, []nodeAgentRow{{PaneID: roleHeldPane, Name: hubSpawnArg(task.Request.Args, "-l"), AgentStatus: paneStatus, Cwd: "/work/project.checkout"}}, true)
		case "pane.capture":
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodeCaptureScreen, "saved": "/jobs/x/pane-screen.txt"}})
		case "pane.close":
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodePaneClosed}})
		case "job.reap":
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodeJobReapClosed, "pane": roleHeldPane}})
		case "job.mark_lost":
			if reason := endReasonOf(t, command); reason != "predecessor_revoked" {
				t.Fatalf("end_reason=%q", reason)
			}
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
			// The node writes the record; the fake hk stands in for that write.
			f.jobs.mu.Lock()
			f.jobs.records[task.Job] = map[string]any{"state": "lost", "pool": "claude", "end_reason": quotaPredecessorRevoked}
			f.jobs.mu.Unlock()
		case "job.close":
			var req hubJobCloseRequest
			if err := json.Unmarshal(command["args"], &req); err != nil || req.Job != task.Job || req.Lane != "parent" || req.Outcome != "superseded" || req.Reason != quotaPredecessorRevoked {
				t.Fatalf("job.close %+v err=%v", req, err)
			}
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": closeResult})
		default:
			t.Fatalf("unexpected node command %s", op)
		}
	}
	return ops
}

func closeReceipt(job string) hubJobCloseResult {
	return hubJobCloseResult{Name: "00009-job.revoked.json", Record: jobCloseRecord{Kind: jobCloseKind, JobID: job}}
}

func requireWithdrawnLine(t *testing.T, logs *syncBuffer, job, successor string) string {
	t.Helper()
	eventually(t, 3*time.Second, "the withdrawal to be logged", func() bool { return len(logs.lines("quota-stop successor withdrawn")) == 1 })
	line := logs.lines("quota-stop successor withdrawn")[0]
	t.Log(line)
	for _, want := range []string{"job=" + job, "successor=" + successor, "reason=predecessor_revoked"} {
		if !strings.Contains(line, want) {
			t.Fatalf("%q lacks %q", line, want)
		}
	}
	return line
}

// Row 3, successor landed and stopped: its pane is closed through the held-pane
// close and its record ends lost with predecessor_revoked; reconcile does not
// point at it.
func TestQuotaStopClosedPredecessorRow3RevokedAfterLandingClosesTheSuccessor(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-94-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.landQuotaSuccessor(t, task)
	f.revoke(t)
	if ops := strings.Join(f.serveWithdrawal(t, task, "idle", 4, hubJobCloseResult{}), ","); ops != "agents.list,pane.capture,pane.close,job.mark_lost" {
		t.Fatalf("node commands %v", ops)
	}
	requireWithdrawnLine(t, logs, "mwr-94-p1", "mwr-94-p1-q1")
	// The ledger no longer counts the withdrawn successor as pending, and a
	// reconcile pass never probes the old pane to point at it: the served node
	// would answer an agents.list, so any command here is the pass trying.
	app, err := f.hub.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	landed, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if state, _, _, _ := f.hub.quotaSuccessorPending(t.Context(), app, landed); state != quotaSuccessorImpossibleState {
		t.Fatalf("withdrawn successor still pending: %v", state)
	}
	written := make(chan int, 1)
	go func() { written <- f.hub.reconcileQuotaReplacements(t.Context()) }()
	// The window proves nothing more is sent.
	readCtx, cancel := context.WithTimeout(t.Context(), 700*time.Millisecond)
	defer cancel()
	for {
		_, payload, err := f.node.Read(readCtx)
		if err != nil {
			break
		}
		if strings.Contains(string(payload), `"agents.list"`) {
			t.Fatalf("reconcile probed the old pane to point at a withdrawn successor: %s", payload)
		}
	}
	if n := <-written; n != 0 {
		t.Fatalf("reconcile pointed the old job at a withdrawn successor: %d", n)
	}
}

// Row 3, successor landed and working (the incident's q1): pane.close refuses a
// working pane on the real node, so the successor is ended through the owner's
// job close, a forced job.reap (hk 9785) and its record, and the node's own
// validation accepts every command sent.
func TestQuotaStopClosedPredecessorRow3RevokedWhileSuccessorWorkingClosesItsJob(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-97-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.landQuotaSuccessor(t, task)
	f.revoke(t)
	if ops := strings.Join(f.serveWithdrawal(t, task, "working", 4, closeReceipt(task.Job)), ","); ops != "agents.list,job.close,job.reap,job.mark_lost" {
		t.Fatalf("node commands %v", ops)
	}
	if line := requireWithdrawnLine(t, logs, "mwr-97-p1", "mwr-97-p1-q1"); !strings.Contains(line, "via=job_close") {
		t.Fatalf("%q", line)
	}
}

// A revocation the registered record does not fence (a former owner's epoch)
// withdraws nothing.
func TestQuotaStopClosedPredecessorRow3StaleEpochRevocationWithdrawsNothing(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-98-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.revokeEpoch(t, 2)
	// The window proves nothing more happens: the withdrawal would be a cancel.
	time.Sleep(500 * time.Millisecond)
	got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || got.Status != "accepted" {
		t.Fatalf("successor %+v err=%v", got.Status, err)
	}
	if lines := logs.lines("quota-stop successor"); len(lines) != 0 {
		t.Fatalf("log lines %q", lines)
	}
}

// A withdrawal that did not finish is resumed by the reconcile pass from the
// recorded owner revocation, whatever the loss flags say: here the predecessor
// already had its final job.lost (a replaced job gets one) before the owner closed it.
func TestQuotaStopClosedPredecessorRow3ReconcileResumesAWithdrawal(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-99-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Completed, f.hub.jobs[f.job].LostSettled = true, true
	f.hub.mu.Unlock()
	f.hub.recordQuotaOwnerRevocation("machine-a", hubJobEventPayload{JobID: f.job, Epoch: 1})
	f.hub.reconcileQuotaReplacements(t.Context())
	got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || got.Status != "cancelled" {
		t.Fatalf("successor %+v err=%v", got.Status, err)
	}
	requireWithdrawnLine(t, logs, "mwr-99-p1", "mwr-99-p1-q1")
}

// A node that reconnects without the predecessor in its active list sets
// Completed on it; that inference is no owner revocation and withdraws nothing.
func TestQuotaStopClosedPredecessorRow3ReconnectWithoutRevocationWithdrawsNothing(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-101-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Completed = true
	f.hub.mu.Unlock()
	f.hub.reconcileQuotaReplacements(t.Context())
	got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || got.Status != "accepted" {
		t.Fatalf("successor %+v err=%v", got.Status, err)
	}
	if lines := logs.lines("quota-stop successor"); len(lines) != 0 {
		t.Fatalf("log lines %q", lines)
	}
}

// A job.revoked that arrives while a replacement holds the predecessor's job lock
// is recorded without that lock, and the withdrawal runs once the lock frees.
func TestQuotaStopClosedPredecessorRow3RevokedWhileTheJobLockIsHeldIsRecorded(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-102-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	unlock, err := f.hub.poolActionLocks.lock(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	f.revoke(t)
	eventually(t, 3*time.Second, "the revocation to be recorded under a held lock", func() bool { return f.hub.quotaOwnerRevoked(f.job) })
	if ended, _ := f.hub.quotaPredecessorEnded(f.job); !ended {
		t.Fatal("the replacement paths do not see the recorded revocation")
	}
	unlock()
	eventually(t, 3*time.Second, "the withdrawal after the lock freed", func() bool {
		got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
		return err == nil && got.Status == "cancelled"
	})
	requireWithdrawnLine(t, logs, "mwr-102-p1", "mwr-102-p1-q1")
}

// The owner closes the root of a chain old -> old-q1 -> old-q2: q1's record is
// already lost (replaced_by), and the withdrawal goes on to the live q2.
func TestQuotaStopClosedPredecessorRow3FollowsTheReplacementChain(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-103-p1")
	f.registerPredecessor(t)
	q1 := f.claimQuotaSuccessor(t, false)
	f.landQuotaSuccessor(t, q1)
	f.jobs.mu.Lock()
	f.jobs.records[q1.Job] = map[string]any{"state": "lost", "pool": "claude", "end_reason": "quota_stop pool=claude replaced_by=" + q1.Job + "-q1"}
	f.jobs.mu.Unlock()
	q1, err := f.hub.inbox.store.spawnTask(t.Context(), q1.Request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	q2Job, _, _ := quotaReplacementJob(q1.Job)
	request, err := quotaReplacementRequest(q1.Request, q1.Job, q2Job, "claude", "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	prior, err := fleet.ValidateSubmission(q1.Request)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.hub.inbox.store.releaseCompletedSpawnRole(t.Context(), q1.Request.RequestID, prior.RoleKey()); err != nil {
		t.Fatal(err)
	}
	q2, _, err := f.hub.inbox.store.claimSpawnFrom(t.Context(), request, q2Job, "parent", time.Now(), q1.Job)
	if err != nil {
		t.Fatal(err)
	}
	f.revoke(t)
	eventually(t, 3*time.Second, "the live end of the chain to be cancelled", func() bool {
		got, err := f.hub.inbox.store.spawnTask(t.Context(), q2.Request.RequestID)
		return err == nil && got.Status == "cancelled"
	})
	requireWithdrawnLine(t, logs, q1.Job, q2Job)
	// The replacement path sees the root's revocation for a stop of q2.
	if ended, _ := f.hub.quotaPredecessorEnded(q2Job); !ended {
		t.Fatal("a stop of the chain's last link is not fenced by the root's revocation")
	}
}

// A working successor whose node answers job_unknown (no events directory, a
// permission error) is not logged as withdrawn: nothing was recorded there.
func TestQuotaStopClosedPredecessorRow3JobUnknownIsNotAWithdrawal(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-104-p1")
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.landQuotaSuccessor(t, task)
	f.revoke(t)
	f.serveWithdrawal(t, task, "working", 2, hubJobCloseResult{Refusal: "job_unknown"})
	eventually(t, 3*time.Second, "the unconfirmed close to be logged", func() bool { return len(logs.lines("job_close_unconfirmed")) == 1 })
	if lines := logs.lines("quota-stop successor withdrawn"); len(lines) != 0 {
		t.Fatalf("withdrawn without a close receipt: %q", lines)
	}
}

// Row 3 never touches a job the owner spawned under the next name in the chain:
// only the claim's own lineage (quotaLineageHolds) is a quota-stop successor.
func TestQuotaStopClosedPredecessorRow3LeavesAnOwnerSpawnedSuccessorAlone(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-95-p1")
	task := f.claimQuotaSuccessor(t, true)
	f.landQuotaSuccessor(t, task)
	// Synchronous: nothing is sent to the node and nothing is written.
	f.hub.withdrawQuotaSuccessor(t.Context(), f.job, nil, false)
	got, err := f.hub.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || got.Status != "succeeded" {
		t.Fatalf("owner-spawned job %+v err=%v", got.Status, err)
	}
	if state := f.jobs.records[task.Job]["state"]; state != "spawned" {
		t.Fatalf("owner-spawned record %v", state)
	}
	if lines := logs.lines("quota-stop successor"); len(lines) != 0 {
		t.Fatalf("log lines %q", lines)
	}
}

// Row 4: a predecessor that stays claimed/spawned is replaced as before.
func TestQuotaStopClosedPredecessorRow4OpenPredecessorIsReplaced(t *testing.T) {
	f, logs := closedPredecessorFixture(t, "mwr-96-p1")
	placed := hubSpawnOutcome{RC: 0, Stage: "done", Host: quotaPlaced, Pane: "w9:p1", Profile: "sonnet"}
	result, commands := f.run(t, placed, 4)
	if !result.ok || result.job != "mwr-96-p1-q1" || len(commands) != 4 {
		t.Fatalf("replacement=%+v commands=%d", result, len(commands))
	}
	if reason := endReasonOf(t, commands[3]); reason != "quota_stop pool=claude replaced_by=mwr-96-p1-q1" {
		t.Fatalf("end_reason=%q", reason)
	}
	if lines := logs.lines("predecessor_closed"); len(lines) != 0 {
		t.Fatalf("skip lines %q", lines)
	}
}
