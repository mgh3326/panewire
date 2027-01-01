package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 4633: the hub hands an implementer on a spent pool over itself. The row
// stores the successor before the close; the close writes the old record lost
// with replaced_by; the stored successor is submitted with one request id; the
// owner gets one info line naming the result.

var handoverPushed = strings.Repeat("b", 40)

func handoverPolicy() quotaPolicy {
	return quotaPolicy{Expected: time.Hour, Urgent: map[int]bool{1: true, 2: true}, MaxWaits: 1, ResumeText: "continue"}
}

func handoverFixture(t *testing.T, job string, priority int, expected time.Duration, heldProfile ...string) *quotaReplaceFixture {
	t.Helper()
	f := newQuotaReplaceFixtureLogged(t, "implementer", job, nil, io.Discard, heldProfile...)
	return configureHandoverFixture(f, job, priority, expected)
}

func configureHandoverFixture(f *quotaReplaceFixture, job string, priority int, expected time.Duration) *quotaReplaceFixture {
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityCloseOps] = true
	f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverCheck] = true
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 1}, Node: "machine-a"}
	f.hub.mu.Unlock()
	f.hub.handoverInputs = func(context.Context, string) handoverInputs {
		return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: priority, expected: expected, bound: job}
	}
	acceptSuccessorHost(f)
	return f
}

// acceptSuccessorHost makes machine-b an accepting host: the successor is kept
// off machine-a, so it needs somewhere else to be placed (hk 5311).
func acceptSuccessorHost(f *quotaReplaceFixture) {
	f.hub.mu.Lock()
	record := f.hub.nodes["machine-b"]
	record.accepting = true
	record.state = "connected"
	record.capabilities = map[string]bool{"spawn_v2": true}
	f.hub.mu.Unlock()
}

// window5h is the 5145 case: a 5-hour window whose reset is 1h35m away.
func window5h() poolExhaustion {
	return poolExhaustion{Pool: "claude", Account: "acct", Cause: "window:5h", Reset: time.Now().Add(95 * time.Minute).UTC().Truncate(time.Second)}
}

// handoverReadReply is the node's read before the row: branch and start.
func handoverReadReply(job string) map[string]any {
	return map[string]any{"outcome": handoverCheckOK, "branch": "wk/task", "top": "/work/" + job + "-checkout", "pushed": handoverPushed}
}

func idlePane(job, cwd, status string) poolActionReply {
	return poolActionReply{op: nodeCommandAgentsList, result: map[string]any{"agents": []nodeAgentRow{}, "panes": []nodeAgentRow{{PaneID: roleHeldPane, Name: job, AgentStatus: status, Cwd: cwd}}, "panes_ok": true}}
}

var releasedReply = poolActionReply{op: nodeCommandPaneCloseRelease, result: map[string]any{"state": fleet.CloseOpCancelled, "released": true, "settled": false, "attempt": ""}}

// sweepHandover runs the sweep for f's job, answering the pane and worktree checks.
func sweepHandover(t *testing.T, f *quotaReplaceFixture, exhaustion poolExhaustion, patch map[string]any) poolJobResult {
	t.Helper()
	return sweepHandoverWithResumes(t, f, exhaustion, patch, map[string]any{"found": false, "quota_resumes": 0})
}

// sweepReplay runs a sweep that repeats a stop already waited out. It returns on
// the wait row before any node read, so it sends no job.result.
func sweepReplay(t *testing.T, f *quotaReplaceFixture, exhaustion poolExhaustion) poolJobResult {
	t.Helper()
	return sweepHandoverWithResumes(t, f, exhaustion, nil, nil)
}

// sweepHandoverWithResumes is sweepHandover with the node's answer to the
// sweep's job.result read, which comes before any pane or worktree command.
// resumes is that answer's body: quota_resumes, or an error for an unreadable
// record. A nil resumes means the sweep sends no read at all.
func sweepHandoverWithResumes(t *testing.T, f *quotaReplaceFixture, exhaustion poolExhaustion, patch, resumes map[string]any) poolJobResult {
	t.Helper()
	f.holder.Outcome.AccountKey = exhaustion.Account
	done := make(chan poolJobResult, 1)
	go func() { done <- f.hub.sweepPoolJob(t.Context(), exhaustion, f.holder) }()
	if resumes != nil {
		command := nodeCommandRead(t, f.node)
		if string(command["op"]) != `"job.result"` {
			t.Fatalf("first node command %s, want job.result", command["op"])
		}
		if code, failed := resumes["error"]; failed {
			nodeCommandReplyTo(t, f.node, command, map[string]any{"error": code})
		} else {
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": resumes})
		}
	}
	for patch != nil {
		select {
		case result := <-done:
			return result
		default:
		}
		command := nodeCommandRead(t, f.node)
		switch string(command["op"]) {
		case `"agents.list"`:
			roleReplyPanes(t, f.node, command, []nodeAgentRow{{PaneID: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/project.checkout"}}, true)
		case `"worktree.handover_check"`:
			var args nodeHandoverCheckArgs
			if err := json.Unmarshal(command["args"], &args); err != nil || args.Job != f.job || args.Branch != f.holder.Request.Repository.Checkout.Branch || args.Cwd != "/work/project.checkout" {
				t.Fatalf("patch args=%s", command["args"])
			}
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": patch})
			patch = nil
		default:
			// Nothing may close before the successor is stored.
			t.Fatalf("unexpected node command during the sweep: %s", command["op"])
		}
	}
	select {
	case result := <-done:
		return result
	case <-time.After(3 * time.Second):
		t.Fatal("sweep did not finish")
	}
	return poolJobResult{}
}

// closeHandover plays the close-op path to settlement: the idle pane, the
// guarded close and the old record lost with the row's
// end_reason.
func closeHandover(t *testing.T, f *quotaReplaceFixture, action poolAction) poolAction {
	t.Helper()
	return closeHandoverWith(t, f, action)
}

func closeHandoverWith(t *testing.T, f *quotaReplaceFixture, action poolAction) poolAction {
	t.Helper()
	if err := runPoolActionStep(t, f.hub, f.node, action,
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(f.job, "/work/project.checkout", "idle"),
		idlePane(f.job, "/work/project.checkout", "idle"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpClosed, "replayed": false}},
	); err != nil {
		t.Fatal(err)
	}
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["state"] = "lost"
	f.jobs.records[f.job]["end_reason"] = action.Data.EndReason
	f.jobs.mu.Unlock()
	action = readOnlyPoolAction(t, f.hub)
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(fleet.CloseOpClosed, false, true)); err != nil {
		t.Fatal(err)
	}
	action = readOnlyPoolAction(t, f.hub)
	if action.Phase != poolActionSettled {
		t.Fatalf("phase=%s, want settled", action.Phase)
	}
	return action
}

func spawnOperations(t *testing.T, h *HubServer, job string) []string {
	t.Helper()
	rows, err := h.inbox.store.db.QueryContext(t.Context(), h.inbox.store.q(`SELECT request_id FROM spawn_operations WHERE job=?`), job)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		ids = append(ids, id)
	}
	return ids
}

func ownerLines(t *testing.T, h *HubServer, prefix string) []string {
	t.Helper()
	items, err := h.inbox.store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, item := range items {
		if strings.HasPrefix(item.Event.EventID, prefix) {
			texts = append(texts, item.Event.Text)
		}
	}
	return texts
}

func placeSuccessor(t *testing.T, f *quotaReplaceFixture, job string) {
	t.Helper()
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 0, Stage: "done", Host: "machine-b", Pane: "w9:p1", Profile: "sonnet"}, time.Now()); err != nil {
		t.Fatal(err)
	}
}

func finishSettled(t *testing.T, f *quotaReplaceFixture) {
	t.Helper()
	if err := f.hub.reconcilePoolAction(t.Context(), readOnlyPoolAction(t, f.hub)); err != nil {
		t.Fatal(err)
	}
}

func assertHandoverSuccessor(t *testing.T, request fleet.Submission, old, next string) {
	t.Helper()
	args := request.Args
	if slices.Contains(args, "-c") || slices.Contains(args, "--task") {
		t.Fatalf("successor must be a spec checkout under --parent-job, not the old worktree: %v", args)
	}
	for flag, want := range map[string]string{"--job": next, "--parent-job": old, "--role": "implementer", "--owner": "parent", "--exclude-pool": "claude"} {
		if got := hubSpawnArg(args, flag); got != want {
			t.Fatalf("%s=%q, want %q (%v)", flag, got, want, args)
		}
	}
	checkout := request.Repository.Checkout
	if checkout == nil || checkout.Mode != fleet.HubCheckoutSuccessor || checkout.Branch != "wk/task" || checkout.Sha != handoverPushed || checkout.Dir != next+"-checkout" || request.Repository.Worktree != checkout.Dir {
		t.Fatalf("checkout=%+v repo=%+v", checkout, request.Repository)
	}
	if !strings.HasPrefix(request.Brief, "Review the change") || !strings.Contains(request.Brief, "Continue branch wk/task from its pushed commit "+handoverPushed) || !strings.Contains(request.Brief, "machine-a:/work/"+old+"-checkout") || !strings.Contains(request.Brief, "abandoned-worktree.patch") {
		t.Fatalf("brief=%q", request.Brief)
	}
	if _, err := fleet.ValidateSubmission(request); err != nil {
		t.Fatalf("stored successor is not a valid submission: %v", err)
	}
}

// The 5145 case end to end.
func TestPoolHandoverUrgentImplementerIsHandedOverByTheHub(t *testing.T) {
	const job, next = "pa-device-stutter-5145", "pa-device-stutter-5145-q1"
	f := handoverFixture(t, job, 1, 3*time.Hour)
	exhaustion := window5h()
	result := sweepHandover(t, f, exhaustion, handoverReadReply(job))
	if result.action != poolJobQueued || result.why != "urgent" {
		t.Fatalf("sweep=%+v", result)
	}
	action := readOnlyPoolAction(t, f.hub)
	handover := action.Data.Handover
	if action.Data.Kind != poolActionKindHandover || handover == nil || handover.Job != next || handover.Successor.RequestID == "" || handover.Submitted {
		t.Fatalf("row=%+v", action)
	}
	if action.Data.EndReason != "quota_stop pool=claude replaced_by="+next {
		t.Fatalf("end_reason=%q", action.Data.EndReason)
	}
	assertHandoverSuccessor(t, handover.Successor, job, next)
	if ids := spawnOperations(t, f.hub, next); len(ids) != 0 {
		t.Fatalf("successor submitted before the close: %v", ids)
	}
	if lines := ownerLines(t, f.hub, ""); len(lines) != 0 {
		t.Fatalf("owner told before the hand-over finished: %v", lines)
	}
	action = closeHandover(t, f, action)
	if args := action.Data.Args; args == nil || args.Handover == nil || args.Handover.Branch != "wk/task" || args.Handover.Commit != handoverPushed || args.Handover.Origin != handover.Successor.Repository.Checkout.Origin {
		t.Fatalf("close did not carry the saved checkout guard: %+v", args)
	}
	finishSettled(t, f)
	if ids := spawnOperations(t, f.hub, next); len(ids) != 1 || ids[0] != handover.Successor.RequestID {
		t.Fatalf("successor operations=%v, want the stored request %s", ids, handover.Successor.RequestID)
	}
	if action = readOnlyPoolAction(t, f.hub); action.Phase != poolActionSettled || !action.Data.Handover.Submitted {
		t.Fatalf("row final before the successor settled: %+v", action)
	}
	placeSuccessor(t, f, next)
	finishSettled(t, f)
	if actions, _ := f.hub.inbox.store.activePoolActions(t.Context()); len(actions) != 0 {
		t.Fatalf("row not final after placement: %+v", actions)
	}
	record, _ := f.jobs.Get(t.Context(), job)
	if record["state"] != "lost" || record["end_reason"] != "quota_stop pool=claude replaced_by="+next {
		t.Fatalf("old record=%v", record)
	}
	lines := ownerLines(t, f.hub, "")
	want := "[panewire] handed " + job + " over to " + next + " on machine-b/sonnet (claude window:5h)"
	if len(lines) != 1 || lines[0] != want {
		t.Fatalf("owner lines=%q, want [%q]", lines, want)
	}
}

func TestPoolHandoverRefusesIneligibleWorktreeBeforeCreatingARow(t *testing.T) {
	for _, reason := range []string{handoverDirty, handoverUnpushed} {
		t.Run(reason, func(t *testing.T) {
			const job = "ineligible-job"
			f := handoverFixture(t, job, 1, 0)
			// The sweep helper expects no more commands after the refusal.
			f.hub.mu.Lock()
			f.hub.nodes[spawnHolderHost(f.holder)].capabilities[hubCapabilityJobNotes] = true
			f.hub.mu.Unlock()
			result := sweepHandover(t, f, window5h(), map[string]any{"outcome": reason})
			if result.action != poolJobNotified || result.why != reason {
				t.Fatalf("sweep=%+v", result)
			}
			if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 0 {
				t.Fatalf("rows=%+v", rows)
			}
			lines := ownerLines(t, f.hub, "pool-exhausted:")
			if len(lines) != 1 || !strings.Contains(lines[0], reason) {
				t.Fatalf("notice=%q", lines)
			}
		})
	}
}

func TestPoolHandoverReportsAWorktreeDirtiedBeforeClose(t *testing.T) {
	const job = "dirtied-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	if err := runPoolActionStep(t, f.hub, f.node, action,
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "idle"),
		idlePane(job, "/work/project.checkout", "idle"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpRefused, "replayed": false, "reason": handoverDirty}},
	); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Outcome != handoverFailed || rows[0].Data.Handover.Reason != handoverDirty {
		t.Fatalf("rows=%+v", rows)
	}
	if ids := spawnOperations(t, f.hub, job+"-q1"); len(ids) != 0 {
		t.Fatalf("successor operations=%v", ids)
	}
	lines := ownerLines(t, f.hub, "pool-handover-failed:")
	if len(lines) != 1 || !strings.Contains(lines[0], handoverDirty) || !strings.Contains(lines[0], "panewire spawn") {
		t.Fatalf("notice=%q", lines)
	}
}

// hk 7362: a refused stop is decided once. Later sweeps of the same quota window
// create no row and send no notice, and the owner's refusal stands. A new window
// is a new stop and is decided afresh (see hub_pool_handover_stop_t7362_test.go).
func TestPoolHandoverRefusedStopIsNotHandedOverAgain_t7362(t *testing.T) {
	const job = "refused-once-job"
	f := handoverFixture(t, job, 1, 0)
	exhaustion := window5h()
	sweepHandover(t, f, exhaustion, handoverReadReply(job))
	if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub),
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "idle"),
		idlePane(job, "/work/project.checkout", "idle"),
		poolActionReply{op: nodeCommandPaneCloseOp, result: map[string]any{"outcome": fleet.CloseOpRefused, "replayed": false, "reason": handoverDirty}},
	); err != nil {
		t.Fatal(err)
	}
	for tick := 0; tick < 3; tick++ {
		if result := sweepHandover(t, f, exhaustion, nil); result.action != poolJobSkipped || result.why != handedOverStopWhy {
			t.Fatalf("sweep %d after the refusal=%+v, want the stop skipped as handed over", tick, result)
		}
	}
	if rows := handoverRowsOf(t, f, job); len(rows) != 1 {
		t.Fatalf("hand-over rows=%d after repeated sweeps, want the one refused row", len(rows))
	}
	if lines := ownerLines(t, f.hub, "pool-handover-failed:"); len(lines) != 1 {
		t.Fatalf("owner notices=%q, want exactly the refusal", lines)
	}
	later := exhaustion
	later.Reset = later.Reset.Add(time.Hour)
	if result := sweepHandover(t, f, later, handoverReadReply(job)); result.action != poolJobQueued {
		t.Fatalf("a new window sweep=%+v, want the new stop decided afresh", result)
	}
	if rows := handoverRowsOf(t, f, job); len(rows) != 2 {
		t.Fatalf("hand-over rows=%d after a new stop, want two", len(rows))
	}
}

func TestPoolHandoverWaitsWhenTheResetIsWithinExpected(t *testing.T) {
	const job = "wait-job"
	f := handoverFixture(t, job, 3, 3*time.Hour)
	exhaustion := window5h()
	result := sweepHandover(t, f, exhaustion, nil)
	if result.action != poolJobNotified || result.why != "reset_within_expected" {
		t.Fatalf("sweep=%+v", result)
	}
	if actions, _ := f.hub.inbox.store.activePoolActions(t.Context()); len(actions) != 0 {
		t.Fatalf("a wait made a handover row: %+v", actions)
	}
	lines := ownerLines(t, f.hub, "pool-wait:")
	if len(lines) != 1 || !strings.Contains(lines[0], exhaustion.Reset.Format(time.RFC3339)) {
		t.Fatalf("owner lines=%q, want one naming the reset", lines)
	}
	// The same stop seen again stays a wait and says nothing more.
	if again := sweepReplay(t, f, exhaustion); again.why != "waiting" {
		t.Fatalf("repeat=%+v", again)
	}
	if lines := ownerLines(t, f.hub, ""); len(lines) != 1 {
		t.Fatalf("owner lines after repeat=%q", lines)
	}
	// A second stop (another reset) hands over.
	second := exhaustion
	second.Reset = second.Reset.Add(10 * time.Minute)
	if result := sweepHandover(t, f, second, handoverReadReply(job)); result.action != poolJobQueued || result.why != "resume_limit" {
		t.Fatalf("second stop=%+v", result)
	}
}

// A hub restart after the stored successor, after the close and after the
// submit places exactly one successor under the stored request id.
func TestPoolHandoverSurvivesHubRestartAtEveryStep(t *testing.T) {
	const job, next = "restart-job", "restart-job-q1"
	f := handoverFixture(t, job, 1, 0)
	if result := sweepHandover(t, f, window5h(), handoverReadReply(job)); result.action != poolJobQueued {
		t.Fatalf("sweep=%+v", result)
	}
	stored := readOnlyPoolAction(t, f.hub).Data.Handover.Successor.RequestID
	restartPoolActionHub(t, f) // after the stored successor
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	restartPoolActionHub(t, f) // after the close
	finishSettled(t, f)
	// A crash after the claim but before Submitted was saved: the replay
	// claims the same request again, which is the same operation.
	action = readOnlyPoolAction(t, f.hub)
	action.Data.Handover.Submitted = false
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	restartPoolActionHub(t, f) // after the submit
	finishSettled(t, f)
	finishSettled(t, f)
	placeSuccessor(t, f, next)
	restartPoolActionHub(t, f)
	f.hub.reconcilePoolActions(t.Context())
	if ids := spawnOperations(t, f.hub, next); len(ids) != 1 || ids[0] != stored {
		t.Fatalf("successor operations=%v, want exactly the stored %s", ids, stored)
	}
	if actions, _ := f.hub.inbox.store.activePoolActions(t.Context()); len(actions) != 0 {
		t.Fatalf("row not final: %+v", actions)
	}
	if lines := ownerLines(t, f.hub, "pool-handover:"); len(lines) != 1 {
		t.Fatalf("owner lines=%q", lines)
	}
}

// A retryable placement result releases the job reservation. If the hub
// crashed after the claim but before saving Submitted, a newly minted id
// could otherwise create a second operation for the same successor.
func TestPoolHandoverReplaysTheRequestAfterRetryablePlacement(t *testing.T) {
	const job, next = "retryable-job", "retryable-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	action := readOnlyPoolAction(t, f.hub)
	requestID := action.Data.Handover.Successor.RequestID
	task, err := f.hub.inbox.store.spawnTask(t.Context(), requestID)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := f.hub.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 81, Stage: "checkout", Reason: "checkout_refused:dirty", Retryable: true}, time.Now()); err != nil || !ok {
		t.Fatalf("complete retryable placement: ok=%v err=%v", ok, err)
	}
	task, err = f.hub.inbox.store.spawnTask(t.Context(), requestID)
	if err != nil || task.Status != "retryable" {
		t.Fatalf("task=%+v err=%v, want retryable", task, err)
	}
	action.Data.Handover.Submitted = false // crash before that flag was saved
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	restartPoolActionHub(t, f)
	finishSettled(t, f)
	if ids := spawnOperations(t, f.hub, next); len(ids) != 1 || ids[0] != requestID {
		t.Fatalf("successor operations=%v, want only stored request %s", ids, requestID)
	}
}

func TestPoolHandoverFailedSuccessorEndsTheRowWithTheFallbackNotice(t *testing.T) {
	const job, next = "fail-job", "fail-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 3, Stage: "placement", Reason: "no_pool"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	finishSettled(t, f)
	items, err := f.hub.inbox.store.list(f.holder.Owner, false)
	if err != nil || len(items) != 1 || items[0].Event.NotifyType != "blocked" {
		t.Fatalf("items=%+v err=%v", items, err)
	}
	lines := ownerLines(t, f.hub, "pool-handover:")
	if len(lines) != 1 || !strings.Contains(lines[0], "hand-over of "+job+" failed") || !strings.Contains(lines[0], "panewire spawn") || !strings.Contains(lines[0], "no_pool") {
		t.Fatalf("owner lines=%q", lines)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || rows[0].Phase != poolActionDone || rows[0].Data.Handover.Outcome != handoverFailed {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
}

// One path per job: a handover row fences the screen-triggered quota-stop
// replacement, and a quota successor fences the hand-over.
func TestPoolHandoverAndQuotaReplacementFenceEachOther(t *testing.T) {
	t.Run("handover first", func(t *testing.T) {
		const job = "fence-job"
		f := handoverFixture(t, job, 1, 0)
		sweepHandover(t, f, window5h(), handoverReadReply(job))
		action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
		// The record is lost now, yet the settled row still owns the job.
		f.jobs.mu.Lock()
		f.jobs.records[job]["state"] = "spawned"
		f.jobs.mu.Unlock()
		if next, ok := f.hub.replaceQuotaStopped(t.Context(), "machine-a", quotaStopEvent(job, "claude")); ok || next != "" {
			t.Fatalf("quota-stop replacement placed %q beside a handover row", next)
		}
		if ids := spawnOperations(t, f.hub, job+"-q1"); len(ids) != 0 {
			t.Fatalf("second successor: %v", ids)
		}
		if f.hub.reconcileQuotaReplacement(t.Context(), nil, hubSpawnTask{Job: job + "-q1"}, job) {
			t.Fatal("quota reconcile acted on a handed-over job")
		}
		_ = action
	})
	t.Run("quota replacement first", func(t *testing.T) {
		const job = "fence-job"
		f := handoverFixture(t, job, 1, 0)
		successor := f.holder.Request
		successor.RequestID = "d676220b-e763-4af1-aefd-0000000000ff"
		successor.Args = slices.Clone(successor.Args)
		successor.Args[slices.Index(successor.Args, "--job")+1] = job + "-q1"
		successor.Args[slices.Index(successor.Args, "-l")+1] = job + "-q1"
		// A successor under --parent-job holds no task role slot.
		i := slices.Index(successor.Args, "--task")
		successor.Args[i], successor.Args[i+1] = "--parent-job", job
		// A quota replacement's claim writes the lineage (replaced_from, reason "claim"),
		// which already_replaced requires (hk 5780).
		if _, _, err := f.hub.inbox.store.claimSpawnFrom(t.Context(), successor, job+"-q1", "parent", time.Now(), job); err != nil {
			t.Fatal(err)
		}
		done := make(chan poolJobResult, 1)
		go func() { done <- f.hub.sweepPoolJob(t.Context(), window5h(), f.holder) }()
		result := <-done
		if result.action != poolJobSkipped || result.why != "already_replaced" {
			t.Fatalf("sweep=%+v", result)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 0 {
			t.Fatalf("handover row beside a quota successor: %+v", rows)
		}
	})
	t.Run("one row per job", func(t *testing.T) {
		const job = "fence-job"
		f := handoverFixture(t, job, 1, 0)
		sweepHandover(t, f, window5h(), handoverReadReply(job))
		closeHandover(t, f, readOnlyPoolAction(t, f.hub))
		f.jobs.mu.Lock()
		f.jobs.records[job]["state"] = "spawned"
		f.jobs.mu.Unlock()
		f.hub.poolSweep.release(job)
		result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder)
		if result.action != poolJobSkipped || result.why != "action_exists" {
			t.Fatalf("the settled row did not own the job: %+v", result)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 1 {
			t.Fatalf("rows=%+v", rows)
		}
	})
}

func TestPoolHandoverStopsAtTheReplacementLimit(t *testing.T) {
	const job = "limit-job-q1-q2"
	f := handoverFixture(t, job, 1, 0)
	result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder)
	if result.action != poolJobNotified || result.why != "replacement_limit" {
		t.Fatalf("sweep=%+v", result)
	}
	if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 0 {
		t.Fatalf("rows=%+v", rows)
	}
	lines := ownerLines(t, f.hub, "pool-exhausted:")
	if len(lines) != 1 || !strings.Contains(lines[0], "panewire spawn") {
		t.Fatalf("owner lines=%q", lines)
	}
}

// Review round 1 (PR #687): what must be refused before anything closes.
func TestPoolHandoverFallsBackBeforeTheClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		job    string
		mutate func(*fleet.Submission)
		patch  bool
		why    string
	}{
		{"pinned host", "host-job", func(s *fleet.Submission) {
			s.Args[slices.Index(s.Args, "--host")+1] = "machine-a"
			s.Args = append(s.Args, "--override-reason", "pinned by the owner", "--containment", "hk:42")
		}, false, "pinned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newQuotaReplaceFixtureWith(t, "implementer", tc.job, tc.mutate)
			f.hub.mu.Lock()
			f.hub.nodes["machine-a"].capabilities[hubCapabilityCloseOps] = true
			f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverCheck] = true
			f.hub.jobs[tc.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: tc.job, Epoch: 1}, Node: "machine-a"}
			f.hub.mu.Unlock()
			f.hub.handoverInputs = func(context.Context, string) handoverInputs {
				return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 1, bound: tc.job}
			}
			var patch map[string]any
			if tc.patch {
				patch = handoverReadReply(tc.job)
			}
			if tc.mutate == nil || !tc.patch {
				// Refused before the probe: no node command at all.
				result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder)
				if result.action != poolJobNotified || result.why != tc.why {
					t.Fatalf("sweep=%+v, want the owner notice for %s", result, tc.why)
				}
			} else if result := sweepHandover(t, f, window5h(), patch); result.action != poolJobNotified || result.why != tc.why {
				t.Fatalf("sweep=%+v, want the owner notice for %s", result, tc.why)
			}
			if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), tc.job); len(rows) != 0 {
				t.Fatalf("rows=%+v", rows)
			}
		})
	}
}

func TestPoolHandoverSuccessorArguments(t *testing.T) {
	old := quotaHolderRequest("implementer", "chain-q1")
	// A first successor handed over again: it already names a parent and
	// carries no report; the original request also had a start condition.
	i := slices.Index(old.Args, "--task")
	old.Args[i], old.Args[i+1] = "--parent-job", "chain"
	j := slices.Index(old.Args, "--report-relative")
	old.Args = slices.Delete(old.Args, j, j+2)
	old.StartConditions = []fleet.StartCondition{{}}
	next, err := handoverSuccessorRequest(old, "chain-q1", "chain-q1-q2", "claude", "machine-a", window5h(), nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/old-checkout", Pushed: handoverPushed}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(strings.Join(next.Args, " "), "--parent-job"); n != 1 || hubSpawnArg(next.Args, "--parent-job") != "chain-q1" {
		t.Fatalf("parent-job must name only the stopped job: %v", next.Args)
	}
	if got := hubSpawnArg(next.Args, "--report-relative"); got != "chain-q1-q2/report.md" {
		t.Fatalf("report=%q", got)
	}
	if next.StartConditions != nil {
		t.Fatalf("start conditions carried: %+v", next.StartConditions)
	}
	if _, err := fleet.ValidateSubmission(next); err != nil {
		t.Fatal(err)
	}
}

func TestPoolHandoverExcludesTheSpentBand(t *testing.T) {
	for _, tc := range []struct {
		exhaustion poolExhaustion
		want       string
	}{
		{poolExhaustion{Pool: "devin", Cause: poolCauseFreeLimit}, fleet.BandKey("devin-free")},
		{poolExhaustion{Pool: "devin", Cause: "window:7d"}, fleet.BandKey("devin")},
		{poolExhaustion{Pool: "claude", Cause: poolCauseRetired}, "claude"},
		{poolExhaustion{Pool: "commandcode", Account: "a", Cause: poolCauseCreditExhausted}, ""},
	} {
		if got := handoverExclude(tc.exhaustion); got != tc.want {
			t.Fatalf("%+v: exclude=%q, want %q", tc.exhaustion, got, tc.want)
		}
	}
	if fleet.BandKey("devin") == "devin" {
		t.Fatal("the paid band must not exclude the whole catalog pool")
	}
}

func TestPoolHandoverReadsTheEffectiveTaskAndStart(t *testing.T) {
	const job = "inherit-job"
	f := handoverFixture(t, job, 3, 2*time.Hour)
	var asked string
	f.hub.handoverInputs = func(_ context.Context, task string) handoverInputs {
		asked = task
		return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 3, expected: 2 * time.Hour, bound: job}
	}
	f.jobs.mu.Lock()
	f.jobs.records[job]["task_id"] = float64(77)
	f.jobs.mu.Unlock()
	// Accepted three hours ago, started just now: the reset is within the
	// expected time from the real start.
	f.holder.Created = time.Now().Add(-3 * time.Hour)
	f.hub.mu.Lock()
	f.hub.jobs[job].StartedAt = time.Now().UTC().Format(time.RFC3339)
	f.hub.mu.Unlock()
	if result := sweepHandover(t, f, window5h(), nil); result.why != poolWaitReason {
		t.Fatalf("sweep=%+v, want a wait from the job's start", result)
	}
	if asked != "77" {
		t.Fatalf("task read=%q, want the record's 77", asked)
	}
}

func TestPoolHandoverSkipsWhatItMustNotTouch(t *testing.T) {
	t.Run("rollback drain", func(t *testing.T) {
		f := handoverFixture(t, "drain-job", 1, 0)
		f.hub.spawnRollbackDrain = true
		if result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder); result.why != "draining" {
			t.Fatalf("sweep=%+v", result)
		}
	})
	t.Run("task bound to another job", func(t *testing.T) {
		f := handoverFixture(t, "rebound-job", 1, 0)
		f.hub.handoverInputs = func(context.Context, string) handoverInputs {
			return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 1, bound: "someone-else"}
		}
		if result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder); result.why != "task_rebound" {
			t.Fatalf("sweep=%+v", result)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), "rebound-job"); len(rows) != 0 {
			t.Fatalf("rows=%+v", rows)
		}
	})
	t.Run("task binding unavailable", func(t *testing.T) {
		f := handoverFixture(t, "unbound-job", 1, 0)
		f.hub.handoverInputs = func(context.Context, string) handoverInputs {
			return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 1}
		}
		if result := f.hub.sweepPoolJob(t.Context(), window5h(), f.holder); result.action != poolJobNotified || result.why != "task_rebound" {
			t.Fatalf("sweep=%+v", result)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), "unbound-job"); len(rows) != 0 {
			t.Fatalf("rows=%+v", rows)
		}
	})
}

// A wait row stored without its notice (a crash between the two) gets the
// notice on the next pass.
func TestPoolHandoverReplaysAMissedWaitNotice(t *testing.T) {
	const job = "wait-replay"
	f := handoverFixture(t, job, 3, 3*time.Hour)
	exhaustion := window5h()
	row := poolAction{ID: "wait-row", Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionDone, Data: poolActionData{Owner: "parent", Kind: poolActionKindWait, Handover: &poolHandover{Pool: "claude", Cause: exhaustion.Cause, Reset: exhaustion.Reset.Unix()}}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	sweepReplay(t, f, exhaustion)
	sweepReplay(t, f, exhaustion)
	if lines := ownerLines(t, f.hub, "pool-wait:"); len(lines) != 1 {
		t.Fatalf("owner lines=%q, want the one missed notice", lines)
	}
}

// A recovered stop withdraws the row before the close.
func TestPoolHandoverWithdrawsBeforeTheClose(t *testing.T) {
	const job = "withdraw-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	action.Data.Handover.Reset = time.Now().Add(-time.Minute).Unix()
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused {
		t.Fatalf("rows=%+v", rows)
	}
}

// A working pane holds the close until it idles.
func TestPoolHandoverClosesOnlyAnIdlePane(t *testing.T) {
	const job = "busy-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub),
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "working"),
	)
	if err == nil || !strings.Contains(err.Error(), "idle") {
		t.Fatalf("err=%v, want the close held until the pane idles", err)
	}
	if action := readOnlyPoolAction(t, f.hub); action.Phase != poolActionPending || action.Data.Args != nil {
		t.Fatalf("row=%+v", action)
	}
}

// A settled hand-over whose old job moved before the submit ends
// handover_failed with the owner's notice; it is not dropped silently.
func TestPoolHandoverSettledRowSurvivesAnOwnershipMove(t *testing.T) {
	const job = "moved-job"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	f.hub.mu.Lock()
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 2}, Node: "machine-b"}
	f.hub.mu.Unlock()
	finishSettled(t, f)
	if ids := spawnOperations(t, f.hub, job+"-q1"); len(ids) != 0 {
		t.Fatalf("successor placed beside the moved job: %v", ids)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionDone || rows[0].Data.Handover.Outcome != handoverFailed {
		t.Fatalf("rows=%+v", rows)
	}
	if lines := ownerLines(t, f.hub, "pool-handover:"); len(lines) != 1 || !strings.Contains(lines[0], "moved") {
		t.Fatalf("owner lines=%q", lines)
	}
}

// Review round 2 (PR #687 head cc0b943).

func TestPoolHandoverSettledRowFencesReassignment(t *testing.T) {
	const job = "fence-settled"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	f.hub.mu.Lock()
	f.hub.jobs[job].Orphaned = true
	f.hub.mu.Unlock()
	if _, err := f.hub.reassignJob(job, "machine-b"); err == nil || !strings.Contains(err.Error(), "hand-over") {
		t.Fatalf("settled hand-over did not fence reassignment: %v (row %s)", err, action.Phase)
	}
}

func TestPoolHandoverMovedJobKeepsAClaimedSuccessor(t *testing.T) {
	const job, next = "moved-claimed", "moved-claimed-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	// The claim committed; a crash lost the Submitted flag; then the job moved.
	action := readOnlyPoolAction(t, f.hub)
	action.Data.Handover.Submitted = false
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	f.hub.mu.Lock()
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 2}, Node: "machine-b"}
	f.hub.mu.Unlock()
	finishSettled(t, f)
	if action = readOnlyPoolAction(t, f.hub); action.Data.Handover.Outcome != "" || !action.Data.Handover.Submitted {
		t.Fatalf("a claimed successor was abandoned: %+v", action.Data.Handover)
	}
	placeSuccessor(t, f, next)
	finishSettled(t, f)
	if lines := ownerLines(t, f.hub, "pool-handover:"); len(lines) != 1 || !strings.Contains(lines[0], "handed "+job+" over to "+next) {
		t.Fatalf("owner lines=%q", lines)
	}
}

func TestPoolHandoverRewritesAnInheritedReport(t *testing.T) {
	old := quotaHolderRequest("implementer", "b-job")
	i := slices.Index(old.Args, "--task")
	old.Args[i], old.Args[i+1] = "--parent-job", "a-job"
	old.Args[slices.Index(old.Args, "--report-relative")+1] = "a-job/report.md"
	next, err := handoverSuccessorRequest(old, "b-job", "b-job-q1", "claude", "machine-a", window5h(), nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/old-checkout", Pushed: handoverPushed}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := hubSpawnArg(next.Args, "--report-relative"); got != "b-job-q1/report.md" || strings.Count(strings.Join(next.Args, " "), "--report-relative") != 1 {
		t.Fatalf("report=%q args=%v", got, next.Args)
	}
	if !strings.Contains(next.Brief, "b-job-q1/report.md") {
		t.Fatalf("brief does not name the rewritten report: %q", next.Brief)
	}
	old.Args[slices.Index(old.Args, "--report-relative")+1] = "b-job/custom.md"
	next, err = handoverSuccessorRequest(old, "b-job", "b-job-q1", "claude", "machine-a", window5h(), nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/old-checkout", Pushed: handoverPushed}, nil)
	if err != nil || hubSpawnArg(next.Args, "--report-relative") != "b-job-q1/custom.md" || !strings.Contains(next.Brief, "b-job-q1/custom.md") {
		t.Fatalf("custom report: args=%v brief=%q err=%v", next.Args, next.Brief, err)
	}
}

func TestPoolHandoverRechecksBeforeAnyCloseIsRegistered(t *testing.T) {
	const job = "args-saved"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	checkout := action.Data.Handover.Successor.Repository.Checkout
	action.Data.Args = &nodePaneCloseOpArgs{RequestID: action.ID, Job: job, Epoch: 1, Attempt: "00002-job.spawned.json", PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout", EndReason: action.Data.EndReason, Handover: &nodeHandoverCloseGuard{Origin: checkout.Origin, Branch: checkout.Branch, Commit: checkout.Sha}}
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	f.hub.handoverInputs = func(context.Context, string) handoverInputs { return handoverInputs{bound: "someone-else"} }
	if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused {
		t.Fatalf("rows=%+v", rows)
	}
}

func TestPoolHandoverHoldsSavedCloseWhenAttemptIsUnreadable(t *testing.T) {
	const job = "attempt-unreadable"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	checkout := action.Data.Handover.Successor.Repository.Checkout
	action.Data.Args = &nodePaneCloseOpArgs{RequestID: action.ID, Job: job, Epoch: 1, Attempt: "00002-job.spawned.json", PaneID: roleHeldPane, Name: job, AgentStatus: "idle", Cwd: "/work/project.checkout", EndReason: action.Data.EndReason, Handover: &nodeHandoverCloseGuard{Origin: checkout.Origin, Branch: checkout.Branch, Commit: checkout.Sha}}
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	status := poolStatus(nodeCloseOpNone, false, false)
	status.result = map[string]any{"state": nodeCloseOpNone, "released": false, "settled": false, "attempt": ""}
	if err := runPoolActionStep(t, f.hub, f.node, action, status); err == nil || !strings.Contains(err.Error(), "attempt unavailable") {
		t.Fatalf("error=%v", err)
	}
	if row := readOnlyPoolAction(t, f.hub); row.Phase != poolActionPending {
		t.Fatalf("row=%+v", row)
	}
}

func TestPoolHandoverAppliesMaxWaitToAFreeLimit(t *testing.T) {
	const job = "free-job"
	f := handoverFixture(t, job, 3, 3*time.Hour)
	f.hub.handoverInputs = func(context.Context, string) handoverInputs {
		p := handoverPolicy()
		p.MaxWait = 15 * time.Minute
		return handoverInputs{policy: p, policyOK: true, priority: 3, expected: 3 * time.Hour, bound: job}
	}
	free := poolExhaustion{Pool: "claude", Account: "acct", Cause: poolCauseFreeLimit, Reset: time.Now().Add(45 * time.Minute).UTC().Truncate(time.Second)}
	if result := sweepHandover(t, f, free, handoverReadReply(job)); result.action != poolJobQueued || result.why != "reset_beyond_max_wait" {
		t.Fatalf("sweep=%+v, want a hand-over past max_wait", result)
	}
}

func TestPoolHandoverRefusesADetachedSuccessor(t *testing.T) {
	const job = "detached-job-q1"
	f := handoverFixture(t, job, 1, 0)
	f.holder.Request.Repository.Checkout.Mode = "detached"
	f.holder.Request.Repository.Checkout.Branch = ""
	if result := sweepHandover(t, f, window5h(), nil); result.action != poolJobNotified || result.why != "no_branch" {
		t.Fatalf("sweep=%+v", result)
	}
}

func TestPoolHandoverWithdrawsWhenARetiredPoolReturns(t *testing.T) {
	const job = "retired-job"
	f := handoverFixture(t, job, 1, 0)
	retired := poolExhaustion{Pool: "claude", Cause: poolCauseRetired}
	sweepHandover(t, f, retired, handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	f.hub.poolSweep.forget(retired.key()) // the pool came back
	if err := runPoolActionStep(t, f.hub, f.node, action,
		poolStatus(nodeCloseOpNone, false, false),
		poolActionReply{op: nodeCommandPaneCloseRelease, result: map[string]any{"state": fleet.CloseOpCancelled, "released": true, "settled": false, "attempt": ""}},
	); err != nil {
		t.Fatal(err)
	}
	if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 1 || rows[0].Phase != poolActionRefused {
		t.Fatalf("rows=%+v", rows)
	}
}

type unavailableHandoverCatalog struct{ escalateQuota }

func (unavailableHandoverCatalog) Catalog(context.Context) ([]fleet.CatalogRow, error) {
	return nil, errors.New("catalog unavailable")
}

func TestPoolHandoverChecksCurrentCatalogBeforeRetiredClose(t *testing.T) {
	for _, tc := range []struct {
		name      string
		quota     fleet.QuotaGate
		recovered bool
	}{
		{"pool recovered", escalateQuota{rows: []fleet.CatalogRow{{Pool: "claude"}}}, true},
		{"catalog unavailable", unavailableHandoverCatalog{}, false},
		{"pool absent", escalateQuota{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const job = "catalog-job"
			f := handoverFixture(t, job, 1, 0)
			f.hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
				return &fleet.App{JobStore: f.jobs, BenchCatalog: tc.quota.Catalog, Out: out, Err: errout}, nil
			}
			retired := poolExhaustion{Pool: "claude", Cause: poolCauseRetired}
			f.hub.poolSweep.seen(retired.key(), time.Time{}, time.Now())
			sweepHandover(t, f, retired, handoverReadReply(job))
			action := readOnlyPoolAction(t, f.hub)
			if tc.recovered {
				if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
					t.Fatal(err)
				}
				rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
				if len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Reason != "recovered" {
					t.Fatalf("rows=%+v", rows)
				}
			} else {
				if err := runPoolActionStep(t, f.hub, f.node, action, poolStatus(nodeCloseOpNone, false, false)); err == nil {
					t.Fatal("unavailable catalog allowed the close")
				}
				if row := readOnlyPoolAction(t, f.hub); row.Phase != poolActionPending {
					t.Fatalf("row=%+v", row)
				}
			}
		})
	}
}

func TestPoolHandoverBindsTheCloseToTheCapturedWorktree(t *testing.T) {
	t.Run("pane moved to another directory", func(t *testing.T) {
		const job = "cwd-job"
		f := handoverFixture(t, job, 1, 0)
		sweepHandover(t, f, window5h(), handoverReadReply(job))
		if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub),
			poolStatus(nodeCloseOpNone, false, false),
			idlePane(job, "/work/other", "idle"),
			releasedReply,
		); err != nil {
			t.Fatal(err)
		}
		if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 1 || rows[0].Phase != poolActionRefused {
			t.Fatalf("rows=%+v", rows)
		}
	})
	t.Run("pane in another checkout", func(t *testing.T) {
		const job = "top-job"
		f := handoverFixture(t, job, 1, 0)
		patch := handoverReadReply(job)
		patch["top"] = "/work/someone-elses-clone"
		if result := sweepHandover(t, f, window5h(), patch); result.action != poolJobNotified || result.why != "worktree_mismatch" {
			t.Fatalf("sweep=%+v", result)
		}
	})

}

func TestPoolHandoverWaitReplayReleasesTheSweepClaim(t *testing.T) {
	const job = "wait-release"
	f := handoverFixture(t, job, 3, 3*time.Hour)
	exhaustion := window5h()
	row := poolAction{ID: "wait-row", Job: job, Node: "machine-a", Epoch: 1, Phase: poolActionDone, Data: poolActionData{Owner: "parent", Kind: poolActionKindWait, Handover: &poolHandover{Pool: "claude", Cause: exhaustion.Cause, Reset: exhaustion.Reset.Unix()}}}
	if err := f.hub.inbox.store.insertPoolAction(t.Context(), row, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	// sweepExhaustedPool releases a notified implementer only for this reason.
	if result := sweepReplay(t, f, exhaustion); result.action != poolJobNotified || result.why != poolWaitReason {
		t.Fatalf("replay=%+v, want the wait reason so the claim is released", result)
	}
}

// Decision for PR #687 (evidence/2026-11-18/pw-handover-4633/decision-root-causes.md).

func taskRoleOf(t *testing.T, h *HubServer, request string) string {
	t.Helper()
	var role sql.NullString
	if err := h.inbox.store.db.QueryRowContext(t.Context(), h.inbox.store.q(`SELECT task_role FROM spawn_reservations WHERE request_id=?`), request).Scan(&role); err != nil {
		t.Fatal(err)
	}
	return role.String
}

// A: a non-final handover row owns the job. Reassignment, role release and
// a rival spawn for the task are refused while it is settled and owes its
// successor, and admitted once the row is final.
func TestPoolHandoverRowOwnsTheJobUntilFinal(t *testing.T) {
	const job, next = "own-job", "own-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	if owner, err := f.hub.inbox.store.poolActionOwns(t.Context(), job); err != nil || owner != action.ID {
		t.Fatalf("owner=%q err=%v, want the settled row", owner, err)
	}
	if role := taskRoleOf(t, f.hub, f.holder.Request.RequestID); role == "" {
		t.Fatal("the settle released the old job's task role before a successor holds it")
	}
	rival := f.holder.Request
	rival.RequestID = "d676220b-e763-4af1-aefd-0000000000aa"
	rival.Args = slices.Clone(rival.Args)
	rival.Args[slices.Index(rival.Args, "--job")+1] = "rival-job"
	rival.Args[slices.Index(rival.Args, "-l")+1] = "rival-job"
	rival.Args[slices.Index(rival.Args, "--report-relative")+1] = "rival-job/report.md"
	if _, _, err := f.hub.inbox.store.claimSpawn(t.Context(), rival, "rival-job", "parent", time.Now()); !errors.Is(err, errSpawnClaimed) {
		t.Fatalf("a rival spawn for the task was admitted while the row owns the job: %v", err)
	}
	if unlock, free := f.hub.lockWithoutPoolAction(t.Context(), job); free {
		unlock()
		t.Fatal("role release ran while the hand-over owns the job")
	}
	// The successor's claim takes the role over in one transaction.
	finishSettled(t, f)
	successor := readOnlyPoolAction(t, f.hub).Data.Handover.Successor.RequestID
	if old, got := taskRoleOf(t, f.hub, f.holder.Request.RequestID), taskRoleOf(t, f.hub, successor); old != "" || got == "" {
		t.Fatalf("task role old=%q successor=%q, want it moved to the successor", old, got)
	}
	// The successor fails for good: the row is final and frees the task.
	task, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 3, Stage: "placement", Reason: "no_pool"}, time.Now()); err != nil {
		t.Fatal(err)
	}
	finishSettled(t, f)
	if owner, err := f.hub.inbox.store.poolActionOwns(t.Context(), job); err != nil || owner != "" {
		t.Fatalf("owner=%q err=%v after the row ended", owner, err)
	}
	if _, _, err := f.hub.inbox.store.claimSpawn(t.Context(), rival, "rival-job", "parent", time.Now()); err != nil {
		t.Fatalf("the task stayed fenced after the row ended: %v", err)
	}
}

// A crash after the successor's claim and before Submitted was saved: the
// replay claims the same request again, which answers the same operation.
func TestPoolHandoverClaimReplaysAfterACrash(t *testing.T) {
	const job, next = "crash-job", "crash-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	action := readOnlyPoolAction(t, f.hub)
	action.Data.Handover.Submitted = false
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	finishSettled(t, f)
	if action = readOnlyPoolAction(t, f.hub); !action.Data.Handover.Submitted || action.Data.Handover.Outcome != "" {
		t.Fatalf("handover=%+v, want the replayed claim recorded", action.Data.Handover)
	}
	if ids := spawnOperations(t, f.hub, next); len(ids) != 1 || ids[0] != action.Data.Handover.Successor.RequestID {
		t.Fatalf("operations=%v", ids)
	}
}

// A rollback drain holds the close of a stored hand-over: nothing is
// closed while no successor could be claimed.
func TestPoolHandoverDrainHoldsTheClose(t *testing.T) {
	const job = "drain-close"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	f.hub.inbox.store.spawnFrozen = true
	defer func() { f.hub.inbox.store.spawnFrozen = false }()
	if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub), poolStatus(nodeCloseOpNone, false, false)); err == nil || !strings.Contains(err.Error(), "drain") {
		t.Fatalf("err=%v, want the close held", err)
	}
	if action := readOnlyPoolAction(t, f.hub); action.Phase != poolActionPending {
		t.Fatalf("row=%+v", action)
	}
}

// hk binds the task to another job after the row was stored: the close is
// withdrawn before the close.
func TestPoolHandoverRebindingWithdrawsTheClose(t *testing.T) {
	const job = "rebind-close"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	f.hub.handoverInputs = func(context.Context, string) handoverInputs { return handoverInputs{bound: "someone-else"} }
	if err := runPoolActionStep(t, f.hub, f.node, readOnlyPoolAction(t, f.hub), poolStatus(nodeCloseOpNone, false, false), releasedReply); err != nil {
		t.Fatal(err)
	}
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Reason != "task_rebound" {
		t.Fatalf("rows=%+v", rows)
	}
}

// Smaller items: a pinned profile is dropped, not refused; an inherited label
// is cut to herdr's 32 characters and keeps its -q<n>.
func TestPoolHandoverDropsAPinnedProfileAndBoundsTheLabel(t *testing.T) {
	const job = "pin-job"
	f := newQuotaReplaceFixtureWith(t, "implementer", job, func(s *fleet.Submission) {
		s.Args[slices.Index(s.Args, "-m")+1] = "opus"
		s.Args[slices.Index(s.Args, "-l")+1] = strings.Repeat("l", 31)
		s.Args = append(s.Args, "--override-reason", "pinned by the owner", "--containment", "hk:42")
	})
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityCloseOps] = true
	f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverCheck] = true
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 1}, Node: "machine-a"}
	f.hub.mu.Unlock()
	f.hub.handoverInputs = func(context.Context, string) handoverInputs {
		return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 1, bound: job}
	}
	acceptSuccessorHost(f)
	if result := sweepHandover(t, f, window5h(), handoverReadReply(job)); result.action != poolJobQueued {
		t.Fatalf("sweep=%+v", result)
	}
	args := readOnlyPoolAction(t, f.hub).Data.Handover.Successor.Args
	if slices.Contains(args, "-m") {
		t.Fatalf("pinned profile kept: %v", args)
	}
	if label := hubSpawnArg(args, "-l"); len(label) != 32 || !strings.HasSuffix(label, "-q1") || !fleet.ValidAgentName(label) {
		t.Fatalf("label=%q", label)
	}
}

// Round 4 (PR #687 head 22178c8d).

// A continuation that exceeds the brief cap is refused before a close exists.
func TestPoolHandoverValidatesTheFinalSuccessorBeforeTheClose(t *testing.T) {
	const job = "big-brief"
	f := handoverFixture(t, job, 1, 0)
	// The sweep expects no further command after the checkout check.
	f.hub.mu.Lock()
	f.hub.nodes[spawnHolderHost(f.holder)].capabilities[hubCapabilityJobNotes] = true
	f.hub.mu.Unlock()
	f.holder.Request.Brief = strings.Repeat("x", 64<<10)
	if result := sweepHandover(t, f, window5h(), handoverReadReply(job)); result.action != poolJobNotified || result.why != "invalid_successor" {
		t.Fatalf("sweep=%+v", result)
	}
	if rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job); len(rows) != 0 {
		t.Fatalf("rows=%+v", rows)
	}
}

// A sibling row (a close retry) claimed the same successor request with
// another brief: this row tracks that successor and never frees its role.
func TestPoolHandoverSiblingClaimIsTheSameSuccessor(t *testing.T) {
	const job, next = "sibling-job", "sibling-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	action := readOnlyPoolAction(t, f.hub)
	sibling := action.Data.Handover.Successor
	sibling.Brief += "\nanother note\n"
	if _, _, err := f.hub.inbox.store.claimHandoverSuccessor(t.Context(), sibling, next, action.Data.Owner, action.Data.SpawnRequest, action.Job, time.Now()); err != nil {
		t.Fatal(err)
	}
	placeSuccessor(t, f, next)
	finishSettled(t, f)
	rows, _ := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if len(rows) != 1 || rows[0].Data.Handover.Outcome != handoverPlaced {
		t.Fatalf("rows=%+v, want the sibling's successor tracked as placed", rows)
	}
	if role := taskRoleOf(t, f.hub, sibling.RequestID); role == "" {
		t.Fatal("the live successor's task role was released")
	}
}

// hk 5349: a task that names no expected time waits on the policy default; the
// sweep must release that waited job's claim like any other wait, so a later
// stop with another reset reaches it.
func TestPoolHandoverWaitWithoutExpectedTimeReleasesTheClaim_T5349(t *testing.T) {
	const job = "wait-default"
	f := handoverFixture(t, job, 3, 0)
	exhaustion := window5h()
	exhaustion.Reset = time.Now().Add(30 * time.Minute).UTC().Truncate(time.Second)
	result := sweepHandover(t, f, exhaustion, nil)
	if result.action != poolJobNotified || result.why != "reset_within_default_expected" {
		t.Fatalf("sweep=%+v, want a wait on the policy default", result)
	}
	if !poolClaimReleased(result) {
		t.Fatalf("the sweep would keep the claim of a waited job: %+v", result)
	}
	for _, why := range []string{"reset_within_expected", "reset_passed"} {
		if !poolClaimReleased(poolJobResult{action: poolJobNotified, role: "implementer", why: why}) {
			t.Fatalf("wait reason %q does not release the claim", why)
		}
	}
	for _, why := range []string{"reset_too_late", "resume_limit"} {
		if poolClaimReleased(poolJobResult{action: poolJobNotified, role: "implementer", why: why}) {
			t.Fatalf("%q is not a wait; its claim must stay with the hand-over", why)
		}
	}
}

func TestPoolHandoverDevinFreeLimitBlockedPane(t *testing.T) {
	const job = "devin-free-limit"
	f := handoverFixture(t, job, 1, 3*time.Hour)
	f.jobs.records[job]["pool"] = "devin"
	exhaustion := poolExhaustion{Pool: "devin", Account: sweepDevin, Cause: poolCauseFreeLimit, Reset: beyondWaitableReset()}
	if result := sweepHandover(t, f, exhaustion, handoverReadReply(job)); result.action != poolJobQueued || result.why != "urgent" {
		t.Fatalf("sweep=%+v", result)
	}
	action := readOnlyPoolAction(t, f.hub)
	handover := action.Data.Handover
	if action.Phase != poolActionPending || action.Epoch != 1 || action.Data.Kind != poolActionKindHandover ||
		action.Data.EndReason != "quota_stop pool=devin replaced_by="+job+"-q1" ||
		handover == nil || handover.Pool != "devin" || handover.Cause != poolCauseFreeLimit ||
		handover.StopSeq != nil || handover.Successor.RequestID == "" || handover.Submitted ||
		hubSpawnArg(handover.Successor.Args, "--exclude-pool") != "devin-free" {
		t.Fatalf("unexpected queued action: %+v", action)
	}
	// The fixed hub requests a release. The old hub returns an error before
	// issuing that command, so cancel the read when reconciliation returns.
	readCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- f.hub.reconcilePoolAction(t.Context(), action)
		cancel()
	}()
	for _, reply := range []poolActionReply{
		poolStatus(nodeCloseOpNone, false, false),
		idlePane(job, "/work/project.checkout", "blocked"),
	} {
		command := nodeCommandRead(t, f.node)
		if string(command["op"]) != strconv.Quote(reply.op) {
			t.Fatalf("command = %s, want %s", command["op"], reply.op)
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"result": reply.result})
	}
	for {
		var command map[string]json.RawMessage
		if err := wsjson.Read(readCtx, f.node, &command); err != nil {
			if reconcileErr := <-done; reconcileErr != nil {
				t.Fatal(reconcileErr)
			}
			t.Fatalf("release command unavailable: %v", err)
		}
		if string(command["type"]) != `"node.command"` {
			continue
		}
		if string(command["op"]) != strconv.Quote(releasedReply.op) {
			t.Fatalf("command = %s, want %s", command["op"], releasedReply.op)
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"result": releasedReply.result})
		break
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || len(rows) != 1 || rows[0].Phase != poolActionRefused || rows[0].Data.Handover.Reason != "pane_blocked" {
		t.Fatalf("rows=%+v err=%v, want one action refused because the pane was blocked", rows, err)
	}
	if ids := spawnOperations(t, f.hub, handover.Job); len(ids) != 0 {
		t.Fatalf("successor submitted after refusal: %v", ids)
	}
	noticeID := fmt.Sprintf("pool-handover-failed:%s:%d", job, action.Epoch)
	if lines := ownerLines(t, f.hub, noticeID); len(lines) != 1 || !strings.Contains(lines[0], "pane_blocked") {
		t.Fatalf("owner notices = %q, want one notice naming pane_blocked", lines)
	}
	// Run the normal next pass. The settled row is outside the active snapshot.
	f.hub.reconcilePoolActions(t.Context())
	after, err := f.hub.inbox.store.poolActionsOf(t.Context(), job)
	if err != nil || !reflect.DeepEqual(after, rows) {
		t.Fatalf("second pass changed the row: before=%+v after=%+v err=%v", rows, after, err)
	}
	if lines := ownerLines(t, f.hub, noticeID); len(lines) != 1 {
		t.Fatalf("owner notices after second pass = %q, want one", lines)
	}
}
