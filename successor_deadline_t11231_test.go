package panewire

import (
	"context"
	"encoding/json"
	"io"
	"strconv"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// These tests pin the deadline rule of hk 11231: a hand-over or launch-fault
// successor is followed from its stored row, so it takes the ordinary launch
// deadline (successorDeadlineSeconds), while the reviewer replacement and the
// author escalation keep their 150 s (quotaReplaceDeadline, escalateAuthorWait).
// The operator-facing statement is in docs/quota-stop.md, "Carrying a stop on".

// TestHandoverAndLaunchFaultSuccessorsGetTheLaunchDeadline_t11231 is the table
// for both stored-row successors: a launch-scale deadline is kept, anything
// else (including an inherited 150 s) becomes 600 s.
func TestHandoverAndLaunchFaultSuccessorsGetTheLaunchDeadline_t11231(t *testing.T) {
	cases := []struct{ old, want int }{{0, 600}, {150, 600}, {600, 600}, {1800, 1800}, {3600, 3600}, {7200, 600}}
	for _, tc := range cases {
		t.Run("handover_"+strconv.Itoa(tc.old), func(t *testing.T) {
			old := quotaHolderRequest("implementer", "table-q1")
			old.DeadlineSeconds = tc.old
			next, err := handoverSuccessorRequest(old, "table-q1", "table-q1-q2", "claude", "machine-a", window5h(), nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/table-q1-checkout", Pushed: handoverPushed}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if next.DeadlineSeconds != tc.want {
				t.Fatalf("hand-over successor deadline = %ds, want %ds (stopped request had %ds)", next.DeadlineSeconds, tc.want, tc.old)
			}
		})
		t.Run("launch_fault_"+strconv.Itoa(tc.old), func(t *testing.T) {
			old := quotaHolderRequest("implementer", "table-q1")
			old.DeadlineSeconds = tc.old
			next, _, err := launchFaultSuccessorRequest(hubSpawnTask{Request: old, Job: "table-q1"}, "machine-a")
			if err != nil {
				t.Fatal(err)
			}
			if next.DeadlineSeconds != tc.want {
				t.Fatalf("launch-fault successor deadline = %ds, want %ds (stopped request had %ds)", next.DeadlineSeconds, tc.want, tc.old)
			}
		})
	}
}

// TestReplacementDeadlinesStayAt150_t11231 keeps the two 150 s builders that
// the hub waits on inside a budget: a reviewer replacement and an author
// escalation step, even when the stopped request carried 600 s.
func TestReplacementDeadlinesStayAt150_t11231(t *testing.T) {
	const job = "rev-q1"
	newJob, _, ok := quotaReplacementJob(job)
	if !ok {
		t.Fatalf("%q has no quota replacement name", job)
	}
	old := quotaHolderRequest("reviewer", job)
	old.DeadlineSeconds = 600
	next, err := quotaReplacementRequest(old, job, newJob, "", "reviewer")
	if err != nil {
		t.Fatal(err)
	}
	if next.DeadlineSeconds != 150 {
		t.Fatalf("reviewer replacement deadline = %ds, want 150s", next.DeadlineSeconds)
	}

	f := newEscalateFixture(t, "esc-job")
	holder := escalateHolderRequest(f.job)
	holder.DeadlineSeconds = 600
	escalated, err := escalateAuthorSubmission(holder, f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	if escalated.DeadlineSeconds != 150 {
		t.Fatalf("author escalation deadline = %ds, want 150s", escalated.DeadlineSeconds)
	}
}

// handoverFixtureWithDeadline is handoverFixture with the stopped job's stored
// request carrying deadline seconds: 150 is what a chained successor inherits.
func handoverFixtureWithDeadline(t *testing.T, job string, deadline int) *quotaReplaceFixture {
	t.Helper()
	f := newQuotaReplaceFixtureLogged(t, "implementer", job, func(s *fleet.Submission) { s.DeadlineSeconds = deadline }, io.Discard)
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityCloseOps] = true
	f.hub.nodes["machine-a"].capabilities[hubCapabilityHandoverCheck] = true
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 1}, Node: "machine-a"}
	f.hub.mu.Unlock()
	f.hub.handoverInputs = func(context.Context, string) handoverInputs {
		return handoverInputs{policy: handoverPolicy(), policyOK: true, priority: 1, expected: 0, bound: job}
	}
	acceptSuccessorHost(f)
	return f
}

// TestHandoverSuccessorRowGetsTheLaunchDeadline_t11231 drives a hand-over through
// the fake hub from a holder that carries 150 s and checks the successor's
// spawn row: 600 s from its creation, not 150 s.
func TestHandoverSuccessorRowGetsTheLaunchDeadline_t11231(t *testing.T) {
	const job, next = "dl-job", "dl-job-q1"
	f := handoverFixtureWithDeadline(t, job, 150)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	closeHandover(t, f, readOnlyPoolAction(t, f.hub))
	finishSettled(t, f)
	ids := spawnOperations(t, f.hub, next)
	if len(ids) != 1 {
		t.Fatalf("successor operations=%v, want exactly one", ids)
	}
	task, err := f.hub.inbox.store.spawnTask(t.Context(), ids[0])
	if err != nil {
		t.Fatal(err)
	}
	if task.Request.DeadlineSeconds != 600 {
		t.Fatalf("stored successor deadline = %ds, want 600s", task.Request.DeadlineSeconds)
	}
	if window := task.Deadline.Sub(task.Created); window != 600*time.Second {
		t.Fatalf("successor row window = %v, want 600s from creation", window)
	}
}

// TestHandoverRowSubmitsItsStoredSuccessorAsStored_t11231 stores a successor
// with 150 s on the row, then lets the hand-over finish: the claimed request
// must equal the stored one, with no rebuild from the stopped job.
func TestHandoverRowSubmitsItsStoredSuccessorAsStored_t11231(t *testing.T) {
	const job, next = "stored-job", "stored-job-q1"
	f := handoverFixture(t, job, 1, 0)
	sweepHandover(t, f, window5h(), handoverReadReply(job))
	action := readOnlyPoolAction(t, f.hub)
	action.Data.Handover.Successor.DeadlineSeconds = 150
	if err := f.hub.inbox.store.savePoolAction(t.Context(), action, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	action = readOnlyPoolAction(t, f.hub)
	stored := action.Data.Handover.Successor
	closeHandover(t, f, action)
	finishSettled(t, f)
	ids := spawnOperations(t, f.hub, next)
	if len(ids) != 1 || ids[0] != stored.RequestID {
		t.Fatalf("successor operations=%v, want only the stored request %s", ids, stored.RequestID)
	}
	task, err := f.hub.inbox.store.spawnTask(t.Context(), ids[0])
	if err != nil {
		t.Fatal(err)
	}
	want, _ := json.Marshal(stored)
	got, _ := json.Marshal(task.Request)
	if string(got) != string(want) {
		t.Fatalf("claimed request differs from the stored successor:\n got %s\nwant %s", got, want)
	}
	if task.Request.DeadlineSeconds != 150 {
		t.Fatalf("stored 150s successor was rewritten to %ds", task.Request.DeadlineSeconds)
	}
}

// TestHandoverAndLaunchFaultSuccessorsAreNotInTheQuotaChain_t11231 backs the
// item-4 check of hk 11231. The quota withdrawal chain (withdrawQuotaHop) waits
// for a successor for quotaReplaceWait only when quotaLineageHolds names it. A
// hand-over or launch-fault successor always names its predecessor as
// --parent-job and carries no --task, so the lineage never holds for them. A
// quota replacement (the control) does hold.
func TestHandoverAndLaunchFaultSuccessorsAreNotInTheQuotaChain_t11231(t *testing.T) {
	const job = "lin-q1"
	newJob, _, ok := quotaReplacementJob(job)
	if !ok {
		t.Fatalf("%q has no quota replacement name", job)
	}
	old := quotaHolderRequest("implementer", job)
	predecessor := hubSpawnTask{Request: old, Job: job, Owner: "parent"}
	replacement, err := quotaReplacementRequest(old, job, newJob, "", "implementer")
	if err != nil {
		t.Fatal(err)
	}
	handover, err := handoverSuccessorRequest(old, job, newJob, "claude", "machine-a", window5h(), nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/lin-q1-checkout", Pushed: handoverPushed}, nil)
	if err != nil {
		t.Fatal(err)
	}
	launch, _, err := launchFaultSuccessorRequest(hubSpawnTask{Request: old, Job: job}, "machine-a")
	if err != nil {
		t.Fatal(err)
	}
	successor := func(request fleet.Submission) hubSpawnTask {
		return hubSpawnTask{Request: request, Job: newJob, Owner: "parent", ReplacedFrom: job, ReplacedReason: "claim"}
	}
	if !quotaLineageHolds(successor(replacement), predecessor, job) {
		t.Fatal("control failed: a quota replacement must be in the quota chain")
	}
	if quotaLineageHolds(successor(handover), predecessor, job) {
		t.Fatal("a hand-over successor is in the quota chain: its 150 s wait would reach it")
	}
	if quotaLineageHolds(successor(launch), predecessor, job) {
		t.Fatal("a launch-fault successor is in the quota chain: its 150 s wait would reach it")
	}
}
