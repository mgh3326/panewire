package panewire

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Close authority and bound recovery (hk 7934). One first-acting path: the
// durable HK owner proves the epoch, the staged binding is the transfer
// interlock, an owed first dispatch carries its original cutoff and negotiated
// fence mode, and a committed binding is recovered through its own nonacting
// fence. docs/escalate-author.md, reports/consult-7762-split.

// ladderActingCloseSent reports whether ops contains a close that can act on
// the pane.
func ladderActingCloseSent(ops []string) bool {
	return slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose)
}

// ladderFenceArgs returns the arguments of the last fence command in commands.
func ladderFenceArgs(t *testing.T, commands []map[string]json.RawMessage) nodeLadderFenceArgs {
	t.Helper()
	for i := len(commands) - 1; i >= 0; i-- {
		if strings.Trim(string(commands[i]["op"]), `"`) != nodeCommandLadderFence {
			continue
		}
		var args nodeLadderFenceArgs
		if err := json.Unmarshal(commands[i]["args"], &args); err != nil {
			t.Fatalf("fence args: %v", err)
		}
		return args
	}
	t.Fatal("no fence command was sent")
	return nodeLadderFenceArgs{}
}

// ladderCloseArgsOf returns the arguments of the last ladder close in commands.
func ladderCloseArgsOf(t *testing.T, commands []map[string]json.RawMessage) nodeLadderCloseArgs {
	t.Helper()
	for i := len(commands) - 1; i >= 0; i-- {
		if strings.Trim(string(commands[i]["op"]), `"`) != nodeCommandLadderClose {
			continue
		}
		var args nodeLadderCloseArgs
		if err := json.Unmarshal(commands[i]["args"], &args); err != nil {
			t.Fatalf("ladder close args: %v", err)
		}
		return args
	}
	t.Fatal("no pane.ladder_close was sent")
	return nodeLadderCloseArgs{}
}

// ownerCase changes the durable owner evidence a ladder close must prove.
type ownerCase struct {
	name   string
	setup  func(t *testing.T, f *ladderCloseFixture)
	bound  bool
	reason string
}

func TestLadderCloseAuthorityUsesOnlyDurableOwnerEvidence(t *testing.T) {
	cases := []ownerCase{
		{
			name: "restart with a matching durable owner",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.hub.mu.Lock()
				delete(f.hub.jobs, f.job)
				f.hub.mu.Unlock()
			},
			bound: true,
		},
		{
			name: "cold hub with a matching live assignment",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.hub.mu.Lock()
				delete(f.hub.jobs, f.job)
				f.hub.mu.Unlock()
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-a", Epoch: 3}, false); err != nil {
					t.Fatal(err)
				}
			},
			bound: true,
		},
		{
			name: "completed author with an agreeing ended assignment",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.completeAuthorRecord(t)
				f.hub.mu.Lock()
				delete(f.hub.jobs, f.job)
				f.hub.mu.Unlock()
				f.jobs.mu.Lock()
				delete(f.jobs.records[f.job], "owner_node")
				delete(f.jobs.records[f.job], "owner_epoch")
				f.jobs.mu.Unlock()
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-a", Epoch: 3, Ended: true}, false); err != nil {
					t.Fatal(err)
				}
			},
			bound: true,
		},
		{
			name: "completed author with no ended assignment",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.completeAuthorRecord(t)
				f.hub.mu.Lock()
				delete(f.hub.jobs, f.job)
				f.hub.mu.Unlock()
				f.jobs.mu.Lock()
				delete(f.jobs.records[f.job], "owner_node")
				delete(f.jobs.records[f.job], "owner_epoch")
				f.jobs.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "cache alone after the durable owner is gone",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.jobs.mu.Lock()
				delete(f.jobs.records[f.job], "owner_node")
				delete(f.jobs.records[f.job], "owner_epoch")
				f.jobs.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "former owner in the cache, no durable owner",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.jobs.mu.Lock()
				delete(f.jobs.records[f.job], "owner_node")
				delete(f.jobs.records[f.job], "owner_epoch")
				f.jobs.mu.Unlock()
				f.hub.mu.Lock()
				f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 3}, Node: "machine-b"}
				f.hub.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "partial durable owner",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.jobs.mu.Lock()
				delete(f.jobs.records[f.job], "owner_epoch")
				f.jobs.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "unreadable durable owner",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.jobs.mu.Lock()
				f.jobs.records[f.job]["owner_epoch"] = "three"
				f.jobs.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "saved assignment names another node",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-b", Epoch: 3}, false); err != nil {
					t.Fatal(err)
				}
			},
			reason: "pending",
		},
		{
			name: "saved assignment ended for a live author",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-a", Epoch: 3, Ended: true}, false); err != nil {
					t.Fatal(err)
				}
			},
			reason: "pending",
		},
		{
			name: "cache disagrees with the durable owner",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.hub.mu.Lock()
				f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 4}, Node: "machine-b"}
				f.hub.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "reassignment in progress",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.hub.mu.Lock()
				f.hub.jobs[f.job].Reassigning = true
				f.hub.mu.Unlock()
			},
			reason: "pending",
		},
		{
			name: "unresolved journalled transfer",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				if err := f.hub.saveOwnerTransfer(hubOwnerTransfer{Job: f.job, From: "machine-a", To: "machine-b", Epoch: 3}); err != nil {
					t.Fatal(err)
				}
			},
			reason: "pending",
		},
		{
			name: "owner read failure",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				gets := 0
				f.jobs.mu.Lock()
				f.jobs.afterGet = func(string) {
					gets++
					if gets == 1 {
						f.jobs.failGets = 1
					}
				}
				f.jobs.mu.Unlock()
			},
			reason: "pending",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-owner", true)
			tc.setup(t, f)
			f.answer = nodeLadderClosed
			result, commands := f.escalate(t, &placedAnywhere)
			ops := commandOps(commands)
			if tc.bound {
				if result.Code != "" || result.Job != f.job+"-l1" || ladderCloseArgsOf(t, commands).Epoch != 3 {
					t.Fatalf("the durable owner must bind epoch 3: result=%+v ops=%v", result, ops)
				}
				return
			}
			if result.Code != tc.reason || ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandLadderFence) {
				t.Fatalf("want %q with no close, got result=%+v ops=%v", tc.reason, result, ops)
			}
		})
	}
}

// An owed first dispatch freezes the original cutoff and the negotiated scoped
// mode on the stage, and sends exactly that cutoff to the node.
func TestLadderOwedBindingFreezesCutoffAndScopedMode(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-cutoff", true)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("the owed step must land: %+v", result)
	}
	bound := f.stageAtSend
	if bound == nil || bound.ActBeforeMS == nil || !bound.RequestOnly {
		t.Fatalf("binding=%+v, want the cutoff and the scoped mode", bound)
	}
	if *bound.ActBeforeMS != deadline.UnixMilli() {
		t.Fatalf("binding cutoff=%d, want the original window end %d", *bound.ActBeforeMS, deadline.UnixMilli())
	}
	args := ladderCloseArgsOf(t, commands)
	if args.ActBeforeMS == nil || *args.ActBeforeMS != deadline.UnixMilli() {
		t.Fatalf("pane.ladder_close cutoff=%v, want %d", args.ActBeforeMS, deadline.UnixMilli())
	}
}

// A non-owed first close keeps the base shape: no cutoff and no scoped mode.
func TestLadderNonOwedBindingKeepsBaseShape(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-base", true)
	f.answer = nodeLadderClosed
	if result, _ := f.escalate(t, &placedAnywhere); result.Code != "" {
		t.Fatalf("result=%+v", result)
	}
	bound := f.stageAtSend
	if bound == nil || bound.ActBeforeMS != nil || bound.RequestOnly {
		t.Fatalf("binding=%+v, want the base shape", bound)
	}
}

// An owed step whose node lacks either extension binds nothing and sends no
// fallback close; it stays pending within the original window.
func TestLadderOwedStepNeedsBothExtensions(t *testing.T) {
	for _, missing := range []string{hubCapabilityLadderDeadline, hubCapabilityLadderRecovery} {
		t.Run(missing, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-ext", true)
			f.update(func() { f.paneStatus = "working" })
			if first := f.call(t, 0); first.Code != deferredCode {
				t.Fatalf("setup: want deferred, got %+v", first)
			}
			f.update(func() { f.paneStatus = "" })
			f.hub.mu.Lock()
			delete(f.hub.nodes["machine-a"].capabilities, missing)
			f.hub.mu.Unlock()
			result, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if result.Code != "pending" || ladderActingCloseSent(ops) {
				t.Fatalf("want pending without a close, got %+v ops=%v", result, ops)
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil || stagedLadderClose(stage) != nil {
				t.Fatalf("stage=%+v err=%v, want an unbound staged row", stage, err)
			}
			if _, found := f.owed(t); !found {
				t.Fatal("the owed row must stay")
			}
		})
	}
}

// A disconnect after the binding without a usable deadline capability sends no
// acting frame at all: the committed binding is recovered through its fence.
func TestLadderOwedDeadlineCapabilityLostAfterBindSendsNoFallback(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-nofallback", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.fenceAnswer = nodeLadderFenced
	f.hub.ladderAfterBind = func() {
		f.hub.mu.Lock()
		delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderDeadline)
		f.hub.mu.Unlock()
	}
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) {
		t.Fatalf("a stripped fallback frame acted: %v", ops)
	}
	if !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("want the bound recovery fence, got %v", ops)
	}
	fence := ladderFenceArgs(t, commands)
	if fence.RequestOnly == nil || !*fence.RequestOnly || fence.Job != f.job {
		t.Fatalf("fence=%+v, want the request-scoped K", fence)
	}
	if result.Code != deferredCode || result.Reason != deferReasonBusy {
		t.Fatalf("the fenced stage must return to owed with its reason, got %+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage remains")
	}
}

// At the owed cutoff the binding commit rolls back: the unbound step ends
// deferred_expired through its one notice row and no close starts.
func TestLadderOwedCutoffAtBindingEndsDeferredExpired(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-eq", true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	clock.Advance(deadline.Sub(clock.Now()) - time.Millisecond)
	f.update(func() { f.paneStatus = "" })
	f.hub.ladderBeforeBind = func() { clock.Advance(time.Millisecond) }
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode {
		t.Fatalf("at equality the unbound step ends deferred_expired, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may start at the cutoff: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the unbound stage remains")
	}
	f.awaitInfo(t, "deferred_expired")
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
		t.Fatalf("row=%+v found=%v, want ended after its notice", row, found)
	}
}

// The cutoff is sampled again after the binding UPDATE: a commit that crosses
// the owed cutoff rolls back, leaving no binding, and the step ends
// deferred_expired.
func TestLadderOwedCutoffCrossingCommitRollsBack(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-commit", true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	armed, calls := false, 0
	f.hub.now = func() time.Time {
		if armed {
			calls++
			if calls >= 2 {
				return deadline
			}
		}
		return clock.Now()
	}
	f.hub.ladderBeforeBind = func() { armed = true }
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode {
		t.Fatalf("a commit crossing the cutoff ends deferred_expired, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may start at the cutoff: %v", ops)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err == nil && stagedLadderClose(stage) != nil {
		t.Fatalf("the crossed commit left a binding: %+v", stagedLadderClose(stage))
	}
}

// stageBoundSuccessor stages the successor of f.job with a frozen close
// binding, for the recovery tests. created is the stage's claim time.
func (f *ladderCloseFixture) stageBoundSuccessor(t *testing.T, created time.Time, binding fleet.LadderCloseBinding) string {
	t.Helper()
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.Repository.Checkout.VerifyReuse = true
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", created, holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), next.RequestID, binding); err != nil {
		t.Fatal(err)
	}
	return next.RequestID
}

// stageCompletedBoundSuccessor stages the successor of a completed author,
// whose role is already free, with a frozen close binding.
func (f *ladderCloseFixture) stageCompletedBoundSuccessor(t *testing.T, binding fleet.LadderCloseBinding) string {
	t.Helper()
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.Repository.Checkout.VerifyReuse = true
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", time.Now().Add(-10*time.Minute), "", "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), next.RequestID, binding); err != nil {
		t.Fatal(err)
	}
	return next.RequestID
}

// stageUnboundSuccessor stages the successor of f.job without a close binding.
func (f *ladderCloseFixture) stageUnboundSuccessor(t *testing.T, created time.Time) string {
	t.Helper()
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.Repository.Checkout.VerifyReuse = true
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", created, holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	return next.RequestID
}

// scopedBinding is the timed, request-scoped binding an owed first dispatch
// freezes.
func (f *ladderCloseFixture) scopedBinding(t *testing.T, cutoff time.Time) fleet.LadderCloseBinding {
	t.Helper()
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	ms := cutoff.UnixMilli()
	return fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: id, Node: "machine-a", Epoch: 3,
		Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout",
		RequestOnly: true, ActBeforeMS: &ms}
}

// An expired scoped binding whose fence proves nothing acted is withdrawn while
// the window is open: the role is restored, the original window and cutoff
// stay, no event is filed, and a clean idle restages the same K.
func TestLadderBoundFencedStageExpiredWithdrawsAndRestages(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-withdraw", true)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	// A stage that expired long ago, with the original window still open.
	oldID := f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, deadline))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != deferredCode || result.Reason != deferReasonStageExpired || result.ExpiresAt != first.ExpiresAt {
		t.Fatalf("want deferred stage_expired with the original window, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("recovery must not act: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage remains")
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
		t.Fatalf("role restored to %q err=%v", job, err)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a withdrawal files no event, got %q", texts)
	}
	// A clean idle restages the same K under a fresh request id and closes once.
	result, commands = f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("the restage must land, got %+v", result)
	}
	restaged := f.stageAtSend
	if restaged == nil || restaged.RequestID == oldID {
		t.Fatalf("restaged binding=%+v, want a fresh request id", restaged)
	}
	if restaged.ActBeforeMS == nil || *restaged.ActBeforeMS != deadline.UnixMilli() {
		t.Fatalf("restaged cutoff=%v, want the original %d", restaged.ActBeforeMS, deadline.UnixMilli())
	}
	if ops := commandOps(commands); !slices.Contains(ops, nodeCommandLadderClose) {
		t.Fatalf("the restage must send its one close: %v", ops)
	}
}

// A scoped binding still inside its stage window withdraws to the existing owed
// reason and the original cutoff, with no event.
func TestLadderBoundFencedStageCurrentWithdrawsToOwedReason(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-current", true)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, deadline))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	result, commands := f.escalate(t, nil)
	if result.Code != deferredCode || result.Reason != deferReasonBusy || result.ExpiresAt != first.ExpiresAt {
		t.Fatalf("want the existing owed reason and window, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("recovery must not act: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage remains")
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a withdrawal files no event, got %q", texts)
	}
}

// At or after the owed window a scoped fence is a final refusal: the stage is
// released and the owed step ends with one event, never deferred_expired.
func TestLadderBoundFencedAfterCutoffEndsAsRefusal(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-after", true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, clock.Now().Add(-10*time.Minute), f.scopedBinding(t, deadline))
	f.take()
	clock.Advance(deadline.Sub(clock.Now()) + time.Second)
	f.fenceAnswer = nodeLadderFenced
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" || result.Code == deferredExpiredCode {
		t.Fatalf("a committed binding ends as a bound refusal, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("recovery must not act: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage remains")
	}
	f.awaitInfo(t, "pane_not_closed")
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
		t.Fatalf("row=%+v found=%v, want ended", row, found)
	}
	// A window that proves nothing more is filed: the refusal notice is one.
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a second final event: %q", texts)
	}
}

// An unresolved scoped recovery keeps the stage and files one decision event,
// and never captures the screen or sends another acting close.
func TestLadderBoundRecoveryUnknownNeverActsOrCaptures(t *testing.T) {
	for _, state := range []string{nodeLadderUnknown, nodeLadderClosing, "none"} {
		t.Run(state, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-unresolved", true)
			f.update(func() { f.paneStatus = "working" })
			first := f.call(t, 0)
			if first.Code != deferredCode {
				t.Fatalf("setup: want deferred, got %+v", first)
			}
			deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			f.update(func() { f.paneStatus = "" })
			stageID := f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, deadline))
			f.take()
			f.fenceAnswer = state
			result, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if result.Code != "pending" {
				t.Fatalf("want pending, got %+v", result)
			}
			if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
				t.Fatalf("recovery captured or acted: %v", ops)
			}
			if !slices.Contains(ops, nodeCommandLadderFence) {
				t.Fatalf("want the fence, got %v", ops)
			}
			if stage, err := f.hub.inbox.store.spawnTask(t.Context(), stageID); err != nil || stage.Status != "staged" {
				t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
			}
			f.awaitInfo(t, "unresolved")
		})
	}
}

// A stored closed verdict preserves the successor for activation; the recovery
// never sends another close or captures the screen, even when a fresh capture
// would fail.
func TestLadderBoundClosedVerdictActivatesWithoutActing(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-closed", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("a closed verdict must activate, got %+v", result)
	}
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
		t.Fatalf("a stored closed verdict must not act or capture: %v", ops)
	}
	// A retry after the successful activation replays the landed step: it
	// answers the successor and sends no second close.
	replay, replayCommands := f.escalate(t, nil)
	if replay.Job != f.job+"-l1" {
		t.Fatalf("the replay must answer the placed successor, got %+v", replay)
	}
	if ops := commandOps(replayCommands); ladderActingCloseSent(ops) {
		t.Fatalf("a landed step replay sent a close: %v", ops)
	}
}

// A transfer that runs once the binding is committed is refused while the
// staged close can still act; the close itself proceeds.
func TestLadderCloseWinsBindingAgainstReassignment(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-close-wins", true)
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Orphaned = true
	f.hub.mu.Unlock()
	var transferErr error
	f.hub.ladderAfterBind = func() {
		_, transferErr = f.hub.reassignJob(f.job, "machine-b")
	}
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if transferErr == nil || !strings.Contains(transferErr.Error(), "bound ladder close") {
		t.Fatalf("want the transfer refused, got %v", transferErr)
	}
	if result.Code != "" || result.Job != f.job+"-l1" || !slices.Contains(commandOps(commands), nodeCommandLadderClose) {
		t.Fatalf("the close must win and land: %+v ops=%v", result, commandOps(commands))
	}
}

// A fenced bound stage whose task moved is superseded: the stage is released
// and the task refusal ends the owed step, not a retry of the old stage.
func TestLadderBoundFencedStageTaskMovedIsSuperseded(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-moved", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.mu.Lock()
	f.taskBound = "another-job"
	f.mu.Unlock()
	result, commands := f.escalate(t, nil)
	if result.Code != "job_mismatch" {
		t.Fatalf("want job_mismatch, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("a superseded stage must not act: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the superseded stage remains")
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
		t.Fatalf("row=%+v found=%v, want ended", row, found)
	}
}

// A closed verdict does not place a successor the task moved past: the task
// check runs before activation and releases the stage.
func TestLadderBoundClosedStageTaskMovedIsNotActivated(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-closed-moved", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.mu.Lock()
	f.taskBound = "another-job"
	f.mu.Unlock()
	result, commands := f.escalate(t, nil)
	if result.Code != "job_mismatch" {
		t.Fatalf("want the task refusal, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("a superseded stage must not act: %v", ops)
	}
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err == nil && successor.Status != "staged" {
		t.Fatalf("the successor was activated: %+v", successor)
	}
}

// A pane probe that flipped to absent while a binding is committed must not
// capture the screen or send an acting close: the successor places through the
// ordinary absent-pane path.
func TestLadderBoundStageWithFlippedProbeNeverCaptures(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-flip", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.update(func() { f.paneAbsent = true })
	f.take()
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("the successor must place, got %+v", result)
	}
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
		t.Fatalf("an absent pane needs no capture and no close: %v", ops)
	}
}

// A committed, fenced stage blocks ownership transfer durably, across a
// restart, and the settled withdrawal unblocks it.
func TestLadderBoundStageBlocksReassignmentUntilWithdrawn(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-interlock", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Orphaned = true
	f.hub.mu.Unlock()
	if _, err := f.hub.reassignJob(f.job, "machine-b"); err == nil || !strings.Contains(err.Error(), "bound ladder close") {
		t.Fatalf("want the ladder interlock, got %v", err)
	}
	// The interlock is the row, not the in-memory job: a restarted hub sees it.
	f.hub.mu.Lock()
	delete(f.hub.jobs, f.job)
	f.hub.mu.Unlock()
	if _, found, err := f.hub.inbox.store.boundLadderStageForParent(t.Context(), f.job); err != nil || !found {
		t.Fatalf("found=%v err=%v, want the durable bound stage", found, err)
	}
	f.fenceAnswer = nodeLadderFenced
	if result, _ := f.escalate(t, nil); result.Code != deferredCode {
		t.Fatalf("the withdrawal must settle, got %+v", result)
	}
	if _, found, err := f.hub.inbox.store.boundLadderStageForParent(t.Context(), f.job); err != nil || found {
		t.Fatalf("found=%v err=%v, want the interlock cleared", found, err)
	}
	f.hub.mu.Lock()
	f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 3}, Node: "machine-a", Orphaned: true}
	f.hub.mu.Unlock()
	if _, err := f.hub.reassignJob(f.job, "machine-b"); err != nil && strings.Contains(err.Error(), "bound ladder close") {
		t.Fatalf("the withdrawal must unblock reassignment, got %v", err)
	}
}

// A transfer that wins during capture is seen by the locked reread: the step
// binds nothing and the former owner receives no acting close.
func TestLadderTransferWinningDuringCaptureVetoesTheBind(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-race", true)
	f.hub.ladderBeforeBind = func() {
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["owner_node"] = "machine-b"
		f.jobs.records[f.job]["owner_epoch"] = float64(4)
		f.jobs.mu.Unlock()
	}
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "pending" {
		t.Fatalf("want pending, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("the former owner acted after the transfer: %v", ops)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stagedLadderClose(stage) != nil {
		t.Fatalf("stage=%+v err=%v, want an unbound stage", stage, err)
	}
}

// The transfer interlock fails closed when the staged row cannot be read.
func TestLadderReassignmentFailsClosedOnUnreadableStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-unreadable", true)
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR}
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", time.Now(), holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.db.Exec(`UPDATE spawn_operations SET payload='not json' WHERE request_id=?`, next.RequestID); err != nil {
		t.Fatal(err)
	}
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Orphaned = true
	f.hub.mu.Unlock()
	if _, err := f.hub.reassignJob(f.job, "machine-b"); err == nil || !strings.Contains(err.Error(), "ladder close store unavailable") {
		t.Fatalf("want a fail-closed interlock, got %v", err)
	}
}

// A committed binding whose reply never arrived is recovered through the fence;
// a crash between the commit and the dispatch behaves the same way.
func TestLadderCrashAfterBindRecoversWithoutCapture(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-crash", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	// Commit the binding directly, as a crash between the commit and dispatch
	// leaves it. No close has been sent.
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	next, err := escalateAuthorSubmission(holder.Request, f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR}
	stage, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", time.Now(), holder.Request.RequestID, "42:implementer", "staged", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), stage.Request.RequestID, f.scopedBinding(t, first.deadline())); err != nil {
		t.Fatal(err)
	}
	f.take()
	f.fenceAnswer = nodeLadderUnknown
	result, commands := f.escalate(t, nil)
	if result.Code != "pending" {
		t.Fatalf("want pending, got %+v", result)
	}
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
		t.Fatalf("bound recovery captured or acted: %v", ops)
	}
	if !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("want the fence, got %v", ops)
	}
	fence := ladderFenceArgs(t, commands)
	if fence.RequestOnly == nil || !*fence.RequestOnly {
		t.Fatalf("fence=%+v, want request_only", fence)
	}
	if stage, err := f.hub.inbox.store.spawnTask(t.Context(), stage.Request.RequestID); err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want kept", stage, err)
	}
}

// A completed author who is gone uses the pane-less checkout route unchanged by
// the owed-close gates: no ladder close is sent and no extension is required.
func TestLadderPaneLessRouteKeepsItsGates(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-7934-paneless")
	f.completeAuthorRecord(t)
	f.pr = "example/project#77"
	f.update(func() { f.paneAbsent, f.explicitRebind = true, true })
	// A node without either ladder extension proposes no close at all.
	f.hub.mu.Lock()
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderDeadline)
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderRecovery)
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderClose)
	f.hub.mu.Unlock()
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("the pane-less route must still place, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("the pane-less route sends no author close and no fence: %v", ops)
	}
}

// Handler and sweep on the same owed row serialize: one successor and at most
// one acting close, however the two interleave.
func TestLadderHandlerAndSweepRaceSettleOneSuccessor(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-race2", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.answer = nodeLadderClosed
	f.take()
	sweepDone := make(chan error, 1)
	go func() {
		sweepDone <- func() error {
			for range 20 {
				f.hub.resumeDeferredLadderSteps(context.Background())
				if _, err := f.hub.inbox.store.latestSpawnForJob(context.Background(), f.job+"-l1"); err == nil {
					return nil
				}
			}
			return nil
		}()
	}()
	// The handler call completes the successor's placement, so neither caller
	// waits on the placement beyond the test.
	result := f.runDeferCall(t, &placedAnywhere, func(ctx context.Context) (hubEscalateAuthorResult, error) {
		return f.hub.escalateAuthor(ctx, f.request())
	})
	select {
	case <-sweepDone:
	case <-time.After(10 * time.Second):
		t.Fatal("the racing sweep did not finish")
	}
	if result.AuthorEnded {
		t.Fatalf("a racing call ended the author: %+v", result)
	}
	ops := commandOps(f.take())
	if closes := countOps(ops, nodeCommandLadderClose); closes > 1 {
		t.Fatalf("%d acting closes for one step: %v", closes, ops)
	}
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || successor.Status == "staged" {
		t.Fatalf("successor=%+v err=%v, want one placed successor", successor, err)
	}
}

// Decision row 1: at or past the owed cutoff with no committed binding, the
// unbound step ends with one deferred_expired notice and no stage.
func TestLadderDecisionAtCutoffNoStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row1", true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
	if err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	clock.Advance(deadline.Sub(clock.Now()))
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode {
		t.Fatalf("want deferred_expired, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may start at the cutoff: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("no stage may exist")
	}
	f.awaitInfo(t, "deferred_expired")
}

// Decision row 2: an unbound stage that expired while the owed window is open
// is withdrawn to owed with the same cutoff and no event.
func TestLadderDecisionStageExpiredUnboundReturnsOwed(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row2", true)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.stageUnboundSuccessor(t, time.Now().Add(-10*time.Minute))
	f.take()
	result, commands := f.escalate(t, nil)
	if result.Code != deferredCode || result.Reason != deferReasonStageExpired || result.ExpiresAt != first.ExpiresAt {
		t.Fatalf("want deferred stage_expired with the same window, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may start: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the expired unbound stage remains")
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("stage expiry files no event, got %q", texts)
	}
}

// Decision row 4: a missing attempt or unreadable status leaves the step
// pending with no close.
func TestLadderDecisionUnreadableStatusStaysPending(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row4", true)
	f.statusFailed = true
	result, commands := f.escalate(t, nil)
	if result.Code != "pending" {
		t.Fatalf("want pending, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close without a usable K: %v", ops)
	}
}

// Decision row 6: a pre-bind guard refusal follows the base behaviour and
// binds nothing.
func TestLadderDecisionPreBindRefusalDefersWithoutBinding(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row6", true)
	f.prepareOutcome = nodeOutcomeDirty
	result, commands := f.escalate(t, nil)
	if result.Code != deferredCode || result.Reason != deferReasonDirty {
		t.Fatalf("want deferred dirty, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("a pre-bind guard binds nothing and acts nothing: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("a pre-bind deferral withdraws the stage")
	}
}

// Decision row 6: a capture that fails before any binding follows the base
// refusal and releases the stage; no close is sent.
func TestLadderDecisionCaptureFailureBindsNothing(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-capture", true)
	f.captureFails = true
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the base refusal, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may follow a failed capture: %v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the stage was released")
	}
}

// Decision row 9: a K-wide tombstone is final and is honoured on the base
// binding; the scoped fence is never used for it.
func TestLadderDecisionKwideTombstoneReleases(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row9", true)
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	stageID := f.stageLiveSuccessorWithClose(t, &fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: id,
		Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle",
		Cwd: "/work/" + f.job + "-checkout"}, true)
	f.take()
	f.fenceAnswer = nodeLadderFenced
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the base refusal, got %+v", result)
	}
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) {
		t.Fatalf("a tombstone must not act: %v", ops)
	}
	if fence := ladderFenceArgs(t, commands); fence.RequestOnly != nil {
		t.Fatalf("a base binding must fence K-wide, got %+v", fence)
	}
	if _, err := f.hub.inbox.store.spawnTask(t.Context(), stageID); err == nil {
		t.Fatal("the fenced stage remains")
	}
}

// Decision row 12: a cutoff refusal answered by the node is a bound refusal:
// the owed step ends with one final notice and no fresh request.
func TestLadderDecisionCutoffRefusalAtNodeEndsOwed(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-row12", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.answer = nodeLadderRefused
	f.closeReason = ladderDeadlinePassed
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the bound refusal, got %+v", result)
	}
	if ops := commandOps(commands); !slices.Contains(ops, nodeCommandLadderClose) {
		t.Fatalf("the one fresh close was sent, got %v", ops)
	}
	f.awaitInfo(t, "pane_not_closed")
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
		t.Fatalf("row=%+v found=%v, want ended", row, found)
	}
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a second final event: %q", texts)
	}
}

// Decision row 16: gone activates a live predecessor and ends a completed one.
func TestLadderDecisionGone(t *testing.T) {
	t.Run("live predecessor activates", func(t *testing.T) {
		f := newLadderCloseFixture(t, "pw-task-7934-row16-live", true)
		f.update(func() { f.paneStatus = "working" })
		if first := f.call(t, 0); first.Code != deferredCode {
			t.Fatalf("setup: want deferred, got %+v", first)
		}
		first, _ := f.owed(t)
		f.update(func() { f.paneStatus = "" })
		f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
		f.take()
		f.fenceAnswer = nodeLadderGone
		result, commands := f.escalate(t, &placedAnywhere)
		if result.Code != "" || result.Job != f.job+"-l1" {
			t.Fatalf("want activation, got %+v", result)
		}
		if ops := commandOps(commands); ladderActingCloseSent(ops) {
			t.Fatalf("gone must not act: %v", ops)
		}
	})
	t.Run("completed predecessor ends", func(t *testing.T) {
		f := newLadderCloseFixture(t, "pw-task-7934-row16-done", true)
		f.completeAuthorRecord(t)
		f.stageCompletedBoundSuccessor(t, f.scopedBinding(t, time.Now().Add(time.Hour)))
		f.take()
		f.fenceAnswer = nodeLadderGone
		result, commands := f.escalate(t, nil)
		if result.Code != "parent_ended" {
			t.Fatalf("want parent_ended, got %+v", result)
		}
		if ops := commandOps(commands); ladderActingCloseSent(ops) {
			t.Fatalf("gone must not act: %v", ops)
		}
	})
}

// The staged-to-accepted handoff is one CAS: a second activation of the same
// stage cannot place it again.
func TestLadderStagedActivationIsOneCAS(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-cas", true)
	stageID := f.stageUnboundSuccessor(t, time.Now())
	if err := f.hub.activateStagedRow(t.Context(), stageID, 60); err != nil {
		t.Fatalf("first activation: %v", err)
	}
	if err := f.hub.activateStagedRow(t.Context(), stageID, 60); err == nil {
		t.Fatal("a second activation must be refused by the staged CAS")
	}
}

func countOps(ops []string, op string) int {
	count := 0
	for _, got := range ops {
		if got == op {
			count++
		}
	}
	return count
}
