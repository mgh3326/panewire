package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"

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
			name: "completed author with positive HK owner and an agreeing ended assignment",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.completeAuthorRecord(t)
				f.hub.mu.Lock()
				delete(f.hub.jobs, f.job)
				f.hub.mu.Unlock()
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-a", Epoch: 3, Ended: true}, false); err != nil {
					t.Fatal(err)
				}
			},
			bound: true,
		},
		{
			name: "completed author with an ended assignment but no HK owner",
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
			reason: "pending",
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
	for _, missing := range []string{hubCapabilityLadderDeadline, hubCapabilityLadderRecovery, hubCapabilityLadderFenceScope} {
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

// A scoped fence that answers an existing K tombstone is replayed, so the K is
// permanently fenced and the owed step ends as a bound refusal, never restaged.
func TestLadderKwideScopedFenceIsFinal(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-kwide-scoped", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.fenceScope = nodeLadderFenceScopeKey
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the final bound refusal, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("recovery must not act: %v", ops)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the ended refusal", row, found)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("a permanently fenced K was restaged")
	}
}

// A guard refusal whose reply arrives at the owed cutoff is final: the handler
// does not re-defer it and the next pass cannot report deferred_expired.
func TestLadderGuardRefusalAtCutoffEndsBound(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-guard-cutoff", true)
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
	clock.Advance(deadline.Sub(clock.Now()) - time.Millisecond)
	f.clock = clock
	f.advanceOnClose = 2 * time.Millisecond
	f.answer = nodeLadderRefused
	f.closeReason = nodePaneChanged
	result, _ := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the final bound refusal, got %+v", result)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the ended refusal", row, found)
	}
	f.awaitInfo(t, "pane_not_closed")
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a re-deferral or second event: %q", texts)
	}
}

// A downgrade that loses the recovery extension after the binding is refused
// at the send and keeps the stage unresolved: the scoped fence cannot be
// selected, and no untimed fallback acts.
func TestLadderOwedRecoveryCapabilityLostAfterBindKeepsStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-norecovery", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.hub.ladderAfterBind = func() {
		f.hub.mu.Lock()
		delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderRecovery)
		f.hub.mu.Unlock()
	}
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("a downgraded binding must not act or fence K-wide: %v", ops)
	}
	if result.Code != "pending" {
		t.Fatalf("want pending, got %+v", result)
	}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
	}
	f.awaitInfo(t, "unresolved")
}

// A capture that fails after the owed cutoff samples the deadline after the
// screen save and ends deferred_expired, never a final capture refusal.
func TestLadderCaptureFailureCrossingCutoffEndsDeferredExpired(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-capture-cutoff", true)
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
	clock.Advance(deadline.Sub(clock.Now()) - time.Millisecond)
	f.captureFails = true
	f.hub.ladderAfterCapture = func() { clock.Advance(2 * time.Millisecond) }
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode {
		t.Fatalf("want deferred_expired, got %+v", result)
	}
	if ops := commandOps(commands); ladderActingCloseSent(ops) {
		t.Fatalf("no close may start past the cutoff: %v", ops)
	}
	f.awaitInfo(t, "deferred_expired")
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
	oldBinding := f.scopedBinding(t, deadline)
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), oldBinding)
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
	if restaged == nil || restaged.RequestID == oldBinding.RequestID {
		t.Fatalf("restaged binding=%+v, want a fresh close request id", restaged)
	}
	if restaged.Node != oldBinding.Node || restaged.Epoch != oldBinding.Epoch || restaged.Attempt != oldBinding.Attempt || restaged.Pane != oldBinding.Pane {
		t.Fatalf("restaged binding=%+v, want the same K as %+v", restaged, oldBinding)
	}
	if restaged.ActBeforeMS == nil || *restaged.ActBeforeMS != deadline.UnixMilli() {
		t.Fatalf("restaged cutoff=%v, want the original %d", restaged.ActBeforeMS, deadline.UnixMilli())
	}
	if ops := commandOps(commands); !slices.Contains(ops, nodeCommandLadderClose) {
		t.Fatalf("the restage must send its one close: %v", ops)
	}
	// The old request id is tombstoned at the node: a delayed delivery of it
	// cannot act, while the new request closed.
	f.mu.Lock()
	tombstoned := f.fencedRequests[oldBinding.RequestID]
	f.mu.Unlock()
	if !tombstoned {
		t.Fatal("the scoped fence did not tombstone the old request id")
	}
	if delayed := f.hub.askLadderClose(t.Context(), f.job, oldBinding); delayed.state != nodeLadderFenced {
		t.Fatalf("a delayed old request answered %+v, want fenced", delayed)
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
	clock.Advance(deadline.Sub(clock.Now()))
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
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the superseded stage must be released, err=%v", err)
	}
}

// A pane probe that flipped to absent while a binding is committed must not
// skip the frozen verdict: an unresolved journal keeps the stage, and a fenced
// verdict with the author gone ends the parent, with no capture and no acting
// close in either case.
func TestLadderBoundStageWithFlippedProbeReadsTheVerdict(t *testing.T) {
	setup := func(t *testing.T, job string) *ladderCloseFixture {
		t.Helper()
		f := newLadderCloseFixture(t, job, true)
		f.update(func() { f.paneStatus = "working" })
		if first := f.call(t, 0); first.Code != deferredCode {
			t.Fatalf("setup: want deferred, got %+v", first)
		}
		first, _ := f.owed(t)
		f.update(func() { f.paneStatus = "" })
		f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
		f.update(func() { f.paneAbsent = true })
		f.take()
		return f
	}
	t.Run("unresolved keeps the stage", func(t *testing.T) {
		f := setup(t, "pw-task-7934-flip-unknown")
		f.fenceAnswer = nodeLadderUnknown
		result, commands := f.escalate(t, nil)
		if result.Code != "pending" {
			t.Fatalf("want pending, got %+v", result)
		}
		ops := commandOps(commands)
		if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
			t.Fatalf("bound recovery captured or acted: %v", ops)
		}
		if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || stage.Status != "staged" {
			t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
		}
		f.awaitInfo(t, "unresolved")
	})
	t.Run("fenced and gone ends parent", func(t *testing.T) {
		f := setup(t, "pw-task-7934-flip-fenced")
		f.fenceAnswer = nodeLadderFenced
		result, commands := f.escalate(t, nil)
		if result.Code != "parent_ended" {
			t.Fatalf("want parent_ended, got %+v", result)
		}
		ops := commandOps(commands)
		if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
			t.Fatalf("an absent pane needs no capture and no close: %v", ops)
		}
	})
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

// A holder that completes while the fence is in flight is not handed its role
// back: the withdrawal revalidates the holder after the verdict.
func TestLadderWithdrawalDoesNotRestoreACompletedHolder(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-completed-race", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	var barrierErr error
	f.hub.ladderBeforeFence = func() {
		// The author's first READY lands while the fence round trips.
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "completed"
		f.jobs.mu.Unlock()
		holder, err := f.hub.inbox.store.latestSpawnForJob(context.Background(), f.job)
		if err == nil {
			err = f.hub.inbox.store.releaseCompletedSpawnRole(context.Background(), holder.Request.RequestID, "42:implementer")
		}
		barrierErr = err
	}
	if result, _ := f.escalate(t, nil); result.Code != deferredCode {
		t.Fatalf("the fenced stage must return to owed, got %+v", result)
	}
	if barrierErr != nil {
		t.Fatalf("the completion barrier failed: %v", barrierErr)
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("role restored to the completed holder %q", job)
	}
}

// A failed send after the binding leaves the stage bound across a restart; the
// durable interlock refuses a transfer until the binding is settled.
func TestLadderFailedSendBoundStageSurvivesRestartAndBlocksTransfer(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-failedsend", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	f.fenceAnswer = nodeLadderUnknown
	f.hub.ladderAfterBind = func() {
		f.hub.mu.Lock()
		delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderDeadline)
		f.hub.mu.Unlock()
	}
	if result, _ := f.escalate(t, nil); result.Code != "pending" {
		t.Fatalf("the unresolved binding must stay pending, got %+v", result)
	}
	// A restart keeps only the row.
	f.hub.mu.Lock()
	delete(f.hub.jobs, f.job)
	f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 3}, Node: "machine-a", Orphaned: true}
	f.hub.mu.Unlock()
	if _, err := f.hub.reassignJob(f.job, "machine-b"); err == nil || !strings.Contains(err.Error(), "bound ladder close") {
		t.Fatalf("want the durable interlock after restart, got %v", err)
	}
	// The scoped fence settles the request; the withdrawal unblocks the move.
	f.fenceAnswer = nodeLadderFenced
	if result, _ := f.escalate(t, nil); result.Code != deferredCode {
		t.Fatalf("the fenced withdrawal must return to owed, got %+v", result)
	}
	if _, err := f.hub.reassignJob(f.job, "machine-b"); err != nil && strings.Contains(err.Error(), "bound ladder close") {
		t.Fatalf("the withdrawal must unblock the transfer, got %v", err)
	}
}

// The owed caller's timed send checks the frozen cutoff after the writer slot
// is acquired: a writer held across the cutoff writes no acting frame.
func TestLadderOwedSendHeldWriterWritesNoFrame(t *testing.T) {
	agent, peer := hubWriterPipe(t)
	clock := &ladderTestClock{}
	clock.set(ladderTestBase)
	h := &HubServer{now: clock.now, nodes: map[string]*hubNodeRecord{
		"machine-a": {agent: agent, state: "connected", capabilities: map[string]bool{
			hubCapabilityLadderClose: true, hubCapabilityLadderDeadline: true, hubCapabilityLadderRecovery: true, hubCapabilityLadderFenceScope: true,
		}},
	}}
	cutoff := ladderTestBase.Add(time.Hour)
	ms := cutoff.UnixMilli()
	requestID, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	binding := fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: requestID, Node: "machine-a", Epoch: 1,
		Attempt: "attempt-1", Pane: roleHeldPane, Name: "job-1", AgentStatus: "idle", Cwd: "/work/job-1",
		AllowUnnamed: false, ActBeforeMS: &ms, RequestOnly: true}
	reached, release := make(chan struct{}), make(chan struct{})
	h.ladderBeforeSend = func() {
		close(reached)
		<-release
	}
	agent.writeMu.Lock()
	type outcome struct {
		verdict  ladderVerdict
		dispatch ladderDispatch
	}
	result := make(chan outcome, 1)
	go func() {
		verdict, dispatch := h.askLadderCloseBefore(context.Background(), "job-1", binding)
		result <- outcome{verdict, dispatch}
	}()
	// The sender is at the writer slot's door; the clock reaches the cutoff
	// before admission can run.
	<-reached
	clock.set(cutoff)
	close(release)
	agent.writeMu.Unlock()
	got := <-result
	if got.dispatch != ladderDispatchUnanswered || got.verdict.answered {
		t.Fatalf("held writer dispatch=%v verdict=%+v, want no acting verdict", got.dispatch, got.verdict)
	}
	// No frame was written; the next frame is an ordinary one.
	written := make(chan error, 1)
	go func() { written <- agent.writeJSONContext(t.Context(), map[string]any{"op": "later"}) }()
	readCtx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	var frame map[string]any
	if err := wsjson.Read(readCtx, peer, &frame); err != nil {
		t.Fatalf("ordinary frame after a refused admission: %v", err)
	}
	if frame["op"] != "later" {
		t.Fatalf("first frame after refusal = %v, want op=later", frame)
	}
	if err := <-written; err != nil {
		t.Fatalf("ordinary frame failed: %v", err)
	}
}

// The expiry sweep settles a bound owed stage through its verdict and marks a
// live predecessor lost before activating, exactly as the handler does.
func TestLadderSweepBoundClosedMarksLiveParentLost(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-sweep-closed", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.markLostChecksStage = true
	f.hub.expireStagedLadderSteps(t.Context())
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || successor.Status != "accepted" {
		t.Fatalf("successor=%+v err=%v, want it activated", successor, err)
	}
	if ops := commandOps(f.take()); !slices.Contains(ops, nodeCommandJobMarkLost) {
		t.Fatalf("a live predecessor must be marked lost before activation: %v", ops)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralWaiting {
		t.Fatalf("row=%+v found=%v, want the row kept for the placement outcome", row, found)
	}
	// The deferred sweep runs the placement through escalateAuthorOutcome,
	// which confirms the rebind and files the ladder notice before clearing.
	if _, err := f.hub.inbox.store.completeSpawn(t.Context(), successor, placedAnywhere, time.Now()); err != nil {
		t.Fatal(err)
	}
	f.hub.resumeDeferredLadderSteps(t.Context())
	if _, found := f.owed(t); found {
		t.Fatal("the owed row must end after the placement outcome")
	}
	f.awaitInfo(t, "ladder step "+f.job+" -> "+f.job+"-l1")
}

// The expiry sweep ends a moved task's owed step with the task refusal, and a
// later retry does not turn that into deferred_expired.
func TestLadderSweepBoundTaskMovedEndsOwedOnce(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-sweep-moved", true)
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
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "job_mismatch" {
		t.Fatalf("row=%+v found=%v, want an ended job_mismatch outcome", row, found)
	}
	f.awaitInfo(t, "job_mismatch")
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the superseded stage must be released, err=%v", err)
	}
	// No deferred_expired follows the settled outcome.
	if got := f.call(t, 0); got.Code != "job_mismatch" {
		t.Fatalf("the retry must answer the stored outcome, got %+v", got)
	}
}

// The expiry sweep releases an independently terminated predecessor instead of
// treating it as live.
func TestLadderSweepIndependentlyLostParentReleases(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-sweep-lost", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["state"] = "lost"
	f.jobs.records[f.job]["end_reason"] = "quota_stop replaced_by=other"
	f.jobs.mu.Unlock()
	f.fenceAnswer = nodeLadderClosed
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the independently ended stage must be released, err=%v", err)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the owed row must end with the parent")
	}
	f.awaitInfo(t, "predecessor ended independently")
}

// At the owed cutoff a settled scoped fence is a bound refusal even when the
// completed author's pane is gone, never deferred_expired.
func TestLadderSweepFencedAtCutoffIsRefusal(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-sweep-cutoff", true)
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
	f.completeAuthorRecord(t)
	f.stageCompletedBoundSuccessor(t, f.scopedBinding(t, deadline))
	f.update(func() { f.paneAbsent = true })
	f.take()
	clock.Advance(deadline.Sub(clock.Now()))
	f.fenceAnswer = nodeLadderFenced
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the bound refusal", row, found)
	}
	f.awaitInfo(t, "pane_not_closed")
}

// The sweep reads the task again after the mark-lost wait: a move during it
// settles the owed step instead of activating the obsolete successor.
func TestLadderSweepTaskMovesDuringMarkLost(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-sweep-move-during", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.markLostRebindsTask = "another-job"
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "job_mismatch" {
		t.Fatalf("row=%+v found=%v, want job_mismatch", row, found)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stage must be released, err=%v", err)
	}
	f.awaitInfo(t, "job_mismatch")
	// The predecessor is already lost: the release must not restore its role.
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("role restored to the lost predecessor %q", job)
	}
}

// A predecessor that completes during mark-lost is released before the owner
// is told it ended, and its completed role is not restored.
func TestLadderSweepCompletedPredecessorReleasesBeforeParentEnded(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-sweep-done-during", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderGone
	f.markLostCompleted = true
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stage must be released, err=%v", err)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the owed row must end with the parent")
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("role restored to the completed holder %q", job)
	}
	f.awaitInfo(t, "predecessor ended independently")
}

// An unreadable pane probe never invents an absence: a fenced verdict with no
// readable inventory keeps the stage and the owed row for a retry.
func TestLadderBoundFencedUnknownProbeKeepsOwed(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-fenced-unknown", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, first.deadline()))
	f.update(func() { f.panesUnknown = true })
	f.take()
	f.fenceAnswer = nodeLadderFenced
	result, _ := f.escalate(t, nil)
	if result.Code != "pending" {
		t.Fatalf("want pending on an unreadable probe, got %+v", result)
	}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralWaiting {
		t.Fatalf("row=%+v found=%v, want it waiting", row, found)
	}
}

// A base binding fenced at the owed cutoff is a bound refusal, committed with
// the notice, never deferred_expired or a separate release.
func TestLadderKwideFencedAtCutoffEndsBound(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-kwide-cutoff", true)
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
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
		RequestID: id, Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"})
	f.take()
	clock.Advance(deadline.Sub(clock.Now()))
	f.fenceAnswer = nodeLadderFenced
	result, _ := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the bound refusal, got %+v", result)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the ended refusal", row, found)
	}
}

// A completed author with a confirmed absent pane and a scoped binding at the
// cutoff follows the same bound refusal, not parent_ended.
func TestLadderCompletedBoundFencedAtCutoffRefuses(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-completed-cutoff", true)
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
	f.completeAuthorRecord(t)
	f.stageCompletedBoundSuccessor(t, f.scopedBinding(t, deadline))
	f.update(func() { f.paneAbsent = true })
	f.take()
	clock.Advance(deadline.Sub(clock.Now()))
	f.fenceAnswer = nodeLadderFenced
	result, _ := f.escalate(t, nil)
	if result.Code != "pane_not_closed" {
		t.Fatalf("want the bound refusal, got %+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stage must be released, err=%v", err)
	}
}

// A withdrawal whose transaction crosses the owed cutoff commits nothing.
func TestLadderWithdrawBreaksAtCutoffInsideTx(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-tx-cutoff", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	row, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageUnboundSuccessor(t, time.Now().Add(-10*time.Minute))
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	calls := 0
	f.hub.now = func() time.Time {
		calls++
		if calls >= 2 {
			return row.deadline()
		}
		return row.deadline().Add(-time.Hour)
	}
	_, closed, err := f.hub.withdrawOwedStageBeforeCutoff(t.Context(), row, stage, holder.Request.RequestID, "42:implementer", deferReasonBusy)
	if err != nil || !closed {
		t.Fatalf("closed=%v err=%v, want the cutoff to abort the withdrawal", closed, err)
	}
	if kept, err := f.hub.inbox.store.spawnTask(t.Context(), stage.Request.RequestID); err != nil || kept.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want it kept", kept, err)
	}
	if after, found := f.owed(t); !found || after.State != ladderDeferralWaiting {
		t.Fatalf("row=%+v found=%v, want it waiting", after, found)
	}
}

// A failed holder reread after the fence keeps the stage instead of releasing
// the successor's reservation with no restore target.
func TestLadderWithdrawalKeepsStageWhenHolderReadFails(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-holder-read", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.hub.ladderBeforeFence = func() {
		f.jobs.mu.Lock()
		f.jobs.failGets = 99
		f.jobs.mu.Unlock()
	}
	result, _ := f.escalate(t, nil)
	f.jobs.mu.Lock()
	f.jobs.failGets = 0
	f.jobs.mu.Unlock()
	if result.Code != "pending" {
		t.Fatalf("want pending on the unreadable holder, got %+v", result)
	}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
	}
}

// A fenced sweep settlement checks the task before withdrawing: a moved task
// ends the owed step instead of returning it to owed.
func TestLadderSweepFencedTaskMovedEndsOwed(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-sweep-fence-moved", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.mu.Lock()
	f.taskBound = "another-job"
	f.mu.Unlock()
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "job_mismatch" {
		t.Fatalf("row=%+v found=%v, want job_mismatch", row, found)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stage must be released, err=%v", err)
	}
}

// A READY that lands during mark-lost on a proven closed pane does not lose
// the successor: the predecessor is completed and the stage is activated.
func TestLadderSweepCompletedDuringMarkClosedActivates(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-sweep-done-closed", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.markLostCompleted = true
	f.hub.expireStagedLadderSteps(t.Context())
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || successor.Status != "accepted" {
		t.Fatalf("successor=%+v err=%v, want it activated", successor, err)
	}
	for _, text := range f.infoTexts() {
		if strings.Contains(text, "predecessor ended independently") {
			t.Fatalf("a closed pane was reported as an independent end: %q", text)
		}
	}
}

// An older recovery release does not name the fence scope: the stage waits for
// a compatible node instead of a terminal refusal or a blind restage.
func TestLadderUnclassifiedFenceKeepsStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-unclassified", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now(), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.omitFenceScope = true
	result, _ := f.escalate(t, nil)
	if result.Code != "pending" {
		t.Fatalf("want pending on an unclassified fence, got %+v", result)
	}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v, want it kept", stage, err)
	}
	if row, found := f.owed(t); !found || row.State != ladderDeferralWaiting {
		t.Fatalf("row=%+v found=%v, want it waiting", row, found)
	}
}

// A durable scoped fence at the cutoff settles even when the pane inventory is
// unreadable: the request is retired and no same-window retry exists.
func TestLadderCutoffFenceSettlesWithUnknownInventory(t *testing.T) {
	setup := func(t *testing.T, job string) (*ladderCloseFixture, *deferClock, time.Time) {
		t.Helper()
		f := newLadderCloseFixture(t, job, true)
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
		f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, deadline))
		f.update(func() { f.panesUnknown = true })
		f.take()
		println("FJOB", f.job)
		if row, ok := f.owed(t); ok {
			println("ROWJOB", row.Request.Job)
		}
		clock.Advance(deadline.Sub(clock.Now()))
		f.fenceAnswer = nodeLadderFenced
		return f, clock, deadline
	}
	t.Run("handler", func(t *testing.T) {
		f, _, _ := setup(t, "pw-7934-cutoff-unk-handler")
		result, _ := f.escalate(t, nil)
		if result.Code != "pane_not_closed" {
			t.Fatalf("want the bound refusal, got %+v", result)
		}
		if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
			t.Fatalf("row=%+v found=%v, want ended", row, found)
		}
	})
	t.Run("sweep", func(t *testing.T) {
		f, _, _ := setup(t, "pw-7934-cutoff-unk-sweep")
		f.hub.expireStagedLadderSteps(t.Context())
		if row, found := f.owed(t); !found || row.State != ladderDeferralEnded {
			t.Fatalf("row=%+v found=%v, want ended", row, found)
		}
		if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("the stage must be released, err=%v", err)
		}
	})
}

// The closed-verdict exception is only for a completed predecessor: an
// unrelated terminal mark while the closed verdict is in flight releases.
func TestLadderSweepUnrelatedLostDuringMarkReleases(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-lost-during-mark", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.markLostState = "lost"
	f.markLostEndReason = "quota_stop replaced_by=other"
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("an unrelated end must release the stage, err=%v", err)
	}
	f.awaitInfo(t, "predecessor ended independently")
}

// A base (pre-cutover) binding asked for the K-wide fence, so an unscoped
// fenced answer is conclusive even on an older node.
func TestLadderSweepBaseFenceWithoutScopeIsFinal(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-base-fence", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
		RequestID: id, Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"})
	f.take()
	f.fenceAnswer = nodeLadderFenced
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the bound refusal", row, found)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the fenced stage must be released, err=%v", err)
	}
}

// A predecessor that completes during the fence is not restored by the final
// cutoff settlement: the release uses the discard path.
func TestLadderSweepCutoffFenceAfterHolderCompletes(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-fence-completes", true)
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
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, deadline))
	f.take()
	clock.Advance(deadline.Sub(clock.Now()))
	f.fenceAnswer = nodeLadderFenced
	f.hub.ladderBeforeFence = func() {
		// The author's READY lands while the fence is in flight; the role is
		// already held by the staged successor.
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "completed"
		f.jobs.mu.Unlock()
	}
	f.hub.expireStagedLadderSteps(t.Context())
	row, found := f.owed(t)
	if !found || row.State != ladderDeferralEnded || row.FinalCode != "pane_not_closed" {
		t.Fatalf("row=%+v found=%v, want the bound refusal", row, found)
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("role restored to the completed holder %q", job)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the fenced stage must be released, err=%v", err)
	}
}

// An independent terminal end that lands during the fence releases a closed
// stage instead of activating a stale successor.
func TestLadderSweepUnrelatedLostDuringFenceReleases(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-fence-unrelated", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.hub.ladderBeforeFence = func() {
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "lost"
		f.jobs.records[f.job]["end_reason"] = "quota_stop replaced_by=other"
		f.jobs.mu.Unlock()
	}
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stale stage must be released, err=%v", err)
	}
	f.awaitInfo(t, "predecessor ended independently")
}

// A lost record whose end_reason is this step's ladder end resumes activation.
func TestLadderSweepMatchingLadderEndDuringFenceActivates(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-fence-ladder-end", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.hub.ladderBeforeFence = func() {
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "lost"
		f.jobs.records[f.job]["end_reason"] = fleet.LadderStepEndReason(5, f.job+"-l1")
		f.jobs.mu.Unlock()
	}
	f.hub.expireStagedLadderSteps(t.Context())
	successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || successor.Status != "accepted" {
		t.Fatalf("successor=%+v err=%v, want the matching end resumed", successor, err)
	}
}

// An escalated predecessor during the fence is an independent end too.
func TestLadderSweepEscalatedDuringFenceReleases(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-fence-escalated", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	first, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), f.scopedBinding(t, first.deadline()))
	f.take()
	f.fenceAnswer = nodeLadderClosed
	f.hub.ladderBeforeFence = func() {
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "escalated"
		f.jobs.mu.Unlock()
	}
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the stale stage must be released, err=%v", err)
	}
	f.awaitInfo(t, "predecessor ended independently")
}

// A base-fence settlement with an unreadable pane is a fence refusal, not a
// claim that the predecessor ended.
func TestLadderSweepBaseFenceUnknownProbeRefuses(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-7934-base-fence-unknown", true)
	f.update(func() { f.paneStatus = "working" })
	if first := f.call(t, 0); first.Code != deferredCode {
		t.Fatalf("setup: want deferred, got %+v", first)
	}
	f.update(func() { f.paneStatus = "" })
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	f.stageBoundSuccessor(t, time.Now().Add(-10*time.Minute), fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
		RequestID: id, Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"})
	f.take()
	f.panesUnknown = true
	f.fenceAnswer = nodeLadderFenced
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("the fenced stage must be released, err=%v", err)
	}
	for _, text := range f.infoTexts() {
		if strings.Contains(text, "predecessor ended independently") {
			t.Fatalf("an unreadable pane was reported as an independent end: %q", text)
		}
	}
}

// A transfer that wins during capture is seen by the locked reread: the step
// binds nothing and the former owner receives no acting close.
func TestLadderTransferWinningDuringCaptureVetoesTheBind(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-race", true)
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Orphaned = true
	f.hub.mu.Unlock()
	var transferErr error
	f.hub.ladderBeforeBind = func() {
		// A real reassignment completes while capture is done, before the
		// locked owner reread.
		_, transferErr = f.hub.reassignJob(f.job, "machine-b")
	}
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if transferErr != nil {
		t.Fatalf("the barrier reassignment failed: %v", transferErr)
	}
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
	// Hold the handler at its first-bind boundary while the sweep contends for
	// ladderMu, so the two really overlap instead of running in sequence.
	entered, release := make(chan struct{}), make(chan struct{})
	f.hub.ladderBeforeBind = func() {
		close(entered)
		<-release
	}
	type answer struct {
		result hubEscalateAuthorResult
		err    error
	}
	handlerDone := make(chan answer, 1)
	go func() {
		result, err := f.hub.escalateAuthor(context.Background(), f.request())
		handlerDone <- answer{result, err}
	}()
	select {
	case <-entered:
	case got := <-handlerDone:
		if got.err != nil {
			t.Fatal(got.err)
		}
		t.Fatalf("the handler finished before its first-bind hook: %+v", got.result)
	case <-time.After(5 * time.Second):
		t.Fatal("the handler did not reach its first-bind hook")
	}
	sweepWait := make(chan struct{})
	f.hub.ladderSweepWait = func() { close(sweepWait) }
	sweepDone := make(chan struct{}, 1)
	go func() {
		f.hub.resumeDeferredLadderSteps(context.Background())
		sweepDone <- struct{}{}
	}()
	// The sweep is about to take ladderMu, which the handler still holds.
	<-sweepWait
	close(release)
	var successor hubSpawnTask
	eventually(t, 3*time.Second, "successor activation", func() bool {
		claimed, err := f.hub.inbox.store.latestSpawnForJob(context.Background(), f.job+"-l1")
		successor = claimed
		return err == nil && claimed.Status != "staged"
	})
	if _, err := f.hub.inbox.store.completeSpawn(context.Background(), successor, placedAnywhere, time.Now()); err != nil {
		t.Fatal(err)
	}
	var result hubEscalateAuthorResult
	select {
	case got := <-handlerDone:
		if got.err != nil {
			t.Fatal(got.err)
		}
		result = got.result
	case <-time.After(10 * time.Second):
		t.Fatal("the racing handler did not finish")
	}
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
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a pending step files no event, got %q", texts)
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
	f.awaitInfo(t, "pane_not_closed")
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
	f.awaitInfo(t, "pane_not_closed")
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
		f.awaitInfo(t, "ladder step "+f.job+" -> "+f.job+"-l1")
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
		f.awaitInfo(t, "predecessor ended independently")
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
