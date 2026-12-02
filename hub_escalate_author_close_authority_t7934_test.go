package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Close admission and transfer protection (hk 7934).

func ladderActingCloseSent(ops []string) bool {
	return slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose)
}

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
			name: "unreadable saved assignment",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				path, err := f.hub.ownerAssignmentPath(f.job)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte("incomplete"), 0600); err != nil {
					t.Fatal(err)
				}
			},
			reason: "pending",
		},
		{
			name: "failed transfer journal lookup",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				path := filepath.Join(t.TempDir(), "journal")
				if err := os.WriteFile(path, []byte("unreadable"), 0600); err != nil {
					t.Fatal(err)
				}
				f.hub.ownerTransferDir = path
			},
			reason: "pending",
		},
		{
			name: "competing action wins during capture",
			setup: func(t *testing.T, f *ladderCloseFixture) {
				f.hub.ladderAfterCapture = func() {
					action := poolAction{ID: "competing-close", Job: f.job, Node: "machine-a", Epoch: 3, Phase: poolActionPending}
					if err := f.hub.inbox.store.insertPoolAction(t.Context(), action, f.hub.now()); err != nil {
						t.Error(err)
					}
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
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil {
				t.Fatal(err)
			}
			binding := stagedLadderClose(stage)
			if tc.bound {
				close := ladderCloseArgsOf(t, commands)
				if result.Code != "" || result.Job != f.job+"-l1" || close.Epoch != 3 || close.Node != "machine-a" ||
					countLadderCloses(ops) != 1 || binding == nil || binding.RequestID != close.RequestID || close.ActBeforeMS != nil {
					t.Fatalf("the durable owner must bind epoch 3: result=%+v ops=%v", result, ops)
				}
				return
			}
			if result.Code != tc.reason || binding != nil || ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandLadderFence) {
				t.Fatalf("want %q with no close, got result=%+v ops=%v", tc.reason, result, ops)
			}
		})
	}
}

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
	args := ladderCloseArgsOf(t, commands)
	if result.Code != "" || result.Job != f.job+"-l1" || countLadderCloses(commandOps(commands)) != 1 ||
		f.stageAtSend == nil || args.RequestID != f.stageAtSend.RequestID || args.Node != "machine-a" {
		t.Fatalf("the committed close must win and land once: %+v args=%+v ops=%v", result, args, commandOps(commands))
	}
}

func TestLadderTransferWinningDuringCaptureVetoesTheBind(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-race", true)
	f.hub.mu.Lock()
	f.hub.jobs[f.job].Orphaned = true
	f.hub.mu.Unlock()
	var transferErr error
	answer := f.extraReply
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		if op == nodeCommandPaneCapture {
			// Reassign while the capture RPC is still waiting on its reply.
			_, transferErr = f.hub.reassignJob(f.job, "machine-b")
		}
		return answer(op, command)
	}
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if transferErr != nil {
		t.Fatalf("the capture-barrier reassignment failed: %v", transferErr)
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

func TestLadderPaneLessRouteKeepsItsGates(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-7934-paneless")
	f.pr = "example/project#77"
	f.update(func() { f.paneStatus = "working" })
	if got := f.call(t, 0); got.Code != deferredCode {
		t.Fatalf("setup: busy author must owe the step: %+v", got)
	}
	f.completeAuthorRecord(t)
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
	if _, found, err := f.hub.inbox.store.ladderDeferralFor(t.Context(), "42", f.pr); err != nil || found {
		t.Fatalf("placed pane-less successor left an owed row: found=%v err=%v", found, err)
	}
}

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
	// Give an incorrect asynchronous refusal time to reach the lane.
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a pending step files no event, got %q", texts)
	}
}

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

func countLadderCloses(ops []string) int {
	count := 0
	for _, op := range ops {
		if op == nodeCommandLadderClose || op == nodeCommandPaneClose {
			count++
		}
	}
	return count
}

func (f *ladderCloseFixture) baseBinding(t *testing.T) fleet.LadderCloseBinding {
	t.Helper()
	id, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	return fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: id, Node: "machine-a",
		Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"}
}

// A node missing either deadline extension never gets a first owed close. The
// capable case this test pinned in PR A (#1016) is enabled by hk 7982 and is
// covered by TestLadderOwedCloseRunsOnACapableNode.
func TestLadderOwedPaneCloseStaysUnbound(t *testing.T) {
	for _, capable := range []bool{false} {
		name := "downgraded"
		if capable {
			name = "current"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-owed", true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.hub.mu.Lock()
			f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderDeadline] = capable
			f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderRecovery] = capable
			f.hub.mu.Unlock()
			f.update(func() { f.paneStatus = "working" })
			if result := f.call(t, 0); result.Code != deferredCode {
				t.Fatalf("busy author must owe the step: %+v", result)
			}
			first, _ := f.owed(t)
			f.update(func() { f.paneStatus = "" })
			f.answer = nodeLadderClosed
			result, commands := f.escalate(t, &placedAnywhere)
			if result.Code != "pending" {
				t.Fatalf("owed pane close must stay pending: %+v", result)
			}
			assertUnboundLadderStage(t, f, commands)
			f.hub.resumeDeferredLadderSteps(t.Context())
			assertUnboundLadderStage(t, f, f.take())
			if row, found := f.owed(t); !found || row.State != ladderDeferralWaiting || row.FirstMS != first.FirstMS {
				t.Fatalf("resume changed the original window: %+v (found=%v)", row, found)
			}
			clock.Advance(first.deadline().Sub(clock.Now()))
			f.hub.expireStagedLadderSteps(t.Context())
			f.hub.resumeDeferredLadderSteps(t.Context())
			if result, commands := f.escalate(t, nil); result.Code != deferredExpiredCode || ladderActingCloseSent(commandOps(commands)) {
				t.Fatalf("at equality want deferred_expired and no close, got %+v %v", result, commandOps(commands))
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
				t.Fatalf("unbound stage remains after cutoff: %v", err)
			}
			assertLadderEvents(t, f, "deferred_expired")
		})
	}
}

func assertUnboundLadderStage(t *testing.T, f *ladderCloseFixture, commands []map[string]json.RawMessage) {
	t.Helper()
	if ops := commandOps(commands); ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) {
		t.Fatalf("owed resume sent a close or captured the pane: %v", ops)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stage.Status != "staged" || stagedLadderClose(stage) != nil {
		t.Fatalf("want the unbound staged successor, got %+v err=%v", stage, err)
	}
}

func assertLadderEvents(t *testing.T, f *ladderCloseFixture, suffix string) {
	t.Helper()
	rows, err := f.hub.inbox.store.list("parent", false)
	if err != nil || len(rows) != 1 || !strings.HasSuffix(rows[0].Event.EventID, suffix) {
		t.Fatalf("want one event with suffix %q, got %+v err=%v", suffix, rows, err)
	}
}

func TestLadderCommittedOwedRowsSurviveHandlerAndSweeps(t *testing.T) {
	for _, tc := range []struct {
		name, verdict   string
		capable, marker bool
	}{
		// The two capable-node cases PR A (#1016) retained are settled by hk 7982:
		// see TestBoundSettlementIsOneDecisionForEveryCaller and
		// TestBoundSettlementAcceptanceKeepsTheOwedRowUntilThePlacementOutcome.
		{name: "closed downgraded", verdict: nodeLadderClosed},
		{name: "legacy marker", capable: true, marker: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-bound-owed", tc.capable)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			if result := f.call(t, 0); result.Code != deferredCode {
				t.Fatalf("setup: %+v", result)
			}
			before, _ := f.owed(t)
			id := f.stageUnboundSuccessor(t, clock.Now())
			binding := f.baseBinding(t)
			if tc.marker {
				binding = fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolMarker}
			}
			if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), id, binding); err != nil {
				t.Fatal(err)
			}
			f.update(func() { f.paneStatus = ""; f.panesUnknown = true })
			f.fenceAnswer = tc.verdict
			f.endHolder(fleet.LadderStepEndReason(5, f.job+"-l1"))
			clock.Advance(before.deadline().Sub(clock.Now()))
			f.take()
			if got := f.call(t, 0); got.Code != "pending" || got.AuthorEnded {
				t.Fatalf("committed row did not stay pending at cutoff: %+v", got)
			}
			f.hub.expireStagedLadderSteps(t.Context())
			f.hub.resumeDeferredLadderSteps(t.Context())
			commands := f.take()
			ops := commandOps(commands)
			if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) || slices.Contains(ops, nodeCommandPaneCloseStatus) {
				t.Fatalf("committed row captured or acted: %v", ops)
			}
			if tc.capable && !tc.marker {
				for _, command := range commands {
					fence := ladderFenceArgs(t, []map[string]json.RawMessage{command})
					if fence.RequestID != binding.RequestID || fence.RequestOnly != nil || fence.Epoch != binding.Epoch || fence.Node != binding.Node {
						t.Fatalf("fence does not match frozen K: %+v, binding=%+v", fence, binding)
					}
				}
				if len(commands) != 3 {
					t.Fatalf("want one base fence from each caller, got %v", ops)
				}
			} else if len(commands) != 0 {
				t.Fatalf("marker or downlevel node got commands: %v", ops)
			}
			stage, err := f.hub.inbox.store.spawnTask(t.Context(), id)
			if err != nil || stage.Status != "staged" || stagedLadderClose(stage) == nil || *stagedLadderClose(stage) != binding {
				t.Fatalf("committed binding changed: %+v err=%v", stage, err)
			}
			if got, found := f.owed(t); !found || got.State != ladderDeferralWaiting || got.FirstMS != before.FirstMS {
				t.Fatalf("owed row changed: %+v found=%v", got, found)
			}
			if ownerID, _, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || ownerID != id {
				t.Fatalf("stage lost role: %q err=%v", ownerID, err)
			}
			if tc.marker || !tc.capable {
				assertLadderEvents(t, f, "unresolved:esc")
			} else if rows, err := f.hub.inbox.store.list("parent", false); err != nil || len(rows) != 0 {
				t.Fatalf("conclusive bound owed case emitted a terminal event: %+v err=%v", rows, err)
			}
		})
	}
}

func TestLadderCompetingBindingCannotSend(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-first-binding", true)
	rival := f.baseBinding(t)
	f.ladderBindDuringCapture(t, rival)
	f.answer = nodeLadderClosed
	got, commands := f.escalate(t, &placedAnywhere)
	if got.Code != "pending" || ladderActingCloseSent(commandOps(commands)) {
		t.Fatalf("the losing invocation sent a close or placed: %+v %v", got, commandOps(commands))
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stagedLadderClose(stage) == nil || *stagedLadderClose(stage) != rival {
		t.Fatalf("competing binding changed: %+v err=%v", stage, err)
	}
	f.fenceAnswer = nodeLadderClosed
	got, commands = f.escalate(t, &placedAnywhere)
	if got.Job != f.job+"-l1" || !slices.Equal(commandOps(commands), []string{nodeCommandLadderFence, nodeCommandJobMarkLost}) ||
		ladderFenceArgs(t, commands).RequestID != rival.RequestID {
		t.Fatalf("expected recovery on the original request: %+v %v", got, commandOps(commands))
	}
}

func (f *ladderCloseFixture) ladderBindDuringCapture(t *testing.T, binding fleet.LadderCloseBinding) {
	t.Helper()
	f.hub.ladderAfterCapture = func() {
		stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
		if err == nil {
			_, err = f.hub.inbox.store.bindStagedClose(t.Context(), stage.Request.RequestID, binding)
		}
		if err != nil {
			t.Error(err)
		}
	}
}

func TestLadderAdmissionRechecksBaseCapability(t *testing.T) {
	for _, phase := range []string{"capture", "bound"} {
		t.Run(phase, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-reconnect", true)
			downgrade := func() {
				f.hub.mu.Lock()
				delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderClose)
				f.hub.mu.Unlock()
			}
			if phase == "capture" {
				f.hub.ladderAfterCapture = downgrade
			} else {
				f.hub.ladderAfterBind = downgrade
			}
			got, commands := f.escalate(t, &placedAnywhere)
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil || stage.Status != "staged" || (stagedLadderClose(stage) != nil) != (phase == "bound") {
				t.Fatalf("unexpected binding after capability loss: %+v err=%v phase=%s", stage, err, phase)
			}
			if got.Code != "pending" || ladderActingCloseSent(commandOps(commands)) {
				t.Fatalf("selected downlevel agent received a close: %+v %v", got, commandOps(commands))
			}
		})
	}
}

func restartLadderFixture(t *testing.T, f *ladderCloseFixture) *escalateFixture {
	t.Helper()
	old := f.hub
	path := filepath.Join(filepath.Dir(old.inbox.deferredPath), "inbox.sqlite3")
	if err := f.node.CloseNow(); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	hub, err := NewHubServer(HubServerConfig{
		Tokens:         map[string]string{"operator": t14OperatorToken, "machine-a": "node-token", "machine-b": "desk-token"},
		InboxStorePath: path, ReportRelayPath: old.reportRelayPath, handoffkeep: old.handoffkeep,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	hub.spawnNewApp, hub.ladderPlan = old.spawnNewApp, old.ladderPlan
	hub.quotaReplacePoll = 5 * time.Millisecond
	server := httptest.NewServer(hub.Handler())
	t.Cleanup(server.Close)
	node := t14Node(t, hub, server, true)
	got := &escalateFixture{hub: hub, server: server, node: node, job: f.job, jobs: f.jobs, destination: f.destination}
	hub.mu.Lock()
	hub.nodes["machine-a"].capabilities[hubCapabilityLadderClose] = true
	hub.nodes["machine-b"] = &hubNodeRecord{agent: got.destination}
	hub.mu.Unlock()
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		got.serveNode(ctx, t)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	return got
}

func TestLadderColdRestartCanSendFirstBinding(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7934-cold", true)
	restarted := restartLadderFixture(t, f)
	restarted.hub.mu.Lock()
	cached := restarted.hub.jobs[f.job] != nil
	restarted.hub.mu.Unlock()
	if cached {
		t.Fatal("fixture must start without cached ownership")
	}
	result, commands := restarted.escalate(t, &placedAnywhere)
	close := ladderCloseArgsOf(t, commands)
	if result.Job != f.job+"-l1" || close.Node != "machine-a" || close.Epoch != 3 || countLadderCloses(commandOps(commands)) != 1 {
		t.Fatalf("durable owner failed to land on a fresh hub: %+v args=%+v ops=%v", result, close, commandOps(commands))
	}
}

func TestLadderAmbiguousCommitAndLostReplyInterlockAcrossRestart(t *testing.T) {
	for _, phase := range []string{"ambiguous commit", "lost reply"} {
		t.Run(phase, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-restart", true)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			expectedSent := 0
			if phase == "ambiguous commit" {
				// SQLite FAIL preserves the UPDATE done before this trigger
				// raises an error, giving the hub an ambiguous first commit.
				if _, err := f.hub.inbox.store.db.ExecContext(ctx, `CREATE TRIGGER lose_binding_commit_result
					AFTER UPDATE OF payload ON spawn_operations WHEN NEW.job = 'pw-task-7934-restart-l1'
					BEGIN SELECT RAISE(FAIL, 'commit result lost'); END`); err != nil {
					t.Fatal(err)
				}
			} else {
				expectedSent = 1
				f.answer = nodeLadderClosed
				f.dropCloseReply = func() bool {
					cancel()
					return true
				}
			}
			result, err := f.hub.escalateAuthor(ctx, f.request())
			if err != nil || result.Code != "pending" {
				t.Fatalf("expected pending across %s: %+v err=%v", phase, result, err)
			}
			commands := f.take()
			if got := countLadderCloses(commandOps(commands)); got != expectedSent {
				t.Fatalf("acting frame count=%d want=%d, ops=%v", got, expectedSent, commandOps(commands))
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			binding := stagedLadderClose(stage)
			if err != nil || stage.Status != "staged" || binding == nil || binding.RequestID == "" {
				t.Fatalf("missing persisted first binding: %+v err=%v", stage, err)
			}
			if expectedSent == 1 {
				args := ladderCloseArgsOf(t, commands)
				if args.Node != "machine-a" || args.RequestID != binding.RequestID || args.Epoch != binding.Epoch {
					t.Fatalf("selected node got a different binding: %+v want %+v", args, binding)
				}
			}

			restarted := restartLadderFixture(t, f)
			restarted.hub.mu.Lock()
			restarted.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 3}, Node: "machine-a", Orphaned: true}
			restarted.hub.mu.Unlock()
			if _, err := restarted.hub.reassignJob(f.job, "machine-b"); err == nil || !strings.Contains(err.Error(), "bound ladder close") {
				t.Fatalf("restart lost transfer interlock: %v", err)
			}
			restarted.fenceAnswer = nodeLadderFenced
			var placed *hubSpawnOutcome
			wantCode := "pane_not_closed"
			if expectedSent == 1 {
				restarted.fenceAnswer = nodeLadderClosed
				placed = &placedAnywhere
				wantCode = ""
			}
			result, commands = restarted.escalate(t, placed)
			ops := commandOps(commands)
			if result.Code != wantCode || ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) ||
				ladderFenceArgs(t, commands).RequestID != binding.RequestID {
				t.Fatalf("restart must recover the original binding without acting: %+v ops=%v", result, ops)
			}
			if expectedSent == 0 {
				if _, err := restarted.hub.reassignJob(f.job, "machine-b"); err != nil {
					t.Fatalf("proven K fence must unblock transfer: %v", err)
				}
			}
		})
	}
}

func TestLadderExpiryPreservesCloseEvidence(t *testing.T) {
	// hk 7982 settles what PR A (#1016) retained, by consult-7934-ss PR B item 2:
	// a closed stage of a live author marks it lost and hands off; an unrelated
	// loss during the fence ends the step with parent_ended and no successor; a
	// proven fence with unreadable inventory settles once as pane_not_closed.
	for _, tc := range []struct {
		name, verdict, end string
		inventoryUnknown   bool
		want               ladderStageOutcome
		marksLost          bool
		event              string
	}{
		{name: "closed while pane present", verdict: nodeLadderClosed, want: stageActivated, marksLost: true},
		{name: "unrelated loss during closed fence", verdict: nodeLadderClosed, end: "quota_stop pool=claude", want: stageReleased, event: "parent_ended"},
		{name: "matching end during gone fence", verdict: nodeLadderGone, end: "matching", want: stageActivated},
		{name: "fenced with unreadable inventory", verdict: nodeLadderFenced, inventoryUnknown: true, want: stageReleased, event: "pane_not_closed"},
		{name: "fenced with present pane", verdict: nodeLadderFenced, want: stageReleased, event: "staged_expired"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-expiry", true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			id := f.stageUnboundSuccessor(t, clock.Now())
			binding := f.baseBinding(t)
			if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), id, binding); err != nil {
				t.Fatal(err)
			}
			f.fenceAnswer = tc.verdict
			f.update(func() { f.panesUnknown = tc.inventoryUnknown })
			answer := f.extraReply
			f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
				if op == nodeCommandLadderFence {
					switch tc.end {
					case "":
					case "matching":
						f.endHolder(fleet.LadderStepEndReason(5, f.job+"-l1"))
					default:
						f.endHolder(tc.end)
					}
				}
				return answer(op, command)
			}
			clock.Advance(10 * time.Minute)
			f.hub.expireStagedLadderSteps(t.Context())
			commands := f.take()
			ops := commandOps(commands)
			if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneCapture) || slices.Contains(ops, nodeCommandJobMarkLost) != tc.marksLost ||
				ladderFenceArgs(t, commands).RequestID != binding.RequestID {
				t.Fatalf("expiry must use the frozen nonacting fence: %v", ops)
			}
			if got := f.stageOutcome(t); got != tc.want {
				t.Fatalf("expiry stage is %s, want %s", got, tc.want)
			}
			if tc.event != "" {
				assertLadderEvents(t, f, tc.event)
			} else if rows, err := f.hub.inbox.store.list("parent", false); err != nil || len(rows) != 0 {
				t.Fatalf("expiry filed an unexpected terminal event: %+v err=%v", rows, err)
			}
		})
	}
}

func TestLadderReplayFencesBeforeLookingAtInventory(t *testing.T) {
	for _, unknown := range []bool{true, false} {
		name := "absent"
		if unknown {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-7934-replay", true)
			f.stageBoundLiveSuccessor(t)
			f.update(func() { f.paneAbsent, f.panesUnknown = !unknown, unknown })
			f.fenceAnswer = nodeLadderUnknown
			result, commands := f.escalate(t, &placedAnywhere)
			ops := commandOps(commands)
			if result.Code != "pending" || !slices.Equal(ops, []string{nodeCommandLadderFence}) {
				t.Fatalf("committed unresolved close must fence before inventory: %+v ops=%v", result, ops)
			}
			if got := f.stageOutcome(t); got != stageKept {
				t.Fatalf("unresolved stage was %s", got)
			}
			assertLadderEvents(t, f, "unresolved:esc")
		})
	}
}
