package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// ladderCloseFixture is a chain whose holder node advertises ladder_close_v1
// and whose hub knows the job's grant (epoch 3). answer is what the node says
// to pane.ladder_close ("" or "none": no readable answer); fenceAnswer is its
// answer to the fence. stageAtSend is the stage's binding when the close was
// sent.
type ladderCloseFixture struct {
	*escalateFixture
	answer, fenceAnswer string
	stageAtSend         *fleet.LadderCloseBinding
	closeArgs           nodeLadderCloseArgs
}

func newLadderCloseFixture(t *testing.T, job string, capable bool) *ladderCloseFixture {
	t.Helper()
	f := &ladderCloseFixture{escalateFixture: newEscalateFixture(t, job), fenceAnswer: nodeLadderFenced}
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities = map[string]bool{hubCapabilityCloseQuestion: true, hubCapabilityLadderClose: capable, hubCapabilityLadderCloseRecovery: capable}
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 3}, Node: "machine-a"}
	f.hub.mu.Unlock()
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		switch op {
		case nodeCommandPaneCloseStatus:
			var args nodeCloseOpRefArgs
			_ = json.Unmarshal(command["args"], &args)
			status := nodeCloseOpStatusResult{State: nodeCloseOpNone, Attempt: "attempt-1"}
			if args.IncludeAttemptEpoch {
				status.AttemptEpoch = 3
			}
			return map[string]any{"result": status}
		case nodeCommandLadderClose:
			f.mu.Lock()
			_ = json.Unmarshal(command["args"], &f.closeArgs)
			f.mu.Unlock()
			if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), job+"-l1"); err == nil {
				f.stageAtSend = stagedLadderClose(stage)
			}
			if f.answer == "" || f.answer == "none" {
				return map[string]any{"error": "journal_failed"}
			}
			result := nodeLadderCloseResult{State: f.answer}
			if f.answer == nodeLadderRefused {
				result.Reason = nodePaneChanged
			}
			return map[string]any{"result": result}
		case nodeCommandLadderFence:
			if f.fenceAnswer == "none" {
				return map[string]any{"error": "journal_failed"}
			}
			return map[string]any{"result": nodeLadderCloseResult{State: f.fenceAnswer}}
		}
		return nil
	}
	return f
}

// A capable node is asked with pane.ladder_close under the K the stage froze
// before the send, never pane.close, and its closed verdict activates the
// successor.
func TestEscalateAuthorLadderCloseOnACapableNode(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865", true)
	f.answer = nodeLadderClosed
	placed := placedAnywhere
	result, commands := f.escalate(t, &placed)
	ops := commandOps(commands)
	if result.Job != f.job+"-l1" || !slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	bound := f.stageAtSend
	if bound == nil || bound.Protocol != fleet.LadderCloseProtocolV1 || bound.Node != "machine-a" || bound.Epoch != 3 || bound.Attempt != "attempt-1" || bound.Pane != roleHeldPane {
		t.Fatalf("binding frozen before the send=%+v", bound)
	}
	args := f.closeArgs
	if args.Job != f.job || args.RequestID != bound.RequestID || args.Node != bound.Node || args.Epoch != bound.Epoch || args.Attempt != bound.Attempt || args.PaneID != bound.Pane || args.Name != f.job {
		t.Fatalf("pane.ladder_close args=%+v stored=%+v", args, bound)
	}
}

// A holder on a node without the capability gets no close and no marker; the
// stage stays and retries (hk 5867).
func TestEscalateAuthorNodeWithoutCapabilityGetsNoCloseAndRetries(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-old", false)
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if result.Code != "pending" || slices.Contains(ops, nodeCommandPaneClose) || slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v", stage, err)
	}
	if bound := stagedLadderClose(stage); bound != nil {
		t.Fatalf("stage binding=%+v, want nil", bound)
	}
}

// An unknown or unanswered verdict keeps the stage, activates nothing and
// files one decision event, however often the step is asked again.
func TestEscalateAuthorLadderCloseUnknownKeepsTheStage(t *testing.T) {
	for _, answer := range []string{nodeLadderUnknown, "none"} {
		t.Run(answer, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-unknown", true)
			f.answer = answer
			for range 2 {
				result, _ := f.escalate(t, nil)
				if result.Code != "pending" {
					t.Fatalf("result=%+v", result)
				}
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil || stage.Status != "staged" {
				t.Fatalf("stage=%+v err=%v", stage, err)
			}
			f.awaitInfo(t, "unresolved")
			// A window that proves nothing more is filed: the repeat shares the
			// first step's event id. awaitInfo drained the first event.
			time.Sleep(300 * time.Millisecond)
			for _, text := range f.infoTexts() {
				if strings.Contains(text, "unresolved") {
					t.Fatalf("a second decision event: %q", text)
				}
			}
		})
	}
}

// A refusal the node answered closes nothing: the stage is released with
// today's refusal, and no fence is sent for a K the node answered.
func TestEscalateAuthorLadderCloseRefusedReleasesTheStage(t *testing.T) {
	for _, answer := range []string{nodeLadderRefused, nodeLadderFenced} {
		t.Run(answer, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-refused", true)
			f.answer = answer
			result, commands := f.escalate(t, nil)
			// A refused close with the pane changed or a prompt on screen keeps the step owed
			// (hk 7483); a fenced answer is still a refusal.
			wantCode := "pane_not_closed"
			if answer == nodeLadderRefused {
				wantCode = "deferred"
			}
			if result.Code != wantCode || result.AuthorEnded || slices.Contains(commandOps(commands), nodeCommandLadderFence) {
				t.Fatalf("result=%+v ops=%v", result, commandOps(commands))
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
				t.Fatal("the stage was kept")
			}
			if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
				t.Fatalf("holder role job=%q err=%v", job, err)
			}
		})
	}
}

// Withdrawing a stage whose close was sent fences its request id first; a
// fence the node does not settle keeps the stage and answers pending.
func TestEscalateAuthorWithdrawingASentStageFencesFirst(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-fence", true)
	f.answer = nodeLadderUnknown
	if result, _ := f.escalate(t, nil); result.Code != "pending" {
		t.Fatalf("result=%+v", result)
	}
	// The task moves to another job: the replay withdraws the stage.
	f.mu.Lock()
	f.taskBound = "another-job"
	f.mu.Unlock()
	f.fenceAnswer = nodeLadderUnknown
	if result, _ := f.escalate(t, nil); result.Code != "pending" {
		t.Fatalf("a stage whose fence was not confirmed answered %+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil {
		t.Fatalf("stage lost: %v", err)
	}
	f.fenceAnswer = nodeLadderFenced
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if result.Code != "job_mismatch" || !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage was kept")
	}
}

// stageBoundCompletedSuccessor stages a completed author's successor whose
// close binding is already frozen, as a step that sent its close and stopped.
func (f *ladderCloseFixture) stageBoundCompletedSuccessor(t *testing.T) {
	t.Helper()
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, false)
	requestID, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), stage.Request.RequestID, fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
		RequestID: requestID, Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"}); err != nil {
		t.Fatal(err)
	}
}

// Reading what a stage's close did never sends a close: a node that has no
// record of the K would run it. The expiry pass of a completed author whose
// pane is present must leave the pane, and release the stage through the fence.
func TestExpiredLadderStageReadsTheNodeRecordWithoutSendingAClose(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-expiry", true)
	f.answer = nodeLadderClosed
	f.stageBoundCompletedSuccessor(t)
	f.take()
	f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
	f.hub.expireStagedLadderSteps(t.Context())
	ops := commandOps(f.take())
	if slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose) || !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("ops=%v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the expired stage remains")
	}
	f.awaitInfo(t, "staged_expired")
}

// A replay whose pane is gone reads the K through the fence: a fenced K (the
// node closed nothing) is an author that ended independently, an unknown one
// keeps the stage with the decision, and no close is sent either way.
func TestEscalateAuthorReplayReadsTheKWithoutSendingAClose(t *testing.T) {
	for _, tc := range []struct{ fence, want, wantStage string }{
		{nodeLadderFenced, "parent_ended", ""},
		{nodeLadderUnknown, "pending", "staged"},
	} {
		t.Run(tc.fence, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-replay", true)
			f.fenceAnswer = tc.fence
			f.stageBoundCompletedSuccessor(t)
			f.paneAbsent = true
			result, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if result.Code != tc.want || slices.Contains(ops, nodeCommandLadderClose) || !slices.Contains(ops, nodeCommandLadderFence) {
				t.Fatalf("result=%+v ops=%v", result, ops)
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if (tc.wantStage == "") != (err != nil) || err == nil && stage.Status != tc.wantStage {
				t.Fatalf("stage=%+v err=%v", stage, err)
			}
		})
	}
}

func TestEscalateAuthorLadderCloseCompletedAfterHubRestart(t *testing.T) {
	for _, source := range []string{"job record", "node status"} {
		t.Run(source, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-restart", true)
			f.completeAuthorRecord(t)
			f.hub.mu.Lock()
			delete(f.hub.jobs, f.job)
			f.hub.mu.Unlock()
			if source == "job record" {
				f.jobs.mu.Lock()
				f.jobs.records[f.job]["owner_node"] = "machine-a"
				f.jobs.records[f.job]["owner_epoch"] = float64(3)
				f.jobs.mu.Unlock()
			}
			f.answer = nodeLadderClosed
			result, _ := f.escalate(t, &placedAnywhere)
			if result.Code != "" || result.Job != f.job+"-l1" || f.closeArgs.Epoch != 3 {
				t.Fatalf("the completed author must land with epoch 3, got %+v, close=%+v", result, f.closeArgs)
			}
		})
	}
}

// newDeferredCloseJournal routes fixture close commands through a real node
// journal with a fake pane. The two fixtures use different pane identities.
func newDeferredCloseJournal(t *testing.T) (*HubClient, *nodeFakeHerdr, func(string, map[string]json.RawMessage) map[string]any) {
	t.Helper()
	fake := idlePaneHerdr()
	node := ladderNode(t, fake, t.TempDir())
	reply := func(op string, command map[string]json.RawMessage) map[string]any {
		switch op {
		case nodeCommandPaneCloseStatus:
			return map[string]any{"result": nodeCloseOpStatusResult{State: nodeCloseOpNone, Attempt: closeOpAttempt}}
		case nodeCommandLadderFence, nodeCommandLadderClose:
			var args map[string]any
			if err := json.Unmarshal(command["args"], &args); err != nil {
				return map[string]any{"error": "invalid_args"}
			}
			args["job"], args["pane_id"], args["attempt"] = closeOpJob, "w1:p1", closeOpAttempt
			if op == nodeCommandLadderClose {
				args["name"], args["cwd"] = "job-a", "/work/a"
			}
			raw, _ := json.Marshal(args)
			result, code := node.runNodeCommand(t.Context(), op, raw)
			if code != "" {
				return map[string]any{"error": code}
			}
			return map[string]any{"result": result}
		}
		return nil
	}
	return node, fake, reply
}

func TestEscalateAuthorDeferredRestagesAfterFencingOldClose(t *testing.T) {
	f, clock := deferFixture(t)

	node, fake, reply := newDeferredCloseJournal(t)
	f.extraReply = reply
	f.completeAuthorRecord(t)
	f.update(func() { f.paneStatus = "working" })
	if got := f.call(t, 0); got.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", got)
	}
	f.update(func() { f.paneStatus = "" })
	f.stageCompletedSuccessor(t, true)
	next := f.job + "-l1"
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	old := stagedLadderClose(stage)

	clock.Advance(stage.Deadline.Sub(clock.Now()) + time.Second)
	f.update(func() { f.panesUnknown = true })
	f.take()
	f.hub.expireStagedLadderSteps(t.Context())
	var requestOnly bool
	for _, command := range f.take() {
		if string(command["op"]) == `"pane.ladder_close_fence"` {
			var args nodeLadderFenceArgs
			if err := json.Unmarshal(command["args"], &args); err != nil {
				t.Fatal(err)
			}
			requestOnly = args.RequestOnly && args.RequestID == old.RequestID
		}
	}
	if !requestOnly {
		t.Errorf("an unknown pane must fence only the frozen request %s", old.RequestID)
	}
	if got, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err != nil || got.Status != "staged" {
		t.Fatalf("an unknown pane must keep the stage, got %q err=%v", got.Status, err)
	}
	f.update(func() { f.panesUnknown = false; f.taskFailAfter, f.taskReads = 1, 1 })
	if got := f.call(t, 0); got.Code != deferredCode || got.Reason != "stage_expired" {
		t.Fatalf("want stage_expired after fencing, got %+v", got)
	}
	f.update(func() { f.taskFailAfter = 0 })
	f.sweep(t, &placedAnywhere)
	if got := f.call(t, 0); got.Code != "" || got.Job != next {
		t.Fatalf("the new close must land the successor, got %+v", got)
	}
	result, code := nodeRun(t, node, nodeCommandLadderClose, ladderArgs(old.RequestID))
	wantLadder(t, result, code, nodeLadderFenced, true)
	if closes := fake.called("pane", "close"); closes != 1 {
		t.Fatalf("only the new request may close the pane, got %d closes", closes)
	}
}

func TestEscalateAuthorLadderCloseRejectsContradictoryOwnership(t *testing.T) {
	for _, source := range []string{"cache", "job record", "assignment", "malformed job record"} {
		t.Run(source, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-owner-moved", true)
			f.completeAuthorRecord(t)
			f.hub.mu.Lock()
			delete(f.hub.jobs, f.job)
			if source == "cache" {
				f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 4}, Node: "machine-b"}
			}
			f.hub.mu.Unlock()
			if source == "job record" || source == "malformed job record" {
				f.jobs.mu.Lock()
				f.jobs.records[f.job]["owner_node"] = "machine-b"
				if source == "job record" {
					f.jobs.records[f.job]["owner_epoch"] = float64(4)
				}
				f.jobs.mu.Unlock()
			}
			if source == "assignment" {
				if err := f.hub.saveOwnerAssignment(hubOwnerAssignment{Job: f.job, Node: "machine-b", Epoch: 4}, false); err != nil {
					t.Fatal(err)
				}
			}
			f.answer = nodeLadderRefused
			got, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if got.Code != "pending" || slices.Contains(ops, nodeCommandPaneCloseStatus) || slices.Contains(ops, nodeCommandLadderClose) {
				t.Fatalf("contradictory ownership must stop before requesting a close binding, got %+v ops=%v", got, ops)
			}
		})
	}
}

func TestEscalateAuthorDeferredExpiryKeepsCompletedAuthorsClosedStage(t *testing.T) {
	f, clock := deferFixture(t)
	f.completeAuthorRecord(t)
	f.update(func() { f.paneStatus = "working" })
	if got := f.call(t, 0); got.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", got)
	}
	f.stageCompletedSuccessor(t, true)
	f.update(func() { f.paneStatus, f.taskFailAfter, f.taskReads = "", 1, 1 })
	clock.Advance(10 * time.Minute)
	// agents.list still sees the pane, but the fence reports that an earlier
	// close has since finished.
	f.hub.expireStagedLadderSteps(t.Context())
	next := f.job + "-l1"
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil || stage.Status != "staged" {
		t.Fatalf("closed stage must survive an unreadable binding, got %s err=%v", stage.Status, err)
	}
	f.update(func() { f.paneAbsent, f.taskFailAfter = true, 0 })
	f.sweep(t, &placedAnywhere)
	if got := f.call(t, 0); got.Code != "" || got.Job != next {
		t.Fatalf("the closed stage must land after the binding is readable, got %+v", got)
	}
}

func TestEscalateAuthorDeferredFreshAttemptWaitsForNodeUpgrade(t *testing.T) {
	f, _ := deferFixture(t)
	f.hub.mu.Lock()
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderCloseRecovery)
	f.hub.mu.Unlock()
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", first)
	}
	f.update(func() { f.closeRefusal = nodePaneQuestionOpen })
	f.update(func() { f.paneStatus = "" })
	next := f.job + "-l1"
	if got := f.call(t, 0); got.Code != deferredCode || got.Reason != "node_upgrade" || got.ExpiresAt != first.ExpiresAt {
		t.Errorf("the legacy node must defer a fresh attempt within the original window, got %+v", got)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
		t.Fatal("a legacy node must acquire no fresh stage")
	}

}

func TestEscalateAuthorDeferredExpiryWithPreviousNodeParser(t *testing.T) {
	f, clock := deferFixture(t)
	node, _, reply := newDeferredCloseJournal(t)
	legacy := true
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		if legacy && op == nodeCommandLadderFence &&
			!nodeCommandHasFields(command["args"], []string{"request_id", "job", "node", "epoch", "attempt", "pane_id"}) {
			return map[string]any{"error": "invalid_args"}
		}
		return reply(op, command)
	}
	f.hub.mu.Lock()
	delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderCloseRecovery)
	f.hub.mu.Unlock()
	f.completeAuthorRecord(t)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	if first.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", first)
	}
	next := f.job + "-l1"

	f.stageCompletedSuccessor(t, true)
	f.update(func() { f.paneStatus = "" })
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	old := stagedLadderClose(stage)
	clock.Advance(10 * time.Minute)
	f.take()
	if got := f.call(t, 0); got.Code != deferredCode || got.Reason != "node_upgrade" || got.ExpiresAt != first.ExpiresAt {
		t.Errorf("the bound stage must also retain the published deadline, got %+v", got)
	}
	clock.Advance(24 * time.Hour)
	f.hub.expireStagedLadderSteps(t.Context())
	if got := f.call(t, 0); got.Code != "pending" {
		t.Errorf("the deadline cannot settle an old parser's stage, got %+v", got)
	}
	if ops := commandOps(f.take()); slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("an old node must receive no fence even after the deadline, got %v", ops)
	}

	f.update(func() { legacy = false })
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderCloseRecovery] = true
	f.hub.mu.Unlock()
	if got := f.call(t, 0); got.Code != deferredExpiredCode {
		t.Fatalf("the upgraded node must safely settle the expired step, got %+v", got)
	}
	request := f.request()
	request.PR = "mgh3326/panewire#78"
	got := f.runDeferCall(t, &placedAnywhere, func(ctx context.Context) (hubEscalateAuthorResult, error) {
		return f.hub.escalateAuthor(ctx, request)
	})
	if got.Code != "" || got.Job != next {
		t.Fatalf("the later PR must still land against the same pane, got %+v", got)
	}
	result, code := nodeRun(t, node, nodeCommandLadderClose, ladderArgs(old.RequestID))
	wantLadder(t, result, code, nodeLadderFenced, true)
}

func TestEscalateAuthorLadderCloseFencesFrozenBindingAfterOwnershipMoves(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-frozen-owner-moved", true)
	f.stageBoundCompletedSuccessor(t)
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	f.hub.now = func() time.Time { return stage.Created }
	f.hub.mu.Lock()
	f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 4}, Node: "machine-b"}
	f.hub.mu.Unlock()
	f.answer = nodeLadderRefused
	_, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if slices.Contains(ops, nodeCommandLadderClose) || !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("a frozen binding on the former node must be fenced without closing, got %v", ops)
	}
}

type ladderOwnershipReadFault struct {
	fleet.JobStore
	next atomic.Bool
	err  error
}

func (s *ladderOwnershipReadFault) Get(ctx context.Context, job string) (map[string]any, error) {
	if s.next.Swap(false) {
		return nil, s.err
	}
	return s.JobStore.Get(ctx, job)
}

func TestEscalateAuthorLadderCloseKeepsBindingWhenOwnershipReadIsUnavailable(t *testing.T) {
	for _, mode := range []string{"direct", "owed"} {
		for _, fault := range []struct {
			name string
			err  error
		}{
			{"read failure", errors.New("temporary job read failure")},
			{"missing record", fleet.ErrJobNotFound},
		} {
			t.Run(mode+"/"+fault.name, func(t *testing.T) {
				f := newLadderCloseFixture(t, "pw-task-owner-unavailable", true)
				if mode == "owed" {
					f.update(func() { f.paneStatus = "working" })
					if got := f.call(t, 0); got.Code != deferredCode {
						t.Fatalf("setup: want a deferred step, got %+v", got)
					}
					f.update(func() { f.paneStatus = "" })
				}
				f.stageBoundCompletedSuccessor(t)
				next := f.job + "-l1"
				stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
				if err != nil {
					t.Fatal(err)
				}
				f.hub.now = func() time.Time { return stage.Created }
				store := &ladderOwnershipReadFault{JobStore: f.jobs, err: fault.err}
				newApp := f.hub.spawnNewApp
				f.hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
					app, err := newApp(out, errout)
					if err == nil {
						app.JobStore = store
					}
					return app, err
				}
				reply := f.extraReply
				f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
					if op == nodeCommandPaneCapture {
						store.next.Store(true)
					}
					return reply(op, command)
				}
				got, commands := f.escalate(t, nil)
				ops := commandOps(commands)
				if got.Code != "pending" || slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandLadderFence) {
					t.Fatalf("unavailable ownership must leave the stage pending without close or fence, got %+v ops=%v", got, ops)
				}
				kept, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
				if err != nil || kept.Status != "staged" || *stagedLadderClose(kept) != *stagedLadderClose(stage) {
					t.Fatalf("the frozen close must survive the unavailable read, got %+v err=%v", kept, err)
				}
				f.extraReply = reply
				f.answer = nodeLadderClosed
				if got, _ := f.escalate(t, &placedAnywhere); got.Code != "" || got.Job != next {
					t.Fatalf("the original stage must land after ownership is readable, got %+v", got)
				}
			})
		}
	}
}
