package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The hub half of the ladder close (hk 5865, step 3 of the hk 5676 split;
// docs/escalate-author.md). A node that advertises ladder_close_v1 closes the
// author's pane with pane.ladder_close under a K the staged row froze before
// anything was sent; any other node keeps pane.close plus the close marker.
//
// Every caller (the handler, the replay of a lost author's step, the expiry
// pass and a cancellation) reads the node's verdict through the one reconciler
// below (hk 5866, step 4).

// ladderVerdict is the node's answer to a ladder close. answered is false when
// no readable answer arrived.
type ladderVerdict struct {
	state, reason string
	answered      bool
	// scope names what a fenced verdict settled: the request id or the K.
	// Only a request tombstone may be restaged (hk 7934).
	scope string
}

// stagedLadderClose is the stage's frozen close binding, nil when it has none.
func stagedLadderClose(stage hubSpawnTask) *fleet.LadderCloseBinding {
	if stage.Request.LadderStep == nil {
		return nil
	}
	return stage.Request.LadderStep.Close
}

// ladderCloseCandidate is the binding a stage with none takes: nil when the
// node does not advertise ladder_close_v1, the durable owner is not proven, or
// K cannot be built now; nothing has been sent and the step retries.
//
// An owed step's first dispatch needs both extensions (hk 7934): without the
// deadline and the request-scoped fence the hub binds nothing, sends no acting
// frame and keeps the existing pending and unbound-expiry paths.
func (h *HubServer) ladderCloseCandidate(ctx context.Context, holder hubSpawnTask, name string, row nodeAgentRow, record map[string]any, deferral *ladderDeferral) *fleet.LadderCloseBinding {
	machine := spawnHolderHost(holder)
	if !h.nodeHasCapability(machine, hubCapabilityLadderClose) {
		return nil
	}
	if deferral != nil && !h.ladderOwedCapable(machine) {
		return nil
	}
	epoch, ok := h.ladderCloseOwner(ctx, holder.Job, machine, record)
	if !ok {
		return nil
	}
	statusID, idErr := fleet.NewRequestID()
	requestID, requestErr := fleet.NewRequestID()
	var status nodeCloseOpStatusResult
	if idErr != nil || requestErr != nil || !h.nodeCall(ctx, machine, nodeCommandPaneCloseStatus, nodeCloseOpRefArgs{RequestID: statusID, Job: holder.Job}, spawnHeldPaneActWait, &status) {
		return nil
	}
	bound := &fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1, RequestID: requestID, Node: machine, Epoch: epoch, Attempt: status.Attempt,
		Pane: row.PaneID, Name: name, AgentStatus: row.AgentStatus, Cwd: row.Cwd, AllowUnnamed: row.Name == ""}
	if deferral != nil {
		cutoff := deferral.deadline().UnixMilli()
		bound.ActBeforeMS = &cutoff
		bound.RequestOnly = true
	}
	if !validNodeLadderCloseArgs(ladderCloseArgs(holder.Job, *bound)) {
		return nil
	}
	return bound
}

// ladderDeadlinesPassed samples the owed step's two deadlines: the original
// window's end and the stage's admission window. It is false for a non-owed
// step, whose first close is not time bounded here.
func (h *HubServer) ladderDeadlinesPassed(stage hubSpawnTask, deferral *ladderDeferral) bool {
	if deferral == nil {
		return false
	}
	now := h.now()
	return !now.Before(deferral.deadline()) || !now.Before(stage.Deadline)
}

// ladderOwedCapable reports whether the machine's current connection has the
// base close and both extensions a new owed first dispatch needs (hk 7934).
func (h *HubServer) ladderOwedCapable(machine string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	record := h.nodes[machine]
	return record != nil && record.agent != nil && record.capabilities[hubCapabilityLadderClose] &&
		record.capabilities[hubCapabilityLadderDeadline] && record.capabilities[hubCapabilityLadderRecovery] &&
		record.capabilities[hubCapabilityLadderFenceScope]
}

// ladderCloseOwner proves the durable owner a first ladder close may act for
// (hk 7934). A fresh positive HK owner is the only source of the epoch. A
// saved assignment must agree when one exists; for an eligible completed
// author a matching ended assignment is the corroboration the hub writes on
// completion, while a live author's ended assignment vetoes. A receipt, the
// active-job cache alone, a missing or partial owner, an unresolved transfer
// intent and any read error authorise nothing, so the step stays pending.
func (h *HubServer) ladderCloseOwner(ctx context.Context, jobID, machine string, record map[string]any) (uint64, bool) {
	owner, supported, err := fleet.JobOwnerFromRecord(record)
	if err != nil || !supported || owner.Node == "" || owner.Epoch == 0 || owner.Node != machine {
		return 0, false
	}
	epoch := owner.Epoch
	completed := escalateAuthorStr(record, "state") == "completed"
	pending, err := h.hasPendingOwnerTransfer(jobID)
	if err != nil || pending {
		return 0, false
	}
	assignment, held, err := h.ownerAssignment(jobID)
	if err != nil {
		return 0, false
	}
	if held {
		if assignment.Epoch != epoch || assignment.Node != machine {
			return 0, false
		}
		if assignment.Ended && !completed {
			return 0, false
		}
	}
	// The cache never supplies the epoch; when it knows the job it must agree
	// with the durable proof, and a reassignment in progress vetoes the bind.
	// Copy the fields under the lock: discovery calls this without the job
	// action lock, while reassignment mutates them under h.mu.
	h.mu.Lock()
	var known bool
	var cachedNode string
	var cachedEpoch uint64
	var reassigning bool
	if job := h.jobs[jobID]; job != nil {
		known, cachedNode, cachedEpoch, reassigning = true, job.Node, job.Epoch, job.Reassigning
	}
	h.mu.Unlock()
	if known && (reassigning || cachedNode != machine || cachedEpoch != epoch) {
		return 0, false
	}
	return epoch, true
}

func ladderCloseArgs(job string, b fleet.LadderCloseBinding) nodeLadderCloseArgs {
	return nodeLadderCloseArgs{RequestID: b.RequestID, Job: job, Node: b.Node, Epoch: b.Epoch, Attempt: b.Attempt, PaneID: b.Pane,
		Name: b.Name, AgentStatus: b.AgentStatus, Cwd: b.Cwd, AllowUnnamed: b.AllowUnnamed, ActBeforeMS: b.ActBeforeMS}
}

// askLadderClose sends pane.ladder_close with the frozen K. The node answers a
// repeat from its durable record, so every caller may ask again.
func (h *HubServer) askLadderClose(ctx context.Context, job string, b fleet.LadderCloseBinding) ladderVerdict {
	var result nodeLadderCloseResult
	if !h.nodeCall(ctx, b.Node, nodeCommandLadderClose, ladderCloseArgs(job, b), spawnHeldPaneActWait, &result) || !validNodeLadderCloseResult(result) {
		return ladderVerdict{}
	}
	return ladderVerdict{state: result.State, reason: result.Reason, answered: true, scope: result.Scope}
}

// askLadderCloseBefore sends pane.ladder_close under the binding's frozen
// cutoff (hk 7934). A binding without one keeps the ordinary send. No readable
// answer, or a frame the deadline admission refused, comes back
// ladderDispatchUnanswered: the caller must settle the committed binding
// through its nonacting fence instead of inferring a verdict from the send.
func (h *HubServer) askLadderCloseBefore(ctx context.Context, job string, b fleet.LadderCloseBinding) (ladderVerdict, ladderDispatch) {
	if b.ActBeforeMS == nil {
		return h.askLadderClose(ctx, job, b), ladderDispatchVerdict
	}
	raw, err := json.Marshal(ladderCloseArgs(job, b))
	if err != nil {
		return ladderVerdict{}, ladderDispatchRetry
	}
	if h.ladderBeforeSend != nil {
		h.ladderBeforeSend()
	}
	// Bound admission and the reply wait with the acting command budget: the
	// caller may hold ladderMu on a shutdown-scoped context, and a connected
	// node that never answers must not stop every later ladder step. An
	// admitted frame still writes under its own dead-peer budget.
	waitCtx, cancel := context.WithTimeout(ctx, spawnHeldPaneActWait)
	defer cancel()
	pending, id, state, sent := h.sendNodeCommandActBeforeWhere(waitCtx, b.Node, nodeCommandLadderClose, raw, *b.ActBeforeMS, func() bool {
		record := h.nodes[b.Node]
		return record != nil && record.agent != nil && record.capabilities[hubCapabilityLadderClose] &&
			record.capabilities[hubCapabilityLadderDeadline] && record.capabilities[hubCapabilityLadderRecovery] &&
			record.capabilities[hubCapabilityLadderFenceScope]
	})
	if !sent {
		if state == hubNodeCommandInvalidArgs {
			return ladderVerdict{}, ladderDispatchRetry
		}
		return ladderVerdict{}, ladderDispatchUnanswered
	}
	defer h.forgetNodeCommand(id)
	select {
	case reply := <-pending.done:
		var result nodeLadderCloseResult
		if reply.Error != "" || json.Unmarshal(reply.Result, &result) != nil || !validNodeLadderCloseResult(result) {
			return ladderVerdict{}, ladderDispatchUnanswered
		}
		return ladderVerdict{state: result.State, reason: result.Reason, answered: true, scope: result.Scope}, ladderDispatchVerdict
	case <-waitCtx.Done():
		// An admitted frame keeps writing after the caller's deadline
		// (hub_writer.go), so this may already have closed the pane.
		return ladderVerdict{}, ladderDispatchUnanswered
	}
}

type ladderDispatch int

const (
	ladderDispatchVerdict ladderDispatch = iota
	ladderDispatchRetry
	ladderDispatchExpired
	// ladderDispatchUnanswered means the binding is committed and an acting
	// frame may exist with no readable verdict. Recovery reads it through the
	// binding's fence; it never captures or sends another acting close.
	ladderDispatchUnanswered
)

// closeStepLadder saves the screen, commits the binding at the first-bind
// boundary, and sends the close. Capture and the node status read stay outside
// the job lock; the store commit, the owner reread and the deadline sample run
// inside it. An owed stage's first binding is saved only while its deadlines
// allow it, and it carries the original cutoff and the negotiated fence mode.
func (h *HubServer) closeStepLadder(ctx context.Context, holder hubSpawnTask, name string, row nodeAgentRow, stage hubSpawnTask, candidate fleet.LadderCloseBinding, deferral *ladderDeferral) (hubSpawnTask, ladderVerdict, ladderDispatch) {
	captured := h.captureHeldPane(ctx, candidate.Node, name, row)
	if h.ladderAfterCapture != nil {
		h.ladderAfterCapture()
	}
	if !captured {
		// The base sampled the unbound deadline after the capture: a capture
		// that fails past the cutoff must not become a final refusal.
		if h.ladderDeadlinesPassed(stage, deferral) {
			return stage, ladderVerdict{}, ladderDispatchExpired
		}
		return stage, ladderVerdict{state: nodeLadderRefused, reason: "capture_failed", answered: true}, ladderDispatchVerdict
	}
	stored, dispatch := h.commitLadderClose(ctx, holder, stage, candidate, deferral)
	if dispatch != ladderDispatchVerdict {
		return stage, ladderVerdict{}, dispatch
	}
	if h.ladderAfterBind != nil {
		h.ladderAfterBind()
	}
	bound, err := h.inbox.store.spawnTask(ctx, stage.Request.RequestID)
	if err != nil || stagedLadderClose(bound) == nil {
		return stage, ladderVerdict{}, ladderDispatchRetry
	}
	// The first binding wins. A binding another invocation committed is not
	// this invocation's fresh one: recover it, never send an acting close.
	if stored.RequestID != candidate.RequestID {
		return bound, ladderVerdict{}, ladderDispatchUnanswered
	}
	verdict, dispatch := h.askLadderCloseBefore(ctx, holder.Job, stored)
	return bound, verdict, dispatch
}

// commitLadderClose is the first-bind boundary (hk 7934): under the same
// per-job lock reassignment admission takes, it rereads the durable owner and
// the transfer state, refuses while another close action owns the job,
// rechecks the owed deadlines, and commits the binding before any dispatch.
// The lock ends here: the row, not the in-memory lock, protects the operation
// across timeouts and restarts, and the caller's end and activation code can
// take the lock again.
func (h *HubServer) commitLadderClose(ctx context.Context, holder hubSpawnTask, stage hubSpawnTask, candidate fleet.LadderCloseBinding, deferral *ladderDeferral) (fleet.LadderCloseBinding, ladderDispatch) {
	if h.ladderBeforeBind != nil {
		h.ladderBeforeBind()
	}
	unlock, err := h.poolActionLocks.lock(ctx, holder.Job)
	if err != nil {
		return fleet.LadderCloseBinding{}, ladderDispatchRetry
	}
	defer unlock()
	record, exists, err := h.readJobRecord(ctx, holder.Job)
	if err != nil || !exists {
		return fleet.LadderCloseBinding{}, ladderDispatchRetry
	}
	machine := spawnHolderHost(holder)
	if deferral != nil && !h.ladderOwedCapable(machine) {
		// A downgrade during capture keeps the unbound expiry path: no bind.
		return fleet.LadderCloseBinding{}, ladderDispatchRetry
	}
	epoch, ok := h.ladderCloseOwner(ctx, holder.Job, machine, record)
	if !ok || epoch != candidate.Epoch {
		return fleet.LadderCloseBinding{}, ladderDispatchRetry
	}
	if h.inbox != nil {
		if id, err := h.inbox.store.poolActionOwns(ctx, holder.Job); err != nil || id != "" {
			return fleet.LadderCloseBinding{}, ladderDispatchRetry
		}
	}
	expired := func() bool { return h.ladderDeadlinesPassed(stage, deferral) }
	if expired() {
		return fleet.LadderCloseBinding{}, ladderDispatchExpired
	}
	stored, err := h.inbox.store.bindStagedCloseBeforeExpiry(ctx, stage.Request.RequestID, candidate, expired)
	if errors.Is(err, errStagedCloseExpired) {
		return fleet.LadderCloseBinding{}, ladderDispatchExpired
	}
	if err != nil || stored.Protocol != fleet.LadderCloseProtocolV1 {
		return fleet.LadderCloseBinding{}, ladderDispatchRetry
	}
	return stored, ladderDispatchVerdict
}

// unresolved reports a verdict that does not say the pane is closed or kept.
func (v ladderVerdict) unresolved() bool {
	return !v.answered || v.state == nodeLadderUnknown || v.state == nodeLadderClosing
}

// escalateAuthorUnresolved keeps the stage and tells the owner once: the
// event id is the one the expiry pass files, so both paths share one event.
func (h *HubServer) escalateAuthorUnresolved(ctx context.Context, id *fleet.LadderStepIdentity, owner string) {
	text := fmt.Sprintf("[panewire] ESC | authorless?: ladder step %s (round %d, %s): the pane close was asked for and its outcome is unresolved; the staged successor is kept. Decide whether %s still has an author.", id.Parent, id.Round, id.PR, id.PR)
	h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: fmt.Sprintf("ladder-step:%s:%d:unresolved:esc", id.Parent, id.Round), JobID: id.Parent, OwnerLane: owner, NotifyType: "decision", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1}, nil)
}

// fenceLadderClose asks the node to fence the stage's K: it answers the record
// that exists (closed, gone, unknown) and otherwise writes a tombstone, so a
// close for this K never runs afterwards. It is the one read of a K that sends
// no close.
func (h *HubServer) fenceLadderClose(ctx context.Context, stage hubSpawnTask, bound fleet.LadderCloseBinding) ladderVerdict {
	fence := nodeLadderFenceArgs{RequestID: bound.RequestID, Job: stage.Request.LadderStep.Parent, Node: bound.Node, Epoch: bound.Epoch, Attempt: bound.Attempt, PaneID: bound.Pane}
	var result nodeLadderCloseResult
	if !h.nodeCall(ctx, bound.Node, nodeCommandLadderFence, fence, spawnHeldPaneActWait, &result) || !validNodeLadderCloseResult(result) {
		return ladderVerdict{}
	}
	return ladderVerdict{state: result.State, reason: result.Reason, answered: true, scope: result.Scope}
}

// ladderFenceDispatch is what a request-scoped fence dispatch established.
// selected is false only when no frame could be written (no capable
// connection). resolved is true when a readable node verdict arrived;
// selected without resolved is an admitted but unanswered frame, which may
// already have durably fenced the request and must stay unresolved.
type ladderFenceDispatch struct {
	selected bool
	resolved bool
}

// fenceLadderCloseRequest is the request-scoped fence (hk 7875): it fences just
// the bound request, so a close for another request id of the same K still
// acts. It is dark; no production caller selects it yet. The extension is sent
// only on the exact connection that advertised ladder_close_recovery_v1, so an
// old or reconnected agent never receives request_only.
func (h *HubServer) fenceLadderCloseRequest(ctx context.Context, job string, bound fleet.LadderCloseBinding) (verdict ladderVerdict, dispatch ladderFenceDispatch) {
	requestOnly := true
	fence := nodeLadderFenceArgs{RequestID: bound.RequestID, Job: job, Node: bound.Node, Epoch: bound.Epoch, Attempt: bound.Attempt, PaneID: bound.Pane, RequestOnly: &requestOnly}
	// The same acting budget bounds admission and the reply: an admitted fence
	// still writes, and a silent node never holds ladderMu forever.
	waitCtx, cancel := context.WithTimeout(ctx, spawnHeldPaneActWait)
	defer cancel()
	pending, id, _, sent, admitted := h.sendNodeCommandLadderFence(waitCtx, bound.Node, fence)
	if !sent && !admitted {
		return ladderVerdict{}, ladderFenceDispatch{}
	}
	defer h.forgetNodeCommand(id)
	dispatch = ladderFenceDispatch{selected: true}
	select {
	case reply := <-pending.done:
		var result nodeLadderCloseResult
		if reply.Error != "" || json.Unmarshal(reply.Result, &result) != nil || !validNodeLadderCloseResult(result) {
			return ladderVerdict{}, dispatch
		}
		dispatch.resolved = true
		return ladderVerdict{state: result.State, reason: result.Reason, answered: true, scope: result.Scope}, dispatch
	case <-waitCtx.Done():
		// An admitted frame keeps writing after the caller's deadline
		// (hub_writer.go), so this is possibly delivered, not unsupported.
		return ladderVerdict{}, dispatch
	}
}

// sendNodeCommandLadderFence sends the request-scoped fence, selected under the
// same lock that picks the connection: the capability is read from the exact
// agent the frame would go to. A node without it gets nothing (the caller must
// not fall back to a K-wide fence on this path). admitted is true once the
// writer took the frame, even when the caller's deadline then expired.
func (h *HubServer) sendNodeCommandLadderFence(ctx context.Context, machine string, args nodeLadderFenceArgs) (pending *hubNodeCommandPending, requestID, state string, sent, admitted bool) {
	raw, err := json.Marshal(args)
	if err != nil {
		return nil, "", hubNodeCommandInvalidArgs, false, false
	}
	return h.sendNodeCommandWhereAdmitted(ctx, machine, nodeCommandLadderFence, raw, func() bool {
		record := h.nodes[machine]
		return record != nil && record.agent != nil && record.capabilities[hubCapabilityLadderRecovery]
	})
}

// stagedCloseVerdict reads what the step's close did to the predecessor's pane.
// A ladder stage reads the node's record through the fence, never through
// pane.ladder_close, which would run a close the node has no record of: a
// fenced K means nothing was or will be closed. A stage persisted with the
// legacy marker protocol is ambiguous: nothing closed it on this hub (hk 5867).
func (h *HubServer) stagedCloseVerdict(ctx context.Context, stage hubSpawnTask) (ladderVerdict, error) {
	if h.ladderBeforeFence != nil {
		h.ladderBeforeFence()
	}
	bound := stagedLadderClose(stage)
	if bound != nil && bound.Protocol == fleet.LadderCloseProtocolV1 {
		if bound.RequestOnly {
			// A scoped binding is read through its request tombstone only. A
			// node that can no longer answer it keeps the stage unresolved; a
			// K-wide tombstone here would prevent the same-K restage.
			verdict, dispatch := h.fenceLadderCloseRequest(ctx, stage.Request.LadderStep.Parent, *bound)
			if !dispatch.selected {
				return ladderVerdict{}, nil
			}
			return verdict, nil
		}
		return h.fenceLadderClose(ctx, stage, *bound), nil
	}
	if bound != nil && bound.Protocol == fleet.LadderCloseProtocolMarker {
		return ladderVerdict{state: nodeLadderUnknown, answered: true}, nil
	}
	return ladderVerdict{state: nodeLadderRefused, answered: true}, nil
}

// ladderAction is what the reconciler decided for a staged step.
type ladderAction int

const (
	// ladderKeep: the outcome is ambiguous (unknown, closing or no readable
	// answer). The stage stays and the owner has one decision event.
	ladderKeep ladderAction = iota
	// ladderRelease: nothing closed, the predecessor ended on its own, or the
	// caller cancels. The stage is released.
	ladderRelease
	// ladderActivate: the pane is closed. The caller marks a live predecessor
	// lost and activates the stage if the task still names the job.
	ladderActivate
)

// decideLadder is the table (docs/escalate-author.md):
//
//	unknown, closing, no answer  keep the stage, one decision event
//	closed                       activate, marking a live predecessor lost
//	gone                         activate a live predecessor, release a completed one
//	refused, fenced              release
//
// cancel is a reason the caller wants the stage gone (the task moved or closed,
// the stage expired, the pane is busy). It never overrides an ambiguous
// verdict: a close that may have run is never released on a guess.
func decideLadder(v ladderVerdict, predecessorLive, cancel bool) ladderAction {
	switch {
	case v.unresolved():
		return ladderKeep
	case cancel:
		return ladderRelease
	case v.state == nodeLadderClosed, v.state == nodeLadderGone && predecessorLive:
		return ladderActivate
	}
	return ladderRelease
}

// ladderStageCall is one reconciliation. verdict is the node's answer when the
// caller already holds it (the close the handler just sent); nil reads it from
// the node's record without sending a close.
type ladderStageCall struct {
	stage           hubSpawnTask
	verdict         *ladderVerdict
	predecessorLive bool
	cancel          bool
}

// reconcileLadderStage is the one place a staged step's close verdict becomes an
// action, for the handler, the replay, the expiry pass and every cancellation.
// An ambiguous verdict files the one decision event here; the caller applies a
// release or an activation.
func (h *HubServer) reconcileLadderStage(ctx context.Context, c ladderStageCall) (ladderAction, error) {
	var verdict ladderVerdict
	switch bound := stagedLadderClose(c.stage); {
	case c.verdict != nil:
		verdict = *c.verdict
	case c.cancel && bound == nil:
		// No close was sent to a node: there is nothing to read.
		return ladderRelease, nil
	default:
		var err error
		if verdict, err = h.stagedCloseVerdict(ctx, c.stage); err != nil {
			return ladderKeep, err
		}
	}
	action := decideLadder(verdict, c.predecessorLive, c.cancel)
	if action == ladderKeep {
		h.escalateAuthorUnresolved(ctx, c.stage.Request.LadderStep, c.stage.Owner)
	}
	return action, nil
}

// ladderStageKept is the answer of a step whose stage the reconciler kept.
var ladderStageKept = hubEscalateAuthorResult{Code: "pending", Reason: "the pane close outcome is unresolved; the stage is kept"}

// withdrawStage cancels a stage: a stage whose close was sent to a capable node
// is read through the fence first (which also fences an absent K), so a close
// delayed past the release never runs. kept reports an ambiguous K: the stage
// stays, the owner has its decision event, and the caller answers pending.
// previousID is the holder whose role is restored, or "" for a discard.
func (h *HubServer) withdrawStage(ctx context.Context, id, previousID, roleKey string) (kept bool, err error) {
	stage, err := h.inbox.store.spawnTask(ctx, id)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return false, err
	}
	if err == nil {
		action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: stage, cancel: true})
		if err != nil || action == ladderKeep {
			return err == nil, err
		}
	}
	return false, h.releaseStagedRow(ctx, id, previousID, roleKey)
}

// withdrawStageResult is withdrawStage for a handler step: stop is true when the
// step must answer now, with the kept stage's pending result or the error.
func (h *HubServer) withdrawStageResult(ctx context.Context, id, previousID, roleKey string) (result hubEscalateAuthorResult, stop bool, err error) {
	kept, err := h.withdrawStage(ctx, id, previousID, roleKey)
	if kept {
		return ladderStageKept, true, nil
	}
	return hubEscalateAuthorResult{}, err != nil, err
}

// releaseStagedRow is the store release without a fence: for a stage whose
// close was never sent, or whose node answered that nothing closed.
func (h *HubServer) releaseStagedRow(ctx context.Context, id, previousID, roleKey string) error {
	return h.releaseStagedRowNoting(ctx, id, previousID, roleKey, nil)
}

// releaseStagedRowNoting is releaseStagedRow with a note committed in the same
// transaction as the release, so the note exists exactly when the release does.
// Every release goes through here, so the quota_ladder exit is noted here too.
func (h *HubServer) releaseStagedRowNoting(ctx context.Context, id, previousID, roleKey string, note stagedNote) error {
	stage, readErr := h.inbox.store.spawnTask(ctx, id)
	var err error
	if previousID == "" {
		err = h.inbox.store.discardStagedSpawnNoting(ctx, id, roleKey, note)
	} else {
		err = h.inbox.store.cancelStagedSpawnNoting(ctx, id, previousID, roleKey, note)
	}
	if err == nil && readErr == nil {
		h.noteStagedExit(stage)
	}
	return err
}

// activateStagedRow moves a staged step to accepted, the handoff every
// activation path makes, and notes its exit like a release does.
func (h *HubServer) activateStagedRow(ctx context.Context, id string, deadlineSeconds int) error {
	stage, readErr := h.inbox.store.spawnTask(ctx, id)
	err := h.inbox.store.activateStagedSpawn(ctx, id, h.now().UTC(), deadlineSeconds)
	if err == nil && readErr == nil {
		h.noteStagedExit(stage)
	}
	return err
}

// noteStagedExit is the quota_ladder exit edge of a staged step, whichever path
// took it out of staged (activation, withdrawal, release or supersession). The
// expiry pass makes a step made once its deadline has passed, and notes done only
// on the branches it settles itself, so a stale step settled by any other path
// would stay made-not-done and the alarm would fire for work that is not stuck.
// A step that leaves before its deadline never went stale and is not counted: a
// normal handoff adds neither made nor done, so it cannot dilute the done ratio
// of the stuck steps the alarm watches. Every caller holds ladderMu, which the
// expiry pass takes too, so a step cannot go stale between the pass's read and
// its exit. Docs: docs/loops.md (quota_ladder).
func (h *HubServer) noteStagedExit(stage hubSpawnTask) {
	if stage.Deadline.UnixMilli() >= h.now().UnixMilli() {
		return
	}
	id := stage.Request.RequestID
	h.loopNoteMade(loopQuotaLadder, id)
	h.loopNoteDone(loopQuotaLadder, id)
}
