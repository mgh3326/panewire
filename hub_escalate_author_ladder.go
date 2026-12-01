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
}

// stagedLadderClose is the stage's frozen close binding, nil when it has none.
func stagedLadderClose(stage hubSpawnTask) *fleet.LadderCloseBinding {
	if stage.Request.LadderStep == nil {
		return nil
	}
	return stage.Request.LadderStep.Close
}

// ladderCloseCandidate is the binding a stage with none takes: nil when the node
// does not advertise ladder_close_v1 (or K cannot be built now); nothing has
// been sent and the step retries.
func (h *HubServer) ladderCloseCandidate(ctx context.Context, holder hubSpawnTask, name string, row nodeAgentRow, record map[string]any) *fleet.LadderCloseBinding {
	machine := spawnHolderHost(holder)
	if !h.nodeHasCapability(machine, hubCapabilityLadderClose) {
		return nil
	}
	epoch, ok := h.ladderCloseOwner(holder.Job, machine, record)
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
	if !validNodeLadderCloseArgs(ladderCloseArgs(holder.Job, *bound)) {
		return nil
	}
	return bound
}

// ladderCloseOwner proves the durable owner a first ladder close may act for
// (hk 7934). A fresh positive HK owner is the only source of the epoch. A
// saved assignment must agree when one exists; for an eligible completed
// author a matching ended assignment is the corroboration the hub writes on
// completion, while a live author's ended assignment vetoes. A receipt, the
// active-job cache alone, a missing or partial owner, an unresolved transfer
// intent and any read error authorise nothing, so the step stays pending.
func (h *HubServer) ladderCloseOwner(jobID, machine string, record map[string]any) (uint64, bool) {
	owner, supported, err := fleet.JobOwnerFromRecord(record)
	if err != nil || !supported || owner.Node == "" || owner.Epoch == 0 || owner.Node != machine {
		return 0, false
	}
	epoch := owner.Epoch
	state := escalateAuthorStr(record, "state")
	if state != "claimed" && state != "spawned" && state != "completed" {
		return 0, false
	}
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
		if assignment.Ended && state != "completed" {
			return 0, false
		}
	}
	// The cache can veto the durable proof. Read it under h.mu because
	// candidate discovery runs outside the job action lock.
	h.mu.Lock()
	defer h.mu.Unlock()
	if job := h.jobs[jobID]; job != nil && (job.Reassigning || job.Node != machine || job.Epoch != epoch) {
		return 0, false
	}
	return epoch, true
}

func ladderCloseArgs(job string, b fleet.LadderCloseBinding) nodeLadderCloseArgs {
	return nodeLadderCloseArgs{RequestID: b.RequestID, Job: job, Node: b.Node, Epoch: b.Epoch, Attempt: b.Attempt, PaneID: b.Pane,
		Name: b.Name, AgentStatus: b.AgentStatus, Cwd: b.Cwd, AllowUnnamed: b.AllowUnnamed}
}

// askLadderClose sends the first acting frame on a connection that advertises
// the base protocol. Selection and capability validation share h.mu.
func (h *HubServer) askLadderClose(ctx context.Context, job string, b fleet.LadderCloseBinding) ladderVerdict {
	var result nodeLadderCloseResult
	if !h.nodeCallWhere(ctx, b.Node, nodeCommandLadderClose, ladderCloseArgs(job, b), spawnHeldPaneActWait, &result, func() bool {
		return h.ladderCloseCapableLocked(b.Node)
	}) || !validNodeLadderCloseResult(result) {
		return ladderVerdict{}
	}
	return ladderVerdict{state: result.State, reason: result.Reason, answered: true}
}

func (h *HubServer) ladderCloseCapableLocked(machine string) bool {
	record := h.nodes[machine]
	return record != nil && record.agent != nil && record.capabilities[hubCapabilityLadderClose]
}

// closeStepLadder captures outside the job lock. Only the invocation whose
// commit installed the binding can send; a competing or ambiguous commit
// leaves the stored binding for a later nonacting fence.
func (h *HubServer) closeStepLadder(ctx context.Context, holder hubSpawnTask, name string, row nodeAgentRow, stage hubSpawnTask, candidate fleet.LadderCloseBinding) (verdict ladderVerdict, retry bool) {
	if !h.captureHeldPane(ctx, candidate.Node, name, row) {
		return ladderVerdict{state: nodeLadderRefused, reason: "capture_failed", answered: true}, false
	}
	if h.ladderAfterCapture != nil {
		h.ladderAfterCapture()
	}
	stored, err := h.commitLadderClose(ctx, holder, stage, candidate)
	if err != nil || stored.Protocol != fleet.LadderCloseProtocolV1 || stored.RequestID != candidate.RequestID {
		return ladderVerdict{}, true
	}
	if h.ladderAfterBind != nil {
		h.ladderAfterBind()
	}
	return h.askLadderClose(ctx, holder.Job, stored), false
}

var errLadderCloseAdmission = errors.New("ladder close admission changed before binding")

// commitLadderClose shares the job action lock with reassignment. Once the
// binding is committed, the durable row takes over the interlock so callers
// can end the predecessor and activate the successor without the job lock.
func (h *HubServer) commitLadderClose(ctx context.Context, holder hubSpawnTask, stage hubSpawnTask, candidate fleet.LadderCloseBinding) (fleet.LadderCloseBinding, error) {
	unlock, err := h.poolActionLocks.lock(ctx, holder.Job)
	if err != nil {
		return fleet.LadderCloseBinding{}, err
	}
	defer unlock()

	record, exists, err := h.readJobRecord(ctx, holder.Job)
	if err != nil || !exists {
		return fleet.LadderCloseBinding{}, errLadderCloseAdmission
	}
	epoch, ok := h.ladderCloseOwner(holder.Job, spawnHolderHost(holder), record)
	if !ok || epoch != candidate.Epoch || candidate.Node != spawnHolderHost(holder) || !h.nodeHasCapability(candidate.Node, hubCapabilityLadderClose) {
		return fleet.LadderCloseBinding{}, errLadderCloseAdmission
	}
	if id, err := h.inbox.store.poolActionOwns(ctx, holder.Job); err != nil || id != "" {
		return fleet.LadderCloseBinding{}, errLadderCloseAdmission
	}
	return h.inbox.store.bindStagedCloseBeforeExpiry(ctx, stage.Request.RequestID, candidate, nil)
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
	if !h.nodeCallWhere(ctx, bound.Node, nodeCommandLadderFence, fence, spawnHeldPaneActWait, &result, func() bool {
		return h.ladderCloseCapableLocked(bound.Node)
	}) || !validNodeLadderCloseResult(result) {
		return ladderVerdict{}
	}
	return ladderVerdict{state: result.State, reason: result.Reason, answered: true}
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
	pending, id, _, sent, admitted := h.sendNodeCommandLadderFence(ctx, bound.Node, fence)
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
		return ladderVerdict{state: result.State, reason: result.Reason, answered: true}, dispatch
	case <-ctx.Done():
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
	bound := stagedLadderClose(stage)
	if bound != nil && bound.Protocol == fleet.LadderCloseProtocolV1 {
		return h.fenceLadderClose(ctx, stage, *bound), nil
	}
	if bound != nil {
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
	if err == nil && stagedLadderClose(stage) != nil {
		verdict, err := h.stagedCloseVerdict(ctx, stage)
		if err != nil {
			return false, err
		}
		if verdict.unresolved() {
			h.escalateAuthorUnresolved(ctx, stage.Request.LadderStep, stage.Owner)
			return true, nil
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

// releaseBoundLadderRole applies the same hub completion guard as manual
// release. The completion check and role write share h.mu.
func (h *HubServer) releaseBoundLadderRole(ctx context.Context, stage, holder hubSpawnTask, roleKey string, live bool) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	previousID := ""
	if job := h.jobs[holder.Job]; live && (job == nil || !job.Completed) {
		previousID = holder.Request.RequestID
	}
	return h.releaseStagedRow(ctx, stage.Request.RequestID, previousID, roleKey)
}

// expireBoundLadderStage preserves historical closes when the ordinary expiry
// path cannot prove activation or an independent end. Owed settlement is
// held for hk 7982 so expiry never splits the stage from its owed row.
func (h *HubServer) expireBoundLadderStage(ctx context.Context, app *fleet.App, stage, holder hubSpawnTask, taskID, roleKey string) {
	id := stage.Request.LadderStep
	verdict, err := h.stagedCloseVerdict(ctx, stage)
	if err != nil {
		return
	}
	if verdict.unresolved() {
		h.escalateAuthorUnresolved(ctx, id, stage.Owner)
		return
	}
	owed, found, err := h.inbox.store.ladderDeferralFor(ctx, taskID, id.PR)
	if err != nil || found && owed.Job == id.Parent && owed.Round == id.Round {
		return
	}
	record, exists, err := app.ExistingJob(ctx, id.Parent)
	if err != nil || !exists {
		return
	}
	state := escalateAuthorStr(record, "state")
	matchingEnd := state == "lost" && escalateAuthorStr(record, "end_reason") == fleet.LadderStepEndReason(id.Round, stage.Job)
	if matchingEnd && decideLadder(verdict, true, false) == ladderActivate {
		h.activateExpiredLadderStage(ctx, app, stage, id.Parent, taskID, roleKey)
		return
	}

	if verdict.state == nodeLadderClosed && state != "completed" {
		return
	}

	request := hubEscalateAuthorRequest{Job: id.Parent, Round: id.Round, PR: id.PR}
	live := state == "claimed" || state == "spawned"
	if hkTerminalState(state) && state != "completed" {
		if h.releaseBoundLadderRole(ctx, stage, holder, roleKey, false) == nil {
			h.escalateAuthorParentEnded(ctx, request, stage.Owner)
		}
		return
	}
	if !live && state != "completed" {
		return
	}
	probe := h.probeHeldPane(ctx, spawnHolderHost(holder), holder.Outcome.Pane, heldAgentName(holder, record))
	if probe.state == heldPaneUnknown {
		if verdict.state == nodeLadderClosed {
			h.escalateAuthorUnresolved(ctx, id, stage.Owner)
		}
		return
	}
	if live && probe.state != heldPanePresent {
		return
	}
	if verdict.state == nodeLadderClosed {
		if probe.state == heldPaneAbsent {
			h.activateExpiredLadderStage(ctx, app, stage, id.Parent, taskID, roleKey)
		}
		return
	}
	if h.releaseBoundLadderRole(ctx, stage, holder, roleKey, live) != nil {
		return
	}
	if probe.state == heldPaneAbsent {
		h.escalateAuthorParentEnded(ctx, request, stage.Owner)
		return
	}
	_, _ = h.escalateAuthorRefusal(ctx, request, stage.Owner, "staged_expired", "the staged step expired while the author remained present", false)
}
