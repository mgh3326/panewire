package panewire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Pool actions hold reassignment from durable intent through the node's
// settled proof. See docs/node-commands.md, "Hub close protocol".
// A non-nil handover makes the row an implementer hand-over (hk 4633,
// hub_pool_handover.go): its close writes the old record with the successor
// pointer, and settlement submits the stored successor.
func (h *HubServer) createPoolAction(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, app *fleet.App, handover *poolHandover) error {
	unlock, err := h.poolActionLocks.lock(ctx, task.Job)
	if err != nil {
		return err
	}
	defer unlock()
	// A sweep probes outside the job lock. Recheck the same stop's
	// durable failures under the lock before admitting its close.
	if handover != nil {
		failed, err := h.stopHandedOverFailed(ctx, task.Job, exhaustion)
		if err != nil {
			return err
		}
		if failed {
			return errors.New(handedOverStopWhy)
		}
	}
	return h.createPoolActionLocked(ctx, exhaustion, task, app, handover)
}

// createPoolActionLocked is createPoolAction for a caller that already holds the
// job's pool-action lock (an announced stop's hand-over, hk 5780).
func (h *HubServer) createPoolActionLocked(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, app *fleet.App, handover *poolHandover) error {
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, task.Job)
	cancel()
	state, _ := record["state"].(string)
	if err != nil || !exists || (state != "claimed" && state != "spawned") {
		return errors.New("job is no longer live")
	}
	if pool, _ := record["pool"].(string); pool != "" && pool != exhaustion.Pool {
		return errors.New("job pool changed")
	}
	id, err := fleet.NewRequestID()
	if err != nil {
		return err
	}
	owner := task.Owner
	if strings.HasPrefix(task.Job, "mwr-") {
		owner = "mergewake"
	}
	endReason := fleet.QuotaStopEndReason(exhaustion.Pool, time.Time{}, "", "")
	if handover != nil {
		endReason = handoverEndReason(record, exhaustion, handover.Job)
	}
	label := heldAgentName(task, record)
	if !validNodeEndReason(endReason) || !validNodePaneName(label) || !nodeCommandPaneIDPattern.MatchString(task.Outcome.Pane) || !validLaneReference(owner) {
		return errors.New("invalid close target")
	}
	text := fmt.Sprintf("Pool %s is exhausted; job %s ended. Respawn it on another pool.", exhaustion.Pool, task.Job)
	if exhaustion.accountCredit() {
		// Only a provider credit rejection speaks about the account's credits;
		// a free-limit or window exhaustion also names an account.
		text = fmt.Sprintf("Account %s has no provider credit left; job %s ended. Respawn it on another account.", exhaustion.Account, task.Job)
	}
	action := poolAction{ID: id, Job: task.Job, Phase: poolActionPending, Data: poolActionData{
		Owner: owner, Text: text,
		SpawnRequest: task.Request.RequestID, Pane: task.Outcome.Pane, Label: label, EndReason: endReason,
	}}
	if handover != nil {
		action.Data.Kind, action.Data.Handover = poolActionKindHandover, handover
		action.Data.TargetAttempt = handover.Attempt
		action.Data.Text = poolExhaustionText(exhaustion, task.Job)
	}
	// The per-job lock also guards reassignment; mu is needed only to take the
	// ownership snapshot, not while waiting for the durable store.
	h.mu.Lock()
	job := h.jobs[task.Job]
	if job == nil || job.Completed || job.Orphaned || job.Node != spawnHolderHost(task) || job.Epoch == 0 {
		h.mu.Unlock()
		return errors.New("job ownership unavailable")
	}
	node := h.nodes[job.Node]
	if node == nil || node.agent == nil || !node.capabilities[hubCapabilityCloseOps] {
		h.mu.Unlock()
		return errors.New("close ops unavailable")
	}
	action.Node, action.Epoch = job.Node, job.Epoch
	h.mu.Unlock()
	// One row per job: a settled hand-over still owns it.
	if owner, err := h.inbox.store.poolActionOwns(ctx, task.Job); err != nil || owner != "" {
		return errors.New("job already has a pending close action")
	}
	if handover != nil {
		if _, err := h.inbox.store.latestSpawnForJob(ctx, handover.Job); !errors.Is(err, sql.ErrNoRows) {
			// Only a definite absence admits the row; an unreadable store
			// is not one.
			return errors.New("successor already exists or unreadable")
		}
	}
	if err := h.inbox.store.insertPoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	h.poolActionObserved.Store(action.ID, struct{}{})
	h.logger.Info("pool close action created", "node", action.Node, "job", action.Job, "action", action.ID)
	return nil
}

const poolActionInterval = 10 * time.Second

var (
	errCloseAttemptUnavailable = errors.New("close attempt unavailable")
	errPoolReleaseNotProved    = errors.New("release not proved")
)

func (h *HubServer) startPoolActions(ctx context.Context) {
	h.closeMu.Lock()
	defer h.closeMu.Unlock()
	if h.closed || h.inbox == nil {
		return
	}
	h.poolActionOnce.Do(func() {
		h.spawnWorkers.Add(2)
		go func() { defer h.spawnWorkers.Done(); h.runPoolActions(ctx) }()
		go func() { defer h.spawnWorkers.Done(); h.runSupersedeLandings(ctx) }()
	})
}

func (h *HubServer) runPoolActions(parent context.Context) {
	if h.inbox == nil {
		return
	}
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	stop := context.AfterFunc(h.closeCtx, cancel)
	defer stop()
	ticker := time.NewTicker(poolActionInterval)
	defer ticker.Stop()
	for {
		h.reconcilePoolActions(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (h *HubServer) reconcilePoolActions(ctx context.Context) {
	if h.inbox == nil || !h.poolActionMu.TryLock() {
		return
	}
	defer h.poolActionMu.Unlock()
	h.loopTick(loopPoolActions)
	replayErr := h.replayQuotaSettlements(ctx, nil)
	started := h.now().UTC()
	actions, err := h.inbox.store.activePoolActions(ctx)
	if err != nil {
		redacted := h.inbox.store.loggable("pool actions", err)
		h.loopNoteSilentError(loopPoolActions, "hub_pool_action.go:activePoolActions", redacted)
		h.logger.Warn("pool actions unavailable", "error", redacted)
		return
	}
	h.loopClearSilent("hub_pool_action.go:activePoolActions")
	if replayErr != nil {
		h.logger.Warn("quota-stop predecessor settlements unavailable", "error", h.inbox.store.loggable("quota settlements", replayErr))
	}
	for _, action := range actions {
		h.loopNoteMade(loopPoolActions, action.ID)
	}
	// Inventory the whole snapshot before any potentially slow node call. The
	// count lets a rollback operator detect missing log entries; see the runbook.
	inventory, err := fleet.NewRequestID()
	if err != nil {
		h.logger.Warn("pool action inventory unavailable", "error", err)
	} else {
		for _, action := range actions {
			h.logger.Info("pool close action inventory entry", "inventory", inventory, "node", action.Node, "job", action.Job, "action", action.ID, "phase", action.Phase)
		}
		h.logger.Info("pool close action inventory complete", "inventory", inventory, "started_at", started, "count", len(actions))
	}
	for _, action := range actions {
		if ctx.Err() != nil {
			return
		}
		h.logObservedPoolAction(action)
		if err := h.reconcilePoolAction(ctx, action); err != nil {
			h.logger.Warn("pool action pending", "job", action.Job, "action", action.ID, "error", h.inbox.store.loggable("pool action", err))
		}
	}
}

func (h *HubServer) reconcilePoolAction(ctx context.Context, action poolAction) error {
	err := h.reconcilePoolActionStep(ctx, action)
	stuck := errors.Is(err, errCloseAttemptUnavailable) || errors.Is(err, errPoolReleaseNotProved)
	if !stuck && action.Data.StuckSince == 0 {
		return err
	}
	now := h.now().UTC()
	current, observeErr := h.inbox.store.observePoolActionStuck(ctx, action.ID, stuck, now)
	if observeErr != nil {
		return errors.Join(err, observeErr)
	}
	if !stuck || current.Phase != poolActionPending || current.Data.StuckSince == 0 || now.Sub(time.UnixMilli(current.Data.StuckSince)) < 30*time.Minute {
		return err
	}
	if noticeErr := h.notifyStuckPoolAction(ctx, current, err.Error()); noticeErr != nil {
		return errors.Join(err, noticeErr)
	}
	return err
}

func (h *HubServer) notifyStuckPoolAction(ctx context.Context, action poolAction, reason string) error {
	eventID := "pool-action-stuck:" + action.ID
	owned, err := h.inbox.store.poolNoticeOwned(ctx, action.Data.Owner, eventID)
	if err != nil || owned {
		return err
	}
	text := fmt.Sprintf("[panewire] The hub holds job %s on host %s: %s (row %s). Check the host; you can hand the job over by hand after checking it.", action.Job, action.Node, reason, action.ID)
	result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(action.Data.Owner, eventID), OwnerLane: action.Data.Owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(action.Job, "pool_action_stuck", false)}, nil)
	if result.ID == 0 || result.PersistFailed {
		return errors.New("stuck pool action notice unavailable")
	}
	return nil
}

func (h *HubServer) reconcilePoolActionStep(ctx context.Context, action poolAction) error {
	if action.Phase == poolActionSettled {
		return h.finishPoolAction(ctx, action)
	}
	if action.Phase == poolActionGuarded {
		return h.reconcileGuardedPoolAction(ctx, action)
	}
	if action.Data.Withdrawn {
		return h.reconcileWithdrawnPoolAction(ctx, action)
	}
	if action.Data.Kind == poolActionKindSupersedeClose {
		if stop, err := h.prepareSupersedeClose(ctx, &action); stop || err != nil {
			return err
		}
	}
	ref := nodeCloseOpRefArgs{RequestID: action.ID, Job: action.Job}
	missingAsked := action.Data.Kind != poolActionKindSupersedeClose && h.nodeHasCapability(action.Node, hubCapabilityCloseMissing)
	if missingAsked {
		// Only a node that advertises close_missing_v1 takes the argument; an
		// older one keeps today's hold (hk 5296).
		ref.Epoch = action.Epoch
	}
	var status nodeCloseOpStatusResult
	if !h.nodeCall(ctx, action.Node, nodeCommandPaneCloseStatus, ref, hubNodeCommandWait, &status) {
		return errors.New("close status unavailable")
	}
	if status.Settled {
		action.Phase = poolActionSettled
		return h.saveFinalPoolAction(ctx, action, "settled")
	}
	if missingAsked && status.MissingEpoch != 0 {
		return h.finishMissingJobAction(ctx, action, status)
	}
	if action.Data.Kind == poolActionKindSupersedeClose {
		fenced, err := h.supersedeFenced(ctx, action)
		if err != nil {
			return err
		}
		if fenced && status.State == nodeCloseOpNone && status.Attempt == "" && action.Data.Args != nil {
			// The node holds no attempt this request could bind to (its job
			// directory is gone, or it never recorded one), so a close op for
			// it can only answer not-a-job or mismatch: nothing is left to
			// fence, and no tombstone can be written for a job the node no
			// longer has.
			return h.refusePoolAction(ctx, action)
		}
		if fenced && (status.State == nodeCloseOpNone || status.State == fleet.CloseOpRegistered) {
			// The switch is off, or a hub started with it off moved the
			// fence since this row was queued: a request stored but not
			// begun is released, and only the release tombstone retires it,
			// so an unanswered node leaves the row cancelled-pending across
			// restarts. A request the node began is finished below.
			return h.releasePoolAction(ctx, action)
		}
		if fenced && status.State == fleet.CloseOpUnknown {
			// A cancelled row creates no replacement request.
			return nil
		}
	}
	if (status.State == nodeCloseOpNone || status.State == fleet.CloseOpRegistered) && !h.nodeHasCapability(action.Node, hubCapabilityCloseOps) {
		// Withdrawal can precede a binary rollback. Fence a request that has
		// not started closing rather than strand it on the withdrawn node.
		return h.releasePoolAction(ctx, action)
	}
	if handover := action.Data.Handover; (status.State == nodeCloseOpNone || status.State == fleet.CloseOpRegistered) && action.Data.Kind == poolActionKindHandover && handover != nil && handover.StopSeq != nil {
		// A fenced hand-over outlives the capability check made when it was
		// queued: a node that reconnects as an older binary still offers close ops
		// but rejects stop_seq. A request not begun is released (the fence stays on
		// the stored row) and the owner told, never retried against it (hk 5780).
		if connected, has := h.nodeCapability(action.Node, hubCapabilityCloseOpStopSeq); connected && !has {
			handover.Reason = "stop_seq_unsupported"
			return h.releasePoolAction(ctx, action)
		}
	}
	switch status.State {
	case fleet.CloseOpRefused, fleet.CloseOpPreempted:
		if action.Data.Kind == poolActionKindHandover && action.Data.Handover != nil {
			action.Data.Handover.Reason = status.Reason
		}
		return h.refuseCloseAction(ctx, action)
	case nodeCloseOpSuperseded:
		if action.Data.Args == nil || status.Attempt == action.Data.Args.Attempt {
			return errors.New("invalid superseded close proof")
		}
		return h.refusePoolAction(ctx, action)
	case nodeCloseIntentCancelled:
		action.Phase = poolActionGuarded
		return h.saveFinalPoolAction(ctx, action, "guarded")
	case fleet.CloseOpCancelled:
		if status.Released {
			return h.refusePoolAction(ctx, action)
		}
		return nil
	case fleet.CloseOpUnknown:
		if !h.nodeHasCapability(action.Node, hubCapabilityCloseOps) {
			return nil
		}
		if action.Data.Args == nil || status.Attempt == "" || status.Attempt != action.Data.Args.Attempt {
			return nil
		}
		if action.Data.Kind == poolActionKindSupersedeClose {
			// One retry chain per parent, with one budget shared with the
			// refused-close retries (refuseCloseAction).
			if may, err := h.supersedeMayRetry(ctx, action); err != nil || !may {
				return err
			}
		}
		return h.retryUnknownPoolAction(ctx, action)
	case fleet.CloseOpClosed, fleet.CloseOpGone:
		// An hk lost read is not settlement: the node may still retry the write.
		return nil
	case nodeCloseOpNone:
		if action.Data.Kind == poolActionKindHandover && action.Data.Args != nil && status.Attempt == "" {
			// A transiently unreadable attempt is not proof that the saved
			// close may bypass the pre-close checks after a hub restart.
			return errCloseAttemptUnavailable
		}
		if action.Data.Kind == poolActionKindHandover && status.Attempt != "" {
			// The node has registered no close yet, even when Args were saved
			// before a restart: the last point the hand-over can still be
			// withdrawn without a trace. The job's lock is held through the
			// close command, so the checks bind the close (hk 4633).
			if action.Data.TargetAttempt != "" && status.Attempt != action.Data.TargetAttempt {
				// The job moved on since the stop was admitted: nothing waits on a
				// pane that is no longer the stopped one (hk 5780 review).
				return h.releasePoolAction(ctx, action)
			}
			unlock, err := h.poolActionLocks.lock(ctx, action.Job)
			if err != nil {
				return err
			}
			defer unlock()
			due, err := h.handoverBeforeClose(ctx, &action)
			if err != nil {
				return err
			}
			if !due {
				return h.releasePoolAction(ctx, action)
			}
		}
		if action.Data.Args == nil {
			if status.Attempt == "" {
				return h.releasePoolAction(ctx, action)
			}
			if action.Data.TargetAttempt != "" && status.Attempt != action.Data.TargetAttempt {
				return h.releasePoolAction(ctx, action)
			}
			if action.Data.Kind == poolActionKindSupersedeClose && action.Data.TargetAttempt == "" {
				// Bind the parent's attempt at the first look, before a
				// working pane defers the close: a parent re-prompted into
				// a new attempt while it works is released above, never
				// closed by this intent.
				action.Data.TargetAttempt = status.Attempt
				if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
					return err
				}
			}
			probe := h.probeHeldPane(ctx, action.Node, action.Data.Pane, action.Data.Label)
			if probe.state == heldPaneAbsent || probe.state == heldPanePresent && probe.row.PaneID != action.Data.Pane {
				// No command was sent before Args was saved. A tombstone
				// releases this intent even if the pane vanished meanwhile.
				return h.releasePoolAction(ctx, action)
			}
			if probe.state != heldPanePresent {
				return errors.New("pane unavailable")
			}
			if handover := action.Data.Handover; action.Data.Kind == poolActionKindHandover && handover != nil && probe.row.Cwd != handover.Cwd {
				// The close must act on the worktree that was checked.
				return h.releasePoolAction(ctx, action)
			}
			if action.Data.Kind == poolActionKindSupersedeClose && !supersedeCloseStatus(probe.row.AgentStatus) {
				// A working (or blocked) parent is never closed: the row
				// stays pending and the next pass looks again.
				return nil
			}
			args := &nodePaneCloseOpArgs{RequestID: action.ID, Job: action.Job, Epoch: action.Epoch, Attempt: status.Attempt,
				PaneID: action.Data.Pane, Name: action.Data.Label, AgentStatus: probe.row.AgentStatus, Cwd: probe.row.Cwd,
				AllowUnnamed: probe.row.Name == "", EndReason: action.Data.EndReason}
			if handover := action.Data.Handover; action.Data.Kind == poolActionKindHandover && handover != nil {
				checkout := handover.Successor.Repository.Checkout
				if checkout == nil {
					return errors.New("handover checkout unavailable")
				}
				args.Handover = &nodeHandoverCloseGuard{Origin: checkout.Origin, Branch: handover.Branch, Commit: checkout.Sha}
				args.StopSeq = handover.StopSeq
				if snapshot := handover.Snapshot; snapshot != nil {
					args.Handover.Snapshot = &nodeHandoverSnapshotBound{Tree: snapshot.Tree, Parent: snapshot.Parent}
				}
			}
			if !validNodePaneCloseOpArgs(*args) {
				return h.releasePoolAction(ctx, action)
			}
			action.Data.Args = args
			if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
				return err
			}
		}
	case fleet.CloseOpRegistered, fleet.CloseOpClosing:
		if action.Data.Args == nil {
			return errors.New("close arguments unavailable")
		}
		if handover := action.Data.Handover; status.State == fleet.CloseOpClosing && action.Data.Kind == poolActionKindHandover && handover != nil && handover.StopSeq != nil {
			if connected, has := h.nodeCapability(action.Node, hubCapabilityCloseOpStopSeq); connected && !has {
				// The node came back without the close fence while its journal holds
				// this close as closing. Nothing is sent to it that could close
				// unfenced, no retry is made, and no successor is started: the row is
				// given up with one owner notice (hk 5780 round 4).
				return h.giveUpClosingFencedHandover(ctx, action)
			}
		}
	default:
		return errors.New("unknown close status")
	}
	args := *action.Data.Args
	if args.RequestID != action.ID || args.Job != action.Job || args.Epoch != action.Epoch {
		return errors.New("close arguments do not match ownership")
	}
	if action.Data.Kind == poolActionKindHandover && args.Handover == nil {
		return errors.New("handover close guard unavailable")
	}
	// Keep the saved command stable across upgrades. Check the capability
	// again under the dispatch lock in case the node reconnected meanwhile.
	args.QuestionCarried = false
	if ho := action.Data.Handover; action.Data.Kind == poolActionKindHandover && ho != nil && ho.QuestionHandled && args.StopSeq != nil {
		_, args.QuestionCarried = h.nodeCapability(action.Node, hubCapabilityCloseOpQuestionCarried)
	}
	// Once the action is stored, I1 prevents its ownership changing. An absent
	// in-memory job after hub restart does not prevent replay of this binding.
	allowed := func() bool {
		job, node := h.jobs[action.Job], h.nodes[action.Node]
		return (job == nil || job.Node == action.Node && job.Epoch == action.Epoch) && node != nil && node.agent != nil && node.capabilities[hubCapabilityCloseOps] && (action.Data.Kind != poolActionKindHandover || node.capabilities[hubCapabilityHandoverCheck]) && (args.StopSeq == nil || node.capabilities[hubCapabilityCloseOpStopSeq]) && (!args.QuestionCarried || node.capabilities[hubCapabilityCloseOpQuestionCarried])
	}
	var result nodePaneCloseOpResult
	if !h.nodeCallWhere(ctx, action.Node, nodeCommandPaneCloseOp, args, hubNodeCommandWait, &result, allowed) {
		return errors.New("close ownership, capability or answer unavailable")
	}
	switch result.Outcome {
	case fleet.CloseOpRefused, fleet.CloseOpPreempted:
		if action.Data.Kind == poolActionKindHandover && action.Data.Handover != nil {
			action.Data.Handover.Reason = result.Reason
		}
		return h.refuseCloseAction(ctx, action)
	case fleet.CloseOpCancelled:
		return h.refusePoolAction(ctx, action)
	case nodeCloseOpMismatch, nodeCaptureNotAJob:
		return h.releasePoolAction(ctx, action)
	}
	return nil
}

// finishMissingJobAction ends a row whose job directory the node proved gone
// (hk 5296, docs/node-commands.md "A missing job"). The proof is the node's
// durable tombstone for this request, so no delayed close under its id can act
// on a directory recreated for a later attempt, and it must name an epoch no
// lower than the row's. Bare absence never reaches here: the node answers
// plain none for a directory it cannot prove gone, and the row stays held.
// The row ends refused (a hand-over: handover_failed, by the finality rule
// I2), the owner is told, and the reassignment fence is released.
func (h *HubServer) finishMissingJobAction(ctx context.Context, action poolAction, status nodeCloseOpStatusResult) error {
	if status.State != nodeCloseOpNone || status.Attempt != "" || status.MissingEpoch < action.Epoch {
		return errors.New("missing-job proof does not cover this action")
	}
	if action.Data.Kind == poolActionKindHandover && action.Data.Handover != nil {
		// refusePoolAction tells the owner of a failed hand-over.
		action.Data.Handover.Reason = handoverJobMissing
		return h.refusePoolAction(ctx, action)
	}
	eventID := "pool-action-missing:" + action.ID
	owned, err := h.inbox.store.poolNoticeOwned(ctx, action.Data.Owner, eventID)
	if err != nil {
		return err
	}
	if !owned {
		text := fmt.Sprintf("[panewire] Host %s no longer has job %s (its directory is gone, proved by the node); the hub released it without a close (row %s). Check whether the job needs a respawn.", action.Node, action.Job, action.ID)
		result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(action.Data.Owner, eventID), OwnerLane: action.Data.Owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(action.Job, "pool_action_missing", false)}, nil)
		if result.ID == 0 || result.PersistFailed {
			return errors.New("owner notice unavailable")
		}
	}
	return h.refusePoolAction(ctx, action)
}

// giveUpClosingFencedHandover withdraws a fenced hand-over whose close the node
// journaled as closing and can no longer be fenced after a downgrade. Nothing is
// sent that could close, no retry row is made and no successor is started. The
// row is not retired here: it becomes withdrawn (one write: handover_failed and
// the marker), keeps the job's fence, and reconcileWithdrawnPoolAction ends it
// only once the node proves the close intent settled or cancelled (hk 5798).
func (h *HubServer) giveUpClosingFencedHandover(ctx context.Context, action poolAction) error {
	action.Data.Handover.Reason = "stop_seq_unsupported"
	action.Data.Text = fmt.Sprintf("the hand-over is unsettled after a node downgrade, pane %s may still be open", action.Data.Pane)
	return h.withdrawHandover(ctx, action)
}

// withdrawHandover records a hand-over's failure and its withdrawal in one
// update, then delivers the owner's notice (once per job epoch). The
// row stays non-final. A crash between the two leaves a withdrawn row that
// resumes the notice and is never offered a close or a retry, whatever a
// reconnecting node's journal says.
func (h *HubServer) withdrawHandover(ctx context.Context, action poolAction) error {
	handover := action.Data.Handover
	if handover.Reason == "" {
		handover.Reason = "close_refused"
	}
	handover.Outcome = handoverFailed
	action.Data.Withdrawn = true
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	return h.noticeWithdrawnHandover(ctx, action)
}

// handoverFailureAdvice tells the owner what a failed hand-over leaves them to
// do (hk 7362): the rule the node named, what it left open, and that the hub
// does not retry the same stop.
func handoverFailureAdvice(reason string) string {
	const retry = "The hub will not retry this stop: end the job or respawn it."
	switch reason {
	case handoverPaneChanged:
		return "The pane changed state before the close, so it was left open. Look at it first. " + retry
	case handoverQuestionOpen:
		return "The job's pane has an open question, so it was left open. Answer the question first. " + retry
	case handoverDirty, handoverUnpushed:
		return "The worktree changed before the close, so the pane was left open. Commit and push the work first. " + retry
	case handoverJobMissing:
		return "The job's directory is gone, so nothing was closed. Check whether the job needs a respawn."
	case "stop_seq_unsupported":
		return "The node was downgraded during the close, so the pane may still be open. " + retry
	}
	return "The pane was left open. " + retry
}

func (h *HubServer) noticeWithdrawnHandover(ctx context.Context, action poolAction) error {
	eventID, owned, err := h.blockedHandoverNotice(ctx, action, action.Data.Owner, handoverNoticeID(action))
	if err != nil || owned {
		return err
	}
	text := failedHandoverText(action)
	result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(action.Data.Owner, eventID), OwnerLane: action.Data.Owner, NotifyType: "blocked", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1}, nil)
	if result.ID == 0 || result.PersistFailed {
		return errors.New("owner notice unavailable")
	}
	return nil
}

// reconcileWithdrawnPoolAction keeps a withdrawn hand-over (hk 5798) reconciled
// until the node proves its close intent settled or cancelled. It never issues a
// pane close: the only close command it can send repeats the request's own id for
// a journal the node holds as closing, which the node answers unknown without
// touching herdr, and without stop_seq (a downgraded node rejects the argument).
func (h *HubServer) reconcileWithdrawnPoolAction(ctx context.Context, action poolAction) error {
	if err := h.noticeWithdrawnHandover(ctx, action); err != nil {
		return err
	}
	if action.Data.WithdrawnLossProven {
		return h.finishPoolAction(ctx, action)
	}
	ref := nodeCloseOpRefArgs{RequestID: action.ID, Job: action.Job}
	missingAsked := h.nodeHasCapability(action.Node, hubCapabilityCloseMissing)
	if missingAsked {
		ref.Epoch = action.Epoch
	}
	var status nodeCloseOpStatusResult
	if !h.nodeCall(ctx, action.Node, nodeCommandPaneCloseStatus, ref, hubNodeCommandWait, &status) {
		return errors.New("close status unavailable")
	}
	if status.Settled {
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		record, exists, err := h.readJobRecord(readCtx, action.Job)
		cancel()
		if err != nil {
			// Not known yet, which is no mismatch: the row stays pending and
			// the next pass reads again (hk 9669).
			return fmt.Errorf("withdrawn hand-over job record unavailable: %w", err)
		}
		moved, ownerErr := poolActionOwnerMoved(action, record)
		if !exists || ownerErr != nil || moved || record["state"] != "lost" || record["end_reason"] != action.Data.EndReason {
			return h.refusePoolAction(ctx, action)
		}
		// Keep the withdrawn phase so an older hub still dispatches the
		// withdrawal path. The proof lets this hub retry the assignment write.
		action.Data.WithdrawnLossProven = true
		if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
			return err
		}
		return h.finishPoolAction(ctx, action)
	}
	if missingAsked && status.MissingEpoch != 0 {
		// The node's tombstone proves the job directory gone: nothing is left to fence.
		if status.State != nodeCloseOpNone || status.Attempt != "" || status.MissingEpoch < action.Epoch {
			return errors.New("missing-job proof does not cover this action")
		}
		return h.refusePoolAction(ctx, action)
	}
	switch status.State {
	case fleet.CloseOpRefused, fleet.CloseOpPreempted, fleet.CloseOpCancelled, nodeCloseOpSuperseded:
		// The close ran no further: nothing is left to fence.
		return h.refusePoolAction(ctx, action)
	case nodeCloseIntentCancelled:
		// The intent ended; the fence stays until the old job cannot write.
		action.Phase = poolActionGuarded
		return h.saveFinalPoolAction(ctx, action, "guarded")
	case nodeCloseOpNone, fleet.CloseOpRegistered:
		// Not begun: the release leaves the tombstone that cancels the intent.
		return h.releasePoolAction(ctx, action)
	case fleet.CloseOpClosing:
		return h.settleWithdrawnClosing(ctx, action)
	}
	// unknown, closed or gone, not yet settled: the node's own settlement decides.
	return nil
}

// settleWithdrawnClosing asks the node to settle a close it journaled as closing:
// a repeat of the same request id finds the journal closing and records unknown
// before any herdr call (docs/node-commands.md, "Release and cancellation").
func (h *HubServer) settleWithdrawnClosing(ctx context.Context, action poolAction) error {
	if action.Data.Args == nil {
		return errors.New("close arguments unavailable")
	}
	args := *action.Data.Args
	args.StopSeq = nil
	allowed := func() bool {
		node := h.nodes[action.Node]
		return node != nil && node.agent != nil && node.capabilities[hubCapabilityCloseOps]
	}
	var result nodePaneCloseOpResult
	if !h.nodeCallWhere(ctx, action.Node, nodeCommandPaneCloseOp, args, hubNodeCommandWait, &result, allowed) {
		return errors.New("close settlement unavailable")
	}
	return nil
}

func (h *HubServer) retryUnknownPoolAction(ctx context.Context, action poolAction) error {
	guarded, err := h.inbox.store.guardedPoolAction(ctx, action.Job)
	if err != nil || guarded {
		return err
	}
	now := h.now().UTC()
	ready, err := h.inbox.store.poolRetryReady(ctx, action, now)
	if err != nil || !ready {
		return err
	}
	probe := h.probeHeldPane(ctx, action.Node, action.Data.Pane, action.Data.Label)
	if probe.state != heldPanePresent || probe.row.PaneID != action.Data.Pane || !nodePaneClosableStatus[probe.row.AgentStatus] || !validNodeCommandPath(probe.row.Cwd) {
		return nil
	}
	unlock, err := h.poolActionLocks.lock(ctx, action.Job)
	if err != nil {
		return err
	}
	defer unlock()
	id, err := fleet.NewRequestID()
	if err != nil {
		return err
	}
	retry := action
	retry.ID = id
	if retry.Data.Supersede != nil {
		next := *retry.Data.Supersede
		next.Generation++
		retry.Data.Supersede = &next
	}
	retry.Data.TargetAttempt = action.Data.Args.Attempt
	retry.Data.Args = nil
	retry.Data.RetryID = ""
	inserted, err := h.inbox.store.retryPoolAction(ctx, action, retry, now)
	if err != nil {
		return err
	}
	if inserted {
		h.poolActionObserved.Store(retry.ID, struct{}{})
		h.logger.Info("pool close action retry", "node", retry.Node, "job", retry.Job, "action", retry.ID, "retry_of", action.ID)
	}
	return nil
}

// The close request is finished, but its pane or watcher may still write hk.
// Keep I1 until the record is terminal; no close, notice or role release is
// issued while this guard remains.
func (h *HubServer) reconcileGuardedPoolAction(ctx context.Context, action poolAction) error {
	// The action is stored guarded, so the node may now be told it can stop
	// owing the intent_cancelled answer (hk 5073): its rollback drain waits
	// for this ack. It is repeated every pass until the node confirms it, and
	// the action is not finished before that, so a failed or lost ack is
	// retried even once the hk record is terminal. Only a node that rejects
	// the argument (invalid_args: it predates the ack, so it never owed one)
	// is let go without it. A node that does not answer is retried; the
	// fence it holds is the safe side.
	acked := action.Data.Acked
	var rejected bool
	askNode := func() (status nodeCloseOpStatusResult, answered bool) {
		nodeCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		ref := nodeCloseOpRefArgs{RequestID: action.ID, Job: action.Job, Ack: !acked}
		var code string
		answered, code = h.nodeCallCode(nodeCtx, action.Node, nodeCommandPaneCloseStatus, ref, time.Second, &status, nil)
		rejected = !answered && code == "invalid_args"
		if answered && !acked && status.State == nodeCloseIntentCancelled {
			// The node answered the ack: no later pass repeats it.
			acked = true
			action.Data.Acked = true
			if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
				h.logger.Warn("pool action ack not saved", "job", action.Job, "action", action.ID, "error", h.inbox.store.loggable("pool action", err))
			}
		}
		return status, answered
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	exists := false
	if err == nil {
		var record map[string]any
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		record, exists, err = app.ExistingJob(readCtx, action.Job)
		cancel()
		state, _ := record["state"].(string)
		if err == nil && exists && hkTerminalState(state) {
			if !acked {
				if _, answered := askNode(); !answered && !rejected {
					return errors.New("guard ack unconfirmed")
				}
			}
			return h.refusePoolAction(ctx, action)
		}
	}
	// A node may also prove the old request's final job.lost was synced. A
	// withdrawn or rolled-back node may not answer; never block the sweep on it.
	if status, answered := askNode(); answered && status.Settled {
		return h.refusePoolAction(ctx, action)
	}
	if err != nil || !exists {
		return errors.New("guarded job record unavailable")
	}
	return nil
}

// A mismatch itself is not final: release must first leave a tombstone for
// the request so a delayed close cannot register after reassignment.
func (h *HubServer) releasePoolAction(ctx context.Context, action poolAction) error {
	var status nodeCloseOpStatusResult
	ref := nodeCloseOpRefArgs{RequestID: action.ID, Job: action.Job}
	if !h.nodeCall(ctx, action.Node, nodeCommandPaneCloseRelease, ref, hubNodeCommandWait, &status) || status.State != fleet.CloseOpCancelled || !status.Released {
		return errPoolReleaseNotProved
	}
	return h.refusePoolAction(ctx, action)
}

func (h *HubServer) refusePoolAction(ctx context.Context, action poolAction) error {
	if action.Data.Kind == poolActionKindHandover && action.Data.Handover != nil && action.Data.Handover.Reason != "recovered" {
		// Save the reason before publishing: a lost acknowledgement or a
		// restart must replay the same notice without closing the old pane.
		if err := h.withdrawHandover(ctx, action); err != nil {
			return err
		}
	}
	action.Phase = poolActionRefused
	if err := h.saveFinalPoolAction(ctx, action, "refused"); err != nil {
		return err
	}
	h.poolSweep.release(action.Job)
	h.poolActionObserved.Delete(action.ID)
	return nil
}

func (h *HubServer) logObservedPoolAction(action poolAction) {
	if _, seen := h.poolActionObserved.LoadOrStore(action.ID, struct{}{}); seen {
		return
	}
	if action.Phase == poolActionPending {
		h.logger.Info("pool close action pending", "node", action.Node, "job", action.Job, "action", action.ID)
		return
	}
	h.logger.Info("pool close action finalized", "node", action.Node, "job", action.Job, "action", action.ID, "outcome", action.Phase)
}

func (h *HubServer) saveFinalPoolAction(ctx context.Context, action poolAction, outcome string) error {
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	// The durable terminal transition is the action's exit: settled,
	// guarded or refused outcomes all land here.
	h.loopNoteDone(loopPoolActions, action.ID)
	h.poolActionObserved.Store(action.ID, struct{}{})
	h.logger.Info("pool close action finalized", "node", action.Node, "job", action.Job, "action", action.ID, "outcome", outcome)
	return nil
}

// finishMovedHandover tracks a successor whose claim landed before the
// predecessor moved. The caller holds the predecessor's pool-action lock.
func (h *HubServer) finishMovedHandover(ctx context.Context, action poolAction, durableMove bool) error {
	// Reassignment is fenced while the row is active, so this is a move
	// the fence did not see. A successor already claimed (even when the
	// flag was not yet saved) is tracked to its own outcome; one never
	// claimed is not placed beside the moved job, and the row ends
	// handover_failed with the owner's notice (hk 4633).
	handover := action.Data.Handover
	if handover != nil && handover.Outcome == "" && !handover.Submitted {
		if _, err := h.inbox.store.spawnTask(ctx, handover.Successor.RequestID); err == nil {
			handover.Submitted = true
			if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
				return err
			}
		} else if !errors.Is(err, sql.ErrNoRows) {
			return err
		} else if durableMove {
			// This action never claimed a successor. A durable move retires
			// the action while the new owner keeps the predecessor's role.
			return h.finishMovedPoolAction(ctx, action)
		} else {
			handover.Outcome, handover.Reason = handoverFailed, "old job moved to another owner"
		}
	}
	return h.finishHandover(ctx, action, "lost", action.Data.EndReason)
}

func (h *HubServer) finishMovedPoolAction(ctx context.Context, action poolAction) error {
	action.Phase = poolActionDone
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	h.poolActionObserved.Delete(action.ID)
	h.loopNoteDone(loopPoolActions, action.ID)
	return nil
}

// poolPredecessorOwnerLane restores the stored spawn owner. The pool action's
// notice recipient can be a different lane.
func (h *HubServer) poolPredecessorOwnerLane(ctx context.Context, job, request string, record map[string]any) (string, error) {
	spawn, err := h.inbox.store.spawnTask(ctx, request)
	switch {
	case err == nil:
		if spawn.Job == job && validLaneReference(spawn.Owner) {
			return spawn.Owner, nil
		}
	case !errors.Is(err, sql.ErrNoRows):
		return "", err
	}
	lane, _ := record["owner_lane"].(string)
	if validLaneReference(lane) {
		return lane, nil
	}
	return "", nil
}

func (h *HubServer) finishPoolAction(ctx context.Context, action poolAction) error {
	unlock, err := h.poolActionLocks.lock(ctx, action.Job)
	if err != nil {
		return err
	}
	defer unlock()
	if owner, err := h.inbox.store.poolActionOwns(ctx, action.Job); err != nil || owner != "" && owner != action.ID {
		return errors.New("another close action is pending")
	}
	closed := hubClosedAssignment{job: action.Job, node: action.Node, epoch: action.Epoch}
	if action.Data.Withdrawn {
		if _, err := h.settlePredecessor(ctx, closed, action.Data, nil, false, h.readJobRecord); err != nil {
			return err
		}
		return h.refusePoolAction(ctx, action)
	}
	h.mu.Lock()
	job := h.jobs[action.Job]
	moved := job != nil && (job.Node != action.Node || job.Epoch != action.Epoch)
	h.mu.Unlock()
	if moved && action.Data.Kind == poolActionKindHandover {
		return h.finishMovedHandover(ctx, action, false)
	}
	if moved {
		// Settlement permits reassignment. Once another owner has the job,
		// this old action must not release its role or announce its end.
		return h.finishMovedPoolAction(ctx, action)
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, action.Job)
	cancel()
	state, _ := record["state"].(string)
	reason, _ := record["end_reason"].(string)
	if err != nil || !exists {
		return errors.New("terminal job record unavailable")
	}
	moved, err = poolActionOwnerMoved(action, record)
	if err != nil {
		return err
	}
	if !moved && action.Data.Kind == poolActionKindHandover && state == "lost" && reason == action.Data.EndReason {
		// The action remains replayable until the assignment and hub record
		// have ended, including when the close predates this hub process.
		assignmentMoved, err := h.settlePredecessor(ctx, closed, action.Data, record, false, h.readJobRecord)
		if err != nil {
			return err
		}
		if assignmentMoved {
			return h.finishMovedHandover(ctx, action, true)
		}
	}
	if moved {
		return h.finishMovedPoolAction(ctx, action)
	}
	if !hkTerminalState(state) {
		return errors.New("terminal job record unavailable")
	}
	if action.Data.Kind == poolActionKindHandover {
		// The old job's task role passes to the successor in its claim, or
		// is released when the hand-over fails (finishHandover).
		return h.finishHandover(ctx, action, state, reason)
	}
	if err := h.inbox.store.releaseCompletedSpawnRoleOf(ctx, action.Data.SpawnRequest); err != nil {
		return err
	}
	if state == "lost" && reason == action.Data.EndReason {
		eventID := "pool-closed:" + action.Job
		cause := "pool_closed"
		if action.Data.Kind == poolActionKindSupersedeClose {
			eventID = supersedeEventID(action.Job)
			cause = "supersede_closed"
		}
		owned, err := h.inbox.store.poolNoticeOwned(ctx, action.Data.Owner, eventID)
		if err != nil {
			return err
		}
		if !owned {
			result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(action.Data.Owner, eventID), OwnerLane: action.Data.Owner, NotifyType: "info", Text: action.Data.Text, Host: "hub", Epoch: 1, Notice: ownerNoticeFor(action.Job, cause, false)}, nil)
			if result.ID == 0 || result.PersistFailed {
				return errors.New("owner notice unavailable")
			}
		}
	}
	action.Phase = poolActionDone
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	h.poolActionObserved.Delete(action.ID)
	h.loopNoteDone(loopPoolActions, action.ID)
	return nil
}
