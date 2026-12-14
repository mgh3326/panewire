package panewire

import (
	"context"
	"io"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/spawnargs"
)

// An implementer's announced stop goes through the guarded worktree hand-over
// (hk 5780; docs/quota-stop.md "Implementer"). The node's quota-stop manager
// decides a screen stop (a Command Code window limit, say) is a hand-over and
// announces it with job.lost reason quota_stop; nothing else drives the hub's
// pool sweep for it, so before hk 5780 the watcher wrote a plain loss after its
// grace and no successor was placed. The legacy close the reviewer takes has
// none of the hk 4633 checks (dirty or unpushed work), so an implementer never
// takes it: it gets the hand-over row of hub_pool_handover.go, which continues a
// clean, pushed branch on another host, saves dirty or unpushed work as a
// verified snapshot where the node offers handover_snapshot_v1, and otherwise
// refuses with one owner decision and leaves the pane open.

// quotaStopOutcome is what the guarded hand-over made of an announced stop.
type quotaStopOutcome int

const (
	// quotaStopRetry: nothing durable yet; the node keeps the stop and sends it again.
	quotaStopRetry quotaStopOutcome = iota
	// quotaStopSettled: the stop has a durable outcome of its own (the hand-over
	// row, the owner's decision, or nothing left to hand over): the node may drop it.
	quotaStopSettled
	// quotaStopFiled: the stop was handed to the ordinary loss relay, which owns
	// its receipt; it is not acknowledged as a control event (hk 5780 review).
	quotaStopFiled
)

// handOverAnnouncedImplementer routes the stop the node announced for holder, an
// implementer the hub spawned on machine. The caller holds the job's pool-action
// lock for the whole call, so overlapping deliveries of one announcement are
// serialized: the second finds the first's row or refusal (hk 5780 review).
//
// A connected node that cannot close a pane at the stop's own sequence (no
// pane_close_op_stop_seq_v1, or a stop that names none) cannot prove the pane is
// still the stopped one, and its stop is filed as a loss as it was before hk
// 5780; so is one without the hand-over capabilities. A node that is not
// connected says nothing about what it can do: the stop stays with it.
func (h *HubServer) handOverAnnouncedImplementer(ctx context.Context, machine string, event hubJobEventPayload, holder hubSpawnTask, prior fleet.Spawn, announced *quotaAnnouncement) quotaStopOutcome {
	const role = "implementer"
	if h.spawnGrantDrain || h.spawnRollbackDrain || h.inbox.store.spawnFrozen {
		// No successor may be created while grant rows drain (hk 4661).
		return quotaStopRetry
	}
	stopSeq, fenced := quotaStopSeq(event.Reason)
	capable := fenced
	for _, capability := range []string{hubCapabilityCloseOps, hubCapabilityHandoverCheck, hubCapabilityCloseOpStopSeq} {
		connected, has := h.nodeCapability(machine, capability)
		if !connected {
			return quotaStopRetry
		}
		capable = capable && has
	}
	if !capable {
		h.logger.Info("quota-stop hand-over needs a node with close ops, the hand-over check and a stop-sequence fence", "job", event.JobID, "node", machine, "fenced", fenced)
		announced.fileLoss(ctx)
		return quotaStopFiled
	}
	exhaustion := poolExhaustion{Cause: poolCauseQuotaStop, StopSeq: stopSeq, StopEvent: event.EventID}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return quotaStopRetry
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, event.JobID)
	cancel()
	if err != nil {
		// hk could not be read: the job may be live and carriable.
		return quotaStopRetry
	}
	state, _ := record["state"].(string)
	pool, _ := record["pool"].(string)
	if !exists || (state != "claimed" && state != "spawned") || !spawnargs.ValuePattern.MatchString(pool) {
		// The record is no longer live: nothing is left to hand over.
		h.logger.Info("quota-stop hand-over skipped", "job", event.JobID, "node", machine, "reason", "job_record", "state", state)
		return quotaStopSettled
	}
	// The effective task: a --parent-job successor inherits it, so the job
	// record names it, not the submission.
	taskID := prior.Task
	if id := hkRecordTaskID(record); id != "" {
		taskID = id
	}
	// A Command Code credit stop is account-scoped using the hub's placement
	// outcome, never an account key supplied by the node.
	exhaustion.Pool = pool
	if stopPool, _ := quotaStopReasonFields(event.Reason); stopPool == "commandcode" {
		if _, creditStop := quotaStopReasonValidatedCreditExhaustedAt(event.Reason, h.now()); creditStop {
			exhaustion.Account = holder.Outcome.AccountKey
		}
	}
	if stopPool, _ := quotaStopReasonFields(event.Reason); stopPool != "" && spawnargs.ValuePattern.MatchString(stopPool) {
		exhaustion.Band = quotaReplacementExcludePool(pool, stopPool, event.Reason, holder.Outcome.Profile, false)
	}
	in := h.readHandoverInputs(ctx, taskID)
	if in.unreadable {
		// A read that failed says nothing about the binding: only a confirmed
		// rebind is refused.
		return quotaStopRetry
	}
	if in.bound == "" {
		// An empty binding does not prove the task moved to another job.
		return quotaStopRetry
	}
	// Read the attempt before any final refusal as well as before preparing a
	// hand-over: it is part of the durable stop identity (hk 7367).
	requestID, err := fleet.NewRequestID()
	if err != nil {
		return quotaStopRetry
	}
	var status nodeCloseOpStatusResult
	statusOK := h.nodeCall(ctx, machine, nodeCommandPaneCloseStatus, nodeCloseOpRefArgs{RequestID: requestID, Job: holder.Job}, hubNodeCommandWait, &status)
	if !statusOK || status.Attempt == "" {
		if in.bound == holder.Job {
			return quotaStopRetry
		}
		// The task is confirmed rebound, so there is no hand-over to attempt.
		// Recover its attempt from the node ledger so a later announcement of a
		// new attempt remains distinct and a resend of this stop is idempotent.
		why := "close_status_unavailable"
		if statusOK {
			why = "attempt_unavailable"
		}
		var jobResult nodeJobResult
		if h.nodeCall(ctx, machine, nodeCommandJobResult, nodeJobResultArgs{Job: holder.Job}, spawnHeldPaneProbeWait, &jobResult) {
			status.Attempt = jobResult.Attempt
		}
		exhaustion.StopAttempt = status.Attempt
		exhaustion.AttemptUnavailable = status.Attempt == ""
		result := h.refuseAnnouncedHandover(ctx, exhaustion, holder, role, why)
		if result.acted() || result.why == handedOverStopWhy {
			return quotaStopSettled
		}
		return quotaStopRetry
	}
	exhaustion.StopAttempt = status.Attempt
	var result poolJobResult
	if in.bound != holder.Job {
		// Another job holds the task now; replacing this one would start a second
		// implementer beside it.
		result = h.refuseAnnouncedHandover(ctx, exhaustion, holder, role, "task_rebound")
	} else {
		// The attempt the stop is admitted in binds the row's close: a job
		// re-prompted since has moved on, and its close is released, not run.
		result = h.queueImplementerHandover(ctx, exhaustion, holder, prior, app, record, taskID, true)
	}
	h.logger.Info("quota-stop implementer hand-over", "job", event.JobID, "node", machine, "action", result.action, "reason", result.why)
	if result.acted() || result.why == "already_replaced" || result.why == handedOverStopWhy {
		return quotaStopSettled
	}
	return quotaStopRetry
}

// handoverRowOwns reports whether a hand-over row that is not final owns job and
// was opened by this very announcement (its producer event id): only that
// delivery has its outcome. Another stop of the job stays retryable until the
// incumbent row settles (hk 5780 review).
func (h *HubServer) handoverRowOwns(ctx context.Context, job, stopEvent string) bool {
	if stopEvent == "" {
		return false
	}
	rows, err := h.inbox.store.poolActionsOf(ctx, job)
	if err != nil {
		return false
	}
	for _, row := range rows {
		if handover := row.Data.Handover; row.Data.Kind == poolActionKindHandover && row.Phase != poolActionDone && row.Phase != poolActionRefused && handover != nil && handover.StopEvent == stopEvent {
			return true
		}
	}
	return false
}

// savedStopOutcome resolves the durable outcome of an announcement (its producer
// event id) before anything about the node or its capabilities is consulted: a
// stop that has its hand-over row or its stored refusal never takes a fallback
// chosen from today's capabilities (hk 5780 review). A hand-over row owns the
// receipt. A stored refusal owns the decision, and its notice is finished (the
// same idempotent notice) before the receipt. found is false for a stop with no
// saved outcome. The caller holds the job's lock.
func (h *HubServer) savedStopOutcome(ctx context.Context, event hubJobEventPayload) (outcome quotaStopOutcome, found bool) {
	if event.EventID == "" {
		return quotaStopRetry, false
	}
	rows, err := h.inbox.store.poolActionsOf(ctx, event.JobID)
	if err != nil {
		return quotaStopRetry, true
	}
	for _, row := range rows {
		handover := row.Data.Handover
		if handover == nil || handover.StopEvent != event.EventID {
			continue
		}
		switch row.Data.Kind {
		case poolActionKindHandover:
			return quotaStopSettled, true
		case poolActionKindRefusal:
			task := hubSpawnTask{Job: event.JobID, Owner: row.Data.Owner}
			exhaustion := poolExhaustion{Pool: handover.Pool, Cause: handover.Cause, StopSeq: handover.StopSeq, StopEvent: handover.StopEvent}
			if result := h.notifyPoolExhaustedAs(ctx, exhaustion, task, "implementer", handover.Reason, poolStopNoticeID(event.JobID, event.EventID)); result.acted() {
				return quotaStopSettled, true
			}
			return quotaStopRetry, true
		}
	}
	return quotaStopRetry, false
}
