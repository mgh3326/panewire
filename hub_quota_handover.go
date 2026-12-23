package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"strings"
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
)

const quotaHandoverCapabilityRefusal = "node_lacks_handover_capabilities: "
const quotaHandoverRevivedAuthorRefusal = "author_completed_revived"

// handOverAnnouncedImplementer routes the stop the node announced for holder, an
// implementer the hub spawned on machine. The caller holds the job's pool-action
// lock for the whole call, so overlapping deliveries of one announcement are
// serialized: the second finds the first's row or refusal (hk 5780 review).
//
// A live author on a connected node without the capabilities or sequence to
// fence the hand-over gets a refusal. A disconnected node keeps the stop.
func (h *HubServer) handOverAnnouncedImplementer(ctx context.Context, machine string, event hubJobEventPayload, holder hubSpawnTask, prior fleet.Spawn) quotaStopOutcome {
	const role = "implementer"
	if h.spawnGrantDrain || h.spawnRollbackDrain || h.inbox.store.spawnFrozen {
		// No successor may be created while grant rows drain (hk 4661).
		return quotaStopRetry
	}
	stopSeq, fenced := quotaStopSeq(event.Reason)
	var missing []string
	for _, capability := range []string{hubCapabilityCloseOps, hubCapabilityHandoverCheck, hubCapabilityCloseOpStopSeq} {
		connected, has := h.nodeCapability(machine, capability)
		if !connected {
			return quotaStopRetry
		}
		if !has {
			missing = append(missing, capability)
		}
	}
	if !fenced {
		missing = append(missing, "stop_seq_unfenced")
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
	completed := state == "completed"
	// A completed author can only get a decision. The close capabilities and
	// fence are required for the live hand-over, not for that decision.
	if !completed && len(missing) != 0 {
		exhaustion.StopEvent = quotaCapabilityStopEventID(event)
		if pool, _ := quotaStopReasonFields(event.Reason); spawnargs.ValuePattern.MatchString(pool) {
			exhaustion.Pool = pool
		}
		why := quotaHandoverCapabilityRefusal + strings.Join(missing, ", ")
		result := h.refuseAnnouncedHandover(ctx, exhaustion, holder, role, why)
		if result.acted() || result.why == handedOverStopWhy {
			return quotaStopSettled
		}
		return quotaStopRetry
	}
	if !exists || (state != "claimed" && state != "spawned" && !completed) || !spawnargs.ValuePattern.MatchString(pool) {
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
	if completed && (in.bound != holder.Job || (in.state != "developing" && in.state != "reviewing")) {
		h.logger.Info("quota-stop hand-over skipped", "job", event.JobID, "node", machine, "reason", "job_record", "state", state)
		return quotaStopSettled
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
	if completed {
		if stopNotOfRevivedAttempt(status.Completed, status.Attempt, event.EventID) {
			h.logger.Info("quota-stop hand-over skipped", "job", event.JobID, "node", machine, "reason", "stop_not_of_revived_attempt",
				"completed", status.Completed, "attempt", status.Attempt, "stop", event.EventID)
			return quotaStopSettled
		}
		// hk still records READY. The stop can have an owner decision, but
		// cannot authorize a close or successor (docs/quota-stop.md).
		exhaustion.StopEvent = quotaCapabilityStopEventID(event)
		stopPool, resetAt := quotaStopReasonFields(event.Reason)
		if spawnargs.ValuePattern.MatchString(stopPool) {
			exhaustion.Pool = stopPool
		}
		if quotaStopReasonResetObserved(event.Reason) {
			exhaustion.Reset, _ = time.Parse(time.RFC3339, resetAt)
		}
		result = h.refuseAnnouncedHandover(ctx, exhaustion, holder, role, quotaHandoverRevivedAuthorRefusal)
	} else if in.bound != holder.Job {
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

// stopNotOfRevivedAttempt reports a stop the ledger proves is not one of the
// running revived attempt (hk 10201): the three are event file names, and only
// completion < attempt < stop is such a stop. A name the hub cannot order, or a
// completion an older node does not send, proves nothing.
func stopNotOfRevivedAttempt(completed, attempt, stop string) bool {
	c, completedOK := hubEventSequence(completed)
	a, attemptOK := hubEventSequence(attempt)
	s, stopOK := hubEventSequence(stop)
	return completedOK && attemptOK && stopOK && !(c < a && a < s)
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

// quotaCapabilityStopEventID gives an ID-less producer the same refusal
// identity on each delivery without changing the wire receipt or relay key.
func quotaCapabilityStopEventID(event hubJobEventPayload) string {
	if event.EventID != "" {
		return event.EventID
	}
	sum := sha256.Sum256([]byte(relayEventDedupeKey("job.lost", event)))
	return "legacy-quota-stop:" + hex.EncodeToString(sum[:])
}

// savedStopOutcome resolves the durable outcome of an announcement (its producer
// event id) before anything about the node or its capabilities is consulted: a
// stop that has its hand-over row or its stored refusal never takes a fallback
// chosen from today's capabilities (hk 5780 review). A hand-over row owns the
// receipt. A stored refusal owns the decision, and its notice is finished (the
// same idempotent notice) before the receipt. found is false for a stop with no
// saved outcome. The caller holds the job's lock.
func (h *HubServer) savedStopOutcome(ctx context.Context, event hubJobEventPayload) (outcome quotaStopOutcome, found bool) {
	stopEvent := quotaCapabilityStopEventID(event)
	rows, err := h.inbox.store.poolActionsOf(ctx, event.JobID)
	if err != nil {
		return quotaStopRetry, true
	}
	for _, row := range rows {
		handover := row.Data.Handover
		if handover == nil || handover.StopEvent != stopEvent {
			continue
		}
		switch row.Data.Kind {
		case poolActionKindHandover:
			return quotaStopSettled, true
		case poolActionKindRefusal:
			task := hubSpawnTask{Job: event.JobID, Owner: row.Data.Owner}
			exhaustion := poolExhaustion{Pool: handover.Pool, Cause: handover.Cause, StopSeq: handover.StopSeq, StopEvent: handover.StopEvent}
			if handover.Reason == quotaHandoverRevivedAuthorRefusal {
				exhaustion.Reset = handover.exhaustion().Reset
			}
			if result := h.notifyPoolExhaustedAs(ctx, exhaustion, task, "implementer", handover.Reason, poolStopNoticeID(event.JobID, stopEvent)); result.acted() {
				return quotaStopSettled, true
			}
			return quotaStopRetry, true
		}
	}
	return quotaStopRetry, false
}
