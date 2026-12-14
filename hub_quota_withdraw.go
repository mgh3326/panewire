package panewire

import (
	"context"
	"database/sql"
	"errors"
	"io"
	"strings"
	"time"
)

// quotaPredecessorRevoked is the reason a quota-stop successor is withdrawn
// with: its predecessor's owner closed or revoked the job (hk 9016).
const quotaPredecessorRevoked = "predecessor_revoked"

// quotaPredecessorEnded reports whether the hub holds an owner close or
// revocation of job: a node-reported job.revoked ends the hub's job record
// (observeJobRevocation) and its owner assignment on disk, and a final loss ends
// both the same way. A quota stop's own non-final job.lost sets neither. how
// names which record said so. The hk record's own state is read by the caller.
func (h *HubServer) quotaPredecessorEnded(job string) (ended bool, how string) {
	h.mu.Lock()
	record := h.jobs[job]
	closed := record != nil && record.Completed
	h.mu.Unlock()
	if closed {
		return true, "revoked"
	}
	if assignment, found, err := h.ownerAssignment(job); err == nil && found && assignment.Ended {
		return true, "revoked"
	}
	return false, ""
}

// quotaPredecessorRevokedByOwner is quotaPredecessorEnded without a final loss:
// the owner's close or revocation (or a completion), recorded in memory or in the
// owner assignment on disk. A final job.lost is the watcher's, and a replaced
// predecessor gets one: it never withdraws the successor that replaced it.
func (h *HubServer) quotaPredecessorRevokedByOwner(job string) bool {
	h.mu.Lock()
	record := h.jobs[job]
	closed := record != nil && record.Completed && !record.LostSettled
	h.mu.Unlock()
	if closed {
		return true
	}
	assignment, found, err := h.ownerAssignment(job)
	return err == nil && found && assignment.Ended && !assignment.Lost
}

// revocationFenced reports whether event is a revocation of the current
// assignment: the registered record names the reporting node and the event's
// epoch (the fence observeJobRevocation applies, read without its lock wait).
func (h *HubServer) revocationFenced(machineID string, event hubJobEventPayload) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	job := h.jobs[event.JobID]
	return job != nil && !job.Reassigning && job.Epoch == event.Epoch && job.Node == machineID
}

// startQuotaSuccessorWithdrawal withdraws the quota-stop successor of the job
// event revokes, off the node's websocket reader. Most revoked jobs have no
// successor and the call returns after one store read. A revocation that the
// registered record does not fence (a former owner's, a stale epoch) does
// nothing. A withdrawal that cannot finish now is resumed by the reconcile pass.
func (h *HubServer) startQuotaSuccessorWithdrawal(machineID string, event hubJobEventPayload) {
	old := event.JobID
	if h.inbox == nil || old == "" || !h.revocationFenced(machineID, event) {
		return
	}
	h.closeMu.Lock()
	if h.closed {
		h.closeMu.Unlock()
		return
	}
	h.spawnWorkers.Add(1)
	h.closeMu.Unlock()
	go func() {
		defer h.spawnWorkers.Done()
		h.withdrawQuotaSuccessor(h.closeCtx, old, func() bool { return h.revocationFenced(machineID, event) }, false)
	}()
}

// withdrawQuotaSuccessor ends the quota-stop successor of old, a job its owner
// revoked: a request not yet bound is cancelled, a landed job's pane is closed
// through the held-pane close and its record ends lost (hk 9016). It takes old's
// job lock, the one a replacement holds from its record read through its wait, so
// a replacement still claiming a successor has finished before this looks. Only a
// successor the claim itself recorded as old's replacement is touched
// (quotaLineageHolds): a job the owner spawned under the next name in the chain is
// not.
func (h *HubServer) withdrawQuotaSuccessor(ctx context.Context, old string, fenced func() bool, resume bool) {
	successorJob, _, ok := quotaReplacementJob(old)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, quotaReplaceBudget+quotaReplaceSlack)
	defer cancel()
	lockJob := h.lockWithoutPoolAction
	if resume {
		// The periodic pass never waits for a job's lock, nor for a sent successor.
		lockJob = h.tryLockWithoutPoolAction
	}
	unlock, free := lockJob(ctx, old)
	if !free {
		if resume {
			return
		}
		h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "pool_action_pending")
		return
	}
	defer unlock()
	if fenced != nil && !fenced() {
		return // the assignment moved on while this waited for the job's lock.
	}
	store := h.inbox.store
	holder, err := store.latestSpawnForJob(ctx, old)
	if err != nil {
		if !errors.Is(err, sql.ErrNoRows) {
			h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "reason", "holder_unavailable", "error", err.Error())
		}
		return
	}
	wait := h.quotaWait
	if wait <= 0 {
		wait = quotaReplaceWait
	}
	for range 3 {
		successor, err := store.latestSpawnForJob(ctx, successorJob)
		if err != nil {
			if !errors.Is(err, sql.ErrNoRows) {
				h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "successor_unavailable", "error", err.Error())
			}
			return
		}
		if !quotaLineageHolds(successor, holder, old) {
			return
		}
		switch {
		case successor.Status == "accepted" && successor.Node == nil && !spawnHoldsClaim(successor):
			changed, err := h.withdrawHandoverSuccessor(ctx, successor, quotaPredecessorRevoked)
			if err != nil {
				h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "withdraw_failed", "error", err.Error())
				return
			}
			if changed {
				h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successorJob, "reason", quotaPredecessorRevoked)
				return
			}
			// The request moved on since the read: look at it again.
		case spawnStatusActive(successor.Status) && resume:
			return // the next pass looks again.
		case spawnStatusActive(successor.Status):
			// Bound or sent: it can still land, and a landed job is closed below.
			// Waiting is only an observation of the outcome, never a cancel.
			if _, settled, _ := h.awaitSpawnOutcomeKnown(ctx, successor.Request.RequestID, wait); !settled {
				h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "successor_unsettled", "status", successor.Status)
				return
			}
		case successor.Status == "succeeded":
			h.closeLandedQuotaSuccessor(ctx, old, successor)
			return
		default:
			return // ended without a job: nothing runs.
		}
	}
}

// closeLandedQuotaSuccessor closes a landed successor's pane and ends its record
// lost with quotaPredecessorRevoked. A pane or record it cannot read is left for
// the operator: nothing is written on a guess.
func (h *HubServer) closeLandedQuotaSuccessor(ctx context.Context, old string, successor hubSpawnTask) {
	warn := func(reason string, kv ...any) {
		h.logger.Warn("quota-stop successor withdrawal not run", append([]any{"job", old, "successor", successor.Job, "reason", reason}, kv...)...)
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		warn("spawn_config_unavailable")
		return
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, successor.Job)
	cancel()
	if err != nil {
		warn("job_record_unavailable", "error", err.Error())
		return
	}
	if state, _ := record["state"].(string); !exists || hkTerminalState(state) {
		return // already over: nothing to close.
	}
	name := heldAgentName(successor, record)
	probe := h.probeHeldPane(ctx, spawnHolderHost(successor), successor.Outcome.Pane, name)
	switch probe.state {
	case heldPanePresent:
		if !nodePaneClosableStatus[probe.row.AgentStatus] {
			// pane.close never closes a working pane. The owner's job close ends the
			// job on its node (a later `panewire done` is job_lost) and its reaper
			// closes the pane; this pass or the next closes the pane and writes the
			// record once the pane stops.
			h.closeWorkingQuotaSuccessor(ctx, old, successor, warn)
			return
		}
		// No open-question guard: the owner ended the job, nobody waits on it.
		if closed, reason := h.closeHeldPane(ctx, successor, name, probe.row, ""); !closed {
			warn("pane_not_closed", "pane", successor.Outcome.Pane, "close", reason)
			return
		}
	case heldPaneAbsent:
	default:
		warn("pane_unknown", "probe", probe.reason)
		return
	}
	if lost, reason := h.markHolderJobLostBecause(ctx, app, successor, name, quotaPredecessorRevoked); !lost {
		warn("record_not_written", "write", reason)
		return
	}
	h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successor.Job, "reason", quotaPredecessorRevoked)
}

// quotaRecordWithdrawn reports whether an hk record is a successor the hub
// withdrew: lost with the reason closeLandedQuotaSuccessor writes.
func quotaRecordWithdrawn(record map[string]any) bool {
	state, _ := record["state"].(string)
	reason, _ := record["end_reason"].(string)
	return state == "lost" && reason == quotaPredecessorRevoked
}

// closeWorkingQuotaSuccessor ends a working successor through the owner's job
// close on its node (job.close, outcome superseded): the ledger gets the
// terminal record, so the worker's `panewire done` is refused and the reaper
// closes the pane. A refusal (the job already carries a terminal record) is not
// a failure.
func (h *HubServer) closeWorkingQuotaSuccessor(ctx context.Context, old string, successor hubSpawnTask, warn func(string, ...any)) {
	req := hubJobCloseRequest{Job: successor.Job, Lane: successor.Owner, Outcome: "superseded", Reason: quotaPredecessorRevoked}
	var result hubJobCloseResult
	if !h.nodeCall(ctx, spawnHolderHost(successor), nodeCommandJobClose, req, hubNodeCommandWait, &result) {
		warn("job_close_unconfirmed")
		return
	}
	if result.Failure != "" || result.Refusal != "" && result.Refusal != "job_unknown" && !strings.Contains(result.Refusal, "terminal") {
		warn("job_close_refused", "failure", result.Failure, "refusal", result.Refusal)
		return
	}
	h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successor.Job, "reason", quotaPredecessorRevoked, "via", "job_close")
}
