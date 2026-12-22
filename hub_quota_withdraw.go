package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/fleet"
)

// quotaPredecessorRevoked is the reason a quota-stop successor is withdrawn
// with: its predecessor's owner closed or revoked the job (hk 9016).
const quotaPredecessorRevoked = "predecessor_revoked"

// quotaRevocationKeep is how long a settled owner revocation stays on record: past
// it no replacement of that job can still be in flight (the replacement budget plus
// the slack), so the fact has no more readers.
const quotaRevocationKeep = quotaReplaceBudget + quotaReplaceSlack

// quotaOwnerRevocation is the owner's close or revocation of a job, as the hub
// received it from the owning node under the current node and epoch fence. It is
// recorded on its own, never inferred from a loss flag or a heartbeat, and
// without the job's lock: a replacement holds that lock for minutes.
type quotaOwnerRevocation struct {
	Job   string    `json:"job"`
	Node  string    `json:"node"`
	Epoch uint64    `json:"epoch"`
	At    time.Time `json:"at"`
}

func (h *HubServer) quotaRevocationPath(job string) (string, error) {
	if h.ownerTransferDir == "" || !hubJobIDPattern.MatchString(job) {
		return "", errors.New("quota revocation store unavailable")
	}
	return filepath.Join(h.ownerTransferDir, "_quota_revocations", job+".json"), nil
}

// recordQuotaOwnerRevocation keeps the revocation in memory and, when the hub has
// its owner state directory, on disk, so a restart resumes the withdrawal.
func (h *HubServer) recordQuotaOwnerRevocation(machineID string, event hubJobEventPayload) {
	revocation := quotaOwnerRevocation{Job: event.JobID, Node: machineID, Epoch: event.Epoch, At: h.now().UTC()}
	h.quotaRevokedMu.Lock()
	if h.quotaRevoked == nil {
		h.quotaRevoked = make(map[string]quotaOwnerRevocation)
	}
	if _, held := h.quotaRevoked[event.JobID]; !held {
		h.quotaRevoked[event.JobID] = revocation
	}
	h.quotaRevokedMu.Unlock()
	path, err := h.quotaRevocationPath(event.JobID)
	if err != nil {
		return
	}
	if _, err := os.Stat(path); err == nil {
		return
	}
	body, err := json.Marshal(revocation)
	if err == nil {
		if err = os.MkdirAll(filepath.Dir(path), 0o700); err == nil {
			err = durable.ReplaceFileAtomically(path, ".revocation-*", body, 0o600)
		}
	}
	if err != nil {
		h.logger.Warn("quota-stop owner revocation not persisted", "job", event.JobID, "error", err.Error())
	}
}

// quotaOwnerRevoked reports whether the owner revoked job or a job it was quota-
// replaced from: closing the root of a chain ends every replacement of it.
func (h *HubServer) quotaOwnerRevoked(job string) bool {
	for range quotaReplaceMax + 1 {
		h.quotaRevokedMu.Lock()
		_, held := h.quotaRevoked[job]
		h.quotaRevokedMu.Unlock()
		if held {
			return true
		}
		if path, err := h.quotaRevocationPath(job); err == nil {
			if _, err := os.Stat(path); err == nil {
				return true
			}
		}
		match := quotaSuccessorJob.FindStringSubmatch(job)
		if match == nil {
			return false
		}
		job = match[1]
	}
	return false
}

// quotaRevokedJobs lists the jobs with a recorded owner revocation.
func (h *HubServer) quotaRevokedJobs() []string {
	seen := map[string]bool{}
	var jobs []string
	h.quotaRevokedMu.Lock()
	for job := range h.quotaRevoked {
		seen[job] = true
		jobs = append(jobs, job)
	}
	h.quotaRevokedMu.Unlock()
	if h.ownerTransferDir != "" {
		entries, _ := os.ReadDir(filepath.Join(h.ownerTransferDir, "_quota_revocations"))
		for _, entry := range entries {
			if job, ok := strings.CutSuffix(entry.Name(), ".json"); ok && !entry.IsDir() && !seen[job] && hubJobIDPattern.MatchString(job) {
				jobs = append(jobs, job)
			}
		}
	}
	return jobs
}

// settleQuotaOwnerRevocation drops a revocation whose withdrawal is complete once
// no replacement of the job can still be in flight.
func (h *HubServer) settleQuotaOwnerRevocation(job string) {
	var at time.Time
	h.quotaRevokedMu.Lock()
	if revocation, held := h.quotaRevoked[job]; held {
		at = revocation.At
	}
	h.quotaRevokedMu.Unlock()
	path, err := h.quotaRevocationPath(job)
	if at.IsZero() && err == nil {
		if body, readErr := os.ReadFile(path); readErr == nil {
			var revocation quotaOwnerRevocation
			if json.Unmarshal(body, &revocation) == nil {
				at = revocation.At
			}
		}
	}
	if at.IsZero() || h.now().Sub(at) < quotaRevocationKeep {
		return
	}
	h.quotaRevokedMu.Lock()
	delete(h.quotaRevoked, job)
	h.quotaRevokedMu.Unlock()
	if err == nil {
		_ = os.Remove(path)
	}
}

// quotaPredecessorEnded reports whether the hub holds an end of job that must stop
// a replacement from carrying it on: the owner's recorded revocation (of the job or
// the root of its chain), a node-reported job.revoked or completion on the job
// record, or a final loss. A quota stop's own non-final job.lost sets none. how
// names which record said so. The hk record's own state is read by the caller.
func (h *HubServer) quotaPredecessorEnded(job string) (ended bool, how string) {
	if h.quotaOwnerRevoked(job) {
		return true, "revoked"
	}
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

// revocationFenced reports whether event is a revocation of the current
// assignment: the registered record names the reporting node and the event's
// epoch (the fence observeJobRevocation applies, read without its lock wait).
func (h *HubServer) revocationFenced(machineID string, event hubJobEventPayload) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	job := h.jobs[event.JobID]
	return job != nil && !job.Reassigning && job.Epoch == event.Epoch && job.Node == machineID
}

// noteQuotaOwnerRevocation records the revocation when the registered record
// fences it. The websocket reader calls it before the observers that wait for the
// job's lock, so the fact is on record however long a replacement holds that lock.
func (h *HubServer) noteQuotaOwnerRevocation(machineID string, event hubJobEventPayload) bool {
	if h.inbox == nil || event.JobID == "" || !h.revocationFenced(machineID, event) {
		return false
	}
	h.recordQuotaOwnerRevocation(machineID, event)
	return true
}

// startQuotaSuccessorWithdrawal records the owner's revocation of the job event
// names, then withdraws its quota-stop successors, off the node's websocket
// reader. A revocation the registered record does not fence (a former owner's, a
// stale epoch) does nothing. The recorded revocation is what the reconcile pass
// resumes from, so a withdrawal that cannot finish now (a node offline, a
// successor still settling, a restart) is retried.
func (h *HubServer) startQuotaSuccessorWithdrawal(machineID string, event hubJobEventPayload) {
	old := event.JobID
	if !h.noteQuotaOwnerRevocation(machineID, event) {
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
// revoked, and follows the replacement chain to its live end (old-q1 replaced by
// old-q2): a request not yet bound is cancelled, a stopped landed job's pane is
// closed through the held-pane close and its record ends lost, a working one is
// ended through the owner's job close and, for a reviewer, a forced job.reap
// (hk 9016, hk 9785). Each hop takes that job's lock,
// the one a replacement holds from its record read through its wait. Only a
// successor the claim itself recorded as its predecessor's replacement is touched
// (quotaLineageHolds): a job the owner spawned under the next name in the chain is
// not. It reports whether nothing is left to do; false asks for a later retry.
func (h *HubServer) withdrawQuotaSuccessor(ctx context.Context, old string, fenced func() bool, resume bool) bool {
	cur := old
	for range quotaReplaceMax + 1 {
		next, settled := h.withdrawQuotaHop(ctx, cur, fenced, resume)
		if !settled {
			return false
		}
		if next == "" {
			return true
		}
		cur = next
	}
	return true
}

// withdrawQuotaHop is one link of the chain: the successor of old. It returns the
// successor's own job when that job already ended, so the chain goes on from it.
func (h *HubServer) withdrawQuotaHop(ctx context.Context, old string, fenced func() bool, resume bool) (next string, settled bool) {
	successorJob, _, ok := quotaReplacementJob(old)
	if !ok {
		return "", true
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
		if !resume {
			h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "pool_action_pending")
		}
		return "", false
	}
	defer unlock()
	if fenced != nil && !fenced() {
		return "", true // the assignment moved on while this waited for the job's lock.
	}
	store := h.inbox.store
	holder, err := store.latestSpawnForJob(ctx, old)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", true
		}
		h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "reason", "holder_unavailable", "error", err.Error())
		return "", false
	}
	wait := h.quotaWait
	if wait <= 0 {
		wait = quotaReplaceWait
	}
	for range 3 {
		successor, err := store.latestSpawnForJob(ctx, successorJob)
		if err != nil {
			if errors.Is(err, sql.ErrNoRows) {
				return "", true
			}
			h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "successor_unavailable", "error", err.Error())
			return "", false
		}
		if !quotaLineageHolds(successor, holder, old) {
			return "", true
		}
		switch {
		case successor.Status == "accepted" && successor.Node == nil && !spawnHoldsClaim(successor):
			changed, err := h.withdrawHandoverSuccessor(ctx, successor, quotaPredecessorRevoked)
			if err != nil {
				h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "withdraw_failed", "error", err.Error())
				return "", false
			}
			if changed {
				h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successorJob, "reason", quotaPredecessorRevoked)
				return "", true
			}
			// The request moved on since the read: look at it again.
		case spawnStatusActive(successor.Status) && resume:
			return "", false // the next pass looks again.
		case spawnStatusActive(successor.Status):
			// Bound or sent: it can still land, and a landed job is closed below.
			// Waiting is only an observation of the outcome, never a cancel.
			if _, done, _ := h.awaitSpawnOutcomeKnown(ctx, successor.Request.RequestID, wait); !done {
				h.logger.Warn("quota-stop successor withdrawal not run", "job", old, "successor", successorJob, "reason", "successor_unsettled", "status", successor.Status)
				return "", false
			}
		case successor.Status == "succeeded":
			return h.closeLandedQuotaSuccessor(ctx, old, successor)
		default:
			return "", true // ended without a job: nothing runs.
		}
	}
	return "", false
}

// closeLandedQuotaSuccessor closes a landed successor's pane and ends its record
// lost with quotaPredecessorRevoked. A pane or record it cannot read is left for
// a later pass: nothing is written on a guess. A successor whose record already
// ended (it was itself replaced, or finished) hands the chain on from its job.
func (h *HubServer) closeLandedQuotaSuccessor(ctx context.Context, old string, successor hubSpawnTask) (next string, settled bool) {
	warn := func(reason string, kv ...any) {
		h.logger.Warn("quota-stop successor withdrawal not run", append([]any{"job", old, "successor", successor.Job, "reason", reason}, kv...)...)
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		warn("spawn_config_unavailable")
		return "", false
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, successor.Job)
	cancel()
	if err != nil {
		warn("job_record_unavailable", "error", err.Error())
		return "", false
	}
	if state, _ := record["state"].(string); !exists || hkTerminalState(state) {
		return successor.Job, true // already over: the chain may go on from it.
	}
	name := heldAgentName(successor, record)
	probe := h.probeHeldPane(ctx, spawnHolderHost(successor), successor.Outcome.Pane, name)
	switch probe.state {
	case heldPanePresent:
		if !nodePaneClosableStatus[probe.row.AgentStatus] {
			// pane.close never closes a working pane.
			return h.closeWorkingQuotaSuccessor(ctx, app, old, successor, name, warn)
		}
		// No open-question guard: the owner ended the job, nobody waits on it.
		if closed, reason := h.closeHeldPane(ctx, successor, name, probe.row, ""); !closed {
			warn("pane_not_closed", "pane", successor.Outcome.Pane, "close", reason)
			return "", false
		}
	case heldPaneAbsent:
	default:
		warn("pane_unknown", "probe", probe.reason)
		return "", false
	}
	if lost, reason := h.markHolderJobLostBecause(ctx, app, successor, name, quotaPredecessorRevoked); !lost {
		warn("record_not_written", "write", reason)
		return "", false
	}
	h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successor.Job, "reason", quotaPredecessorRevoked)
	return "", true
}

// closeWorkingQuotaSuccessor ends a successor pane.close cannot take, one still
// working. The owner's job close on its node (job.close, outcome superseded)
// writes job.revoked into the node's ledger and nothing else: the pane works on
// and `panewire done` still completes the hk record (hk 9785). So a reviewer is
// then reaped with force and its record ends lost with quotaPredecessorRevoked.
// Any other role is left running: its worktree can hold unpushed work. Only a
// close receipt, or the node's refusal naming the terminal record that already
// stands, counts: an unknown job or a failure is unconfirmed
// (docs/quota-stop.md, "Withdrawing a successor").
func (h *HubServer) closeWorkingQuotaSuccessor(ctx context.Context, app hubLostJobApp, old string, successor hubSpawnTask, name string, warn func(string, ...any)) (next string, settled bool) {
	host, wait := spawnHolderHost(successor), hubNodeWait(h.nodeCommandWait, hubNodeCommandWait)
	withdrawn := func() {
		h.logger.Info("quota-stop successor withdrawn", "job", old, "successor", successor.Job, "reason", quotaPredecessorRevoked, "via", "job_close")
	}
	req := hubJobCloseRequest{Job: successor.Job, Lane: successor.Owner, Outcome: "superseded", Reason: quotaPredecessorRevoked}
	var result hubJobCloseResult
	if !h.nodeCall(ctx, host, nodeCommandJobClose, req, wait, &result) {
		warn("job_close_unconfirmed")
		return "", false
	}
	receipt := result.Failure == "" && result.Refusal == "" && result.Name != ""
	_, standing, refusedEnded := strings.Cut(result.Refusal, "already has a terminal record (")
	if !receipt && !refusedEnded {
		warn("job_close_unconfirmed", "failure", result.Failure, "refusal", result.Refusal)
		return "", false
	}
	if spawn, err := fleet.ValidateSubmission(successor.Request); err != nil || spawn.Role != reviewerRole {
		if receipt { // an earlier pass's close says nothing again.
			withdrawn()
		}
		return "", false
	}
	// standing begins with the terminal record's file name, <seq>-<kind>.json.
	if file, _, _ := strings.Cut(standing, ")"); refusedEnded && !strings.HasSuffix(file, "-"+jobCloseKind+".json") {
		return "", false // it completed: a later pass reads the ended record.
	}
	commandStart := h.now().UTC()
	var reaped nodeJobReapResult
	answered, code := h.nodeCallCode(ctx, host, nodeCommandJobReap, nodeJobReapArgs{Job: successor.Job, Lane: successor.Owner, Force: true}, wait, &reaped, nil)
	if !answered || reaped.Outcome != nodeJobReapClosed && reaped.Outcome != nodeJobReapPaneGone {
		warn("pane_not_closed", "pane", successor.Outcome.Pane, "outcome", firstNonempty(reaped.Outcome, code, "no_answer"))
		return "", false
	}
	// job.reap looks up only the pane id the job landed in, and a pane herdr
	// moved has another one. So pane-gone counts only when a list read now has
	// the successor's name nowhere else.
	if reaped.Outcome == nodeJobReapPaneGone {
		if at := h.probeNodePanes(ctx, host, "", name); at.state != heldPaneAbsent && (at.state != heldPanePresent || at.row.PaneID != reaped.Pane) {
			warn("pane_not_closed", "pane", successor.Outcome.Pane, "outcome", reaped.Outcome, "listed", firstNonempty(at.row.PaneID, at.reason))
			return "", false
		}
	}
	h.recordJobReaped(host, successor.Job, reaped.Pane, commandStart)
	lost, why := h.markHolderJobLostBecause(ctx, app, successor, name, quotaPredecessorRevoked)
	// Otherwise the record says how the job ended: the other successes
	// ("completed", the hub's own "hk_lost") also cover one that ended another
	// way first, and a failed or missing answer can hide a write that landed.
	if !lost || why != nodeJobMarkLostLost {
		readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		record, exists, err := app.ExistingJob(readCtx, successor.Job)
		cancel()
		if state, _ := record["state"].(string); err != nil || !exists || !hkTerminalState(state) {
			warn("record_not_written", "write", why)
			return "", false
		}
		if !quotaRecordWithdrawn(record) {
			return successor.Job, true // its own end stays; the chain goes on from it.
		}
	}
	withdrawn()
	return "", true
}

// quotaRecordWithdrawn reports whether an hk record is a successor the hub
// withdrew: lost with the reason closeLandedQuotaSuccessor writes.
func quotaRecordWithdrawn(record map[string]any) bool {
	state, _ := record["state"].(string)
	reason, _ := record["end_reason"].(string)
	return state == "lost" && reason == quotaPredecessorRevoked
}
