package panewire

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type hubOwnerGrant struct {
	job, node string
	epoch     uint64
}

type hubOwnerWork struct {
	mu         sync.Mutex
	running    sync.WaitGroup
	closed     bool
	sweepSlots chan struct{}
	liveSlots  chan struct{}
	confirmed  map[string]hubOwnerGrant
	seeding    map[string]bool
	recovering map[string]bool
	// refused remembers a grant hk refused with job_host_forbidden until its
	// backoff passes. A different grant for the job is not held back by it.
	refused map[string]hubOwnerRefusal
}

const (
	// Four sweep slots limit startup bursts against handoffkeep.
	hubOwnerSweepSeedLimit = 4
	// Eight live slots leave room for heartbeat and landing recovery during a sweep.
	hubOwnerLiveSeedLimit = 8
)

type hubOwnerRefusal struct {
	grant hubOwnerGrant
	until time.Time
}

// ownerHostForbiddenCode is hk's refusal when the hub's client lacks a host
// grant for the job's record.
const ownerHostForbiddenCode = "job_host_forbidden"

// scheduleOwnerSeed keeps HK I/O off the node's heartbeat reader and makes
// overlapping landings and heartbeats share one attempt per job.
func (h *HubServer) scheduleOwnerSeed(assignment hubOwnerAssignment) {
	h.scheduleOwnerSeedWithSlot(assignment, false, nil)
}

// scheduleOwnerSweepSeed reserves the job before waiting, so a live seed cannot
// duplicate an attempt queued by the startup sweep.
func (h *HubServer) scheduleOwnerSweepSeed(ctx context.Context, assignment hubOwnerAssignment) {
	h.scheduleOwnerSeedWithSlot(assignment, true, ctx)
}

func (h *HubServer) scheduleOwnerSeedWithSlot(assignment hubOwnerAssignment, sweep bool, sweepCtx context.Context) {
	if assignment.Ended {
		return
	}
	grant := hubOwnerGrant{job: assignment.Job, node: assignment.Node, epoch: assignment.Epoch}
	work := &h.ownerWork
	work.mu.Lock()
	if work.closed || work.confirmed[assignment.Job] == grant || work.seeding[assignment.Job] {
		work.mu.Unlock()
		return
	}
	if refusal, ok := work.refused[assignment.Job]; ok && refusal.grant == grant && h.now().Before(refusal.until) {
		work.mu.Unlock()
		return
	}
	if work.seeding == nil {
		work.seeding = make(map[string]bool)
	}
	var slots chan struct{}
	if sweep {
		if work.sweepSlots == nil {
			work.sweepSlots = make(chan struct{}, hubOwnerSweepSeedLimit)
		}
		slots = work.sweepSlots
	} else {
		if work.liveSlots == nil {
			work.liveSlots = make(chan struct{}, hubOwnerLiveSeedLimit)
		}
		slots = work.liveSlots
	}
	work.seeding[assignment.Job] = true
	work.running.Add(1)
	work.mu.Unlock()
	if sweep {
		select {
		case slots <- struct{}{}:
		case <-sweepCtx.Done():
			h.finishOwnerSeed(assignment.Job, grant, false)
			work.running.Done()
			return
		case <-h.closeCtx.Done():
			h.finishOwnerSeed(assignment.Job, grant, false)
			work.running.Done()
			return
		}
		go h.runOwnerSeed(assignment, grant, slots)
		return
	}
	go func() {
		select {
		case slots <- struct{}{}:
			h.runOwnerSeed(assignment, grant, slots)
		case <-h.closeCtx.Done():
			h.finishOwnerSeed(assignment.Job, grant, false)
			work.running.Done()
		}
	}()
}

func (h *HubServer) runOwnerSeed(assignment hubOwnerAssignment, grant hubOwnerGrant, slots chan struct{}) {
	work := &h.ownerWork
	defer func() {
		<-slots
		work.running.Done()
	}()
	if h.closeCtx.Err() != nil {
		h.finishOwnerSeed(assignment.Job, grant, false)
		return
	}
	ctx, cancel := context.WithTimeout(h.closeCtx, nodeLoopHKTimeout)
	confirmed := h.seedOwnerAssignment(ctx, assignment)
	cancel()
	h.finishOwnerSeed(assignment.Job, grant, confirmed)
}

func (h *HubServer) finishOwnerSeed(job string, grant hubOwnerGrant, confirmed bool) {
	work := &h.ownerWork
	work.mu.Lock()
	defer work.mu.Unlock()
	delete(work.seeding, job)
	if confirmed {
		if work.confirmed == nil {
			work.confirmed = make(map[string]hubOwnerGrant)
		}
		work.confirmed[job] = grant
	}
}

// noteOwnerSeedOutcome records what hk said about this grant's owner write. A
// job_host_forbidden refusal starts the backoff for that grant; any other
// outcome clears it, so the next attempt follows the ordinary retry rules.
func (h *HubServer) noteOwnerSeedOutcome(assignment hubOwnerAssignment, err error) {
	var backend *fleet.BackendError
	forbidden := errors.As(err, &backend) && backend.Status == http.StatusForbidden && backend.Code == ownerHostForbiddenCode
	work := &h.ownerWork
	work.mu.Lock()
	defer work.mu.Unlock()
	if !forbidden {
		delete(work.refused, assignment.Job)
		return
	}
	if work.refused == nil {
		work.refused = make(map[string]hubOwnerRefusal)
	}
	work.refused[assignment.Job] = hubOwnerRefusal{
		grant: hubOwnerGrant{job: assignment.Job, node: assignment.Node, epoch: assignment.Epoch},
		until: h.now().Add(hubOwnerForbiddenBackoff),
	}
}

// ownerSeedFailureAttrs is the adoption warning's attributes. The hk code is
// included only when it is a bare identifier; the reason text and body never are.
func ownerSeedFailureAttrs(job string, err error) []any {
	attrs := []any{"job", job}
	var backend *fleet.BackendError
	if errors.As(err, &backend) {
		if code := backend.SafeCode(); code != "" {
			attrs = append(attrs, "code", code)
		}
	}
	return append(attrs, "error", err)
}

func (h *HubServer) scheduleOwnerRecovery(machine string, agent *hubAgent) {
	work := &h.ownerWork
	work.mu.Lock()
	if work.closed || work.recovering[machine] {
		work.mu.Unlock()
		return
	}
	if work.recovering == nil {
		work.recovering = make(map[string]bool)
	}
	work.recovering[machine] = true
	work.running.Add(1)
	work.mu.Unlock()
	go func() {
		defer work.running.Done()
		defer func() {
			work.mu.Lock()
			delete(work.recovering, machine)
			work.mu.Unlock()
		}()
		ctx, cancel := context.WithTimeout(h.closeCtx, nodeLoopHKTimeout)
		defer cancel()
		recovered := h.recoverOwnerTransfers(ctx, machine)
		if h.restoreOwnerAssignments(ctx, machine) || recovered {
			h.queueHeartbeatAssignments(machine, agent)
		}
	}()
}

func (h *HubServer) closeOwnerWork() {
	work := &h.ownerWork
	work.mu.Lock()
	work.closed = true
	work.mu.Unlock()
	work.running.Wait()
}

// restoreOwnerAssignments rebuilds a successor from its durable assignment if
// the hub stopped after retiring the transfer journal but before delivery.
func (h *HubServer) restoreOwnerAssignments(ctx context.Context, machine string) bool {
	if h.ownerTransferDir == "" || !machineIDPattern.MatchString(machine) {
		return false
	}
	entries, err := os.ReadDir(filepath.Join(h.ownerTransferDir, "_assignments"))
	if err != nil {
		return false
	}
	restored := false
	for _, entry := range entries {
		if ctx.Err() != nil {
			break
		}
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		job := strings.TrimSuffix(entry.Name(), ".json")
		assignment, found, err := h.ownerAssignment(job)
		if err != nil || !found || assignment.Ended || assignment.From == "" || assignment.Node != machine {
			continue
		}
		if h.restoreOwnerAssignment(ctx, assignment) {
			restored = true
		}
	}
	return restored
}

func (h *HubServer) restoreOwnerAssignment(ctx context.Context, assignment hubOwnerAssignment) bool {
	unlock, err := h.poolActionLocks.lock(ctx, assignment.Job)
	if err != nil {
		return false
	}
	defer unlock()
	current, found, err := h.ownerAssignment(assignment.Job)
	if err != nil || !found || !sameOwnerAssignment(current, assignment) {
		return false
	}
	pending, err := h.hasPendingOwnerTransfer(assignment.Job)
	if err != nil || pending {
		return false
	}
	h.mu.Lock()
	if known := h.jobs[assignment.Job]; known != nil {
		if known.Node != assignment.Node || known.Epoch != assignment.Epoch {
			h.mu.Unlock()
			return false
		}
		h.restoreAssignmentFencesLocked(known, assignment)
		predecessors := make([]string, 0, len(known.FencedNodes))
		for node := range known.FencedNodes {
			predecessors = append(predecessors, node)
		}
		h.mu.Unlock()
		for _, node := range predecessors {
			h.tryPendingRevocations(node)
		}
		return false
	}
	h.mu.Unlock()
	record, exists, err := h.readJobRecord(ctx, assignment.Job)
	if err != nil || !exists {
		return false
	}
	state, _ := record["state"].(string)
	if hkTerminalState(state) {
		assignment.Ended = true
		_ = h.saveOwnerAssignment(assignment, false)
		return false
	}
	owner, supported, err := fleet.JobOwnerFromRecord(record)
	if err != nil || (supported && (owner.Node != assignment.Node || owner.Epoch != assignment.Epoch)) {
		return false
	}
	h.mu.Lock()
	if h.jobs[assignment.Job] != nil {
		h.mu.Unlock()
		return false
	}
	job := &hubJobRecord{HubActiveJob: HubActiveJob{JobID: assignment.Job, Epoch: assignment.Epoch}, Node: assignment.Node, LastSeen: h.now()}
	h.restoreAssignmentFencesLocked(job, assignment)
	h.jobs[assignment.Job] = job
	predecessors := make([]string, 0, len(job.FencedNodes))
	for node := range job.FencedNodes {
		predecessors = append(predecessors, node)
	}
	h.mu.Unlock()
	for _, node := range predecessors {
		h.tryPendingRevocations(node)
	}
	return true
}

// restoreAssignmentFencesLocked reinstates every prior node at the new epoch.
// The caller holds h.mu, as it does for the job and pending-revocation maps.
func (h *HubServer) restoreAssignmentFencesLocked(job *hubJobRecord, assignment hubOwnerAssignment) {
	if job.FencedNodes == nil {
		job.FencedNodes = make(map[string]uint64)
	}
	delete(job.FencedNodes, assignment.Node)
	if pending := h.pendingRevocations[assignment.Node]; pending != nil {
		delete(pending, assignment.Job)
		if len(pending) == 0 {
			delete(h.pendingRevocations, assignment.Node)
		}
	}
	for _, node := range append(append([]string(nil), assignment.Fenced...), assignment.From) {
		if node == "" || node == assignment.Node {
			continue
		}
		if job.FencedNodes[node] >= assignment.Epoch {
			continue
		}
		job.FencedNodes[node] = assignment.Epoch
		h.enqueueRevocationLocked(node, hubJobRevokedEvent{Type: "job.revoked", JobID: assignment.Job, Epoch: assignment.Epoch})
	}
}

// The transfer journal is written before HK can advance, so an unresolved
// intent prevents an old durable assignment from authorizing an outage fallback.
// The caller holds the per-job action lock while checking and admitting it.
func (h *HubServer) hasPendingOwnerTransfer(job string) (bool, error) {
	found := false
	err := h.walkJobOwnerTransfers(job, func(hubOwnerTransfer, string) bool {
		found = true
		return false
	})
	return found, err
}

// walkJobOwnerTransfers visits this job's intents until visit returns false.
// The caller holds the job's pool-action lock.
func (h *HubServer) walkJobOwnerTransfers(job string, visit func(hubOwnerTransfer, string) bool) error {
	entries, err := os.ReadDir(h.ownerTransferDir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.IsDir() || entry.Name() == "_assignments" {
			continue
		}
		dir := filepath.Join(h.ownerTransferDir, entry.Name())
		files, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, file := range files {
			if file.IsDir() || !strings.HasPrefix(file.Name(), job+"--") || !strings.HasSuffix(file.Name(), ".json") {
				continue
			}
			path := filepath.Join(dir, file.Name())
			intent, err := readHubOwnerTransfer(path)
			if err != nil {
				return err
			}
			if intent.Job == job && !visit(intent, path) {
				return nil
			}
		}
	}
	return nil
}
