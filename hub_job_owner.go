package panewire

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/mgh3326/panewire/internal/fleet"
)

// transferJobOwner fences the predecessor in hk before the hub exposes the
// successor. An unreadable job record fails closed; only a server that
// explicitly omits the owner fields gets the legacy behavior.
func (h *HubServer) transferJobOwner(ctx context.Context, id, from, to string, epoch uint64) error {
	old := fleet.JobOwner{Node: from, Epoch: epoch}
	next := fleet.JobOwner{Node: to, Epoch: epoch + 1}
	current, supported, exists, err := h.readJobOwner(ctx, id)
	if err != nil {
		return fmt.Errorf("job %s cannot be reassigned: %w", id, err)
	}
	if !exists {
		return fmt.Errorf("job %s cannot be reassigned: job not_found", id)
	}
	assignment, held, err := h.ownerAssignment(id)
	if err != nil {
		return fmt.Errorf("job %s cannot be reassigned: assignment unavailable", id)
	}
	if held && (assignment.Node != from || assignment.Epoch != epoch) && (!supported || current == (fleet.JobOwner{})) {
		return fmt.Errorf("job %s cannot be reassigned: assignment changed", id)
	}
	if held && assignment.Ended && (!supported || current == (fleet.JobOwner{}) || current == old) {
		return fmt.Errorf("job %s cannot be reassigned: assignment ended", id)
	}
	saveSuccessor := func() error {
		if !held && (!supported || current == (fleet.JobOwner{})) {
			return nil
		}
		assignment, err := h.successorOwnerAssignment(id, from, to, epoch)
		if err != nil {
			return err
		}
		return h.saveOwnerAssignment(assignment, false)
	}
	if !supported {
		h.noteJobFenceSupport(false)
		return saveSuccessor()
	}
	if current == (fleet.JobOwner{}) && !held {
		return fmt.Errorf("job %s cannot be reassigned: durable assignment unavailable", id)
	}
	if current == (fleet.JobOwner{}) {
		// Fence the current assignment before transferring it. If the hub
		// stops after this seed, a retry sees old and repeats the transfer.
		supported, err = h.writeJobOwner(ctx, id, fleet.JobOwner{}, old)
		if err != nil {
			return fmt.Errorf("job %s cannot be reassigned: %w", id, err)
		}
		if !supported {
			h.noteJobFenceSupport(false)
			return saveSuccessor()
		}
		current = old
	}
	intent := hubOwnerTransfer{Job: id, From: from, To: to, Epoch: epoch}
	known, err := h.hasOwnerTransfer(intent)
	if err != nil {
		return fmt.Errorf("job %s cannot be reassigned: %w", id, err)
	}
	if known && current == next {
		h.noteJobFenceSupport(true)
		return saveSuccessor()
	}
	if current == old || current == (fleet.JobOwner{}) {
		if !known {
			if err := h.saveOwnerTransfer(intent); err != nil {
				return fmt.Errorf("job %s cannot be reassigned: transfer journal unavailable", id)
			}
		}
	}
	supported, err = h.writeJobOwner(ctx, id, old, next)
	if err != nil {
		var backend *fleet.BackendError
		if known && fleet.IsJobOwnerMismatch(err) && errors.As(err, &backend) && backend.OwnerNode == next.Node && backend.OwnerEpoch == next.Epoch {
			h.noteJobFenceSupport(true)
			return saveSuccessor()
		}
		if fleet.IsJobOwnerMismatch(err) || (errors.As(err, &backend) && backend.Code == "job_state_conflict") {
			_ = h.removeOwnerTransfer(intent)
		}
		return fmt.Errorf("job %s cannot be reassigned: %w", id, err)
	}
	h.noteJobFenceSupport(supported)
	return saveSuccessor()
}

func (h *HubServer) writeJobOwner(ctx context.Context, id string, from, to fleet.JobOwner) (bool, error) {
	var supported bool
	var err error
	switch {
	case h.spawnNewApp != nil || h.handoffkeep == nil:
		var app *fleet.App
		app, err = h.newSpawnApp(io.Discard, io.Discard)
		if err == nil {
			supported, err = app.TransferJobOwner(ctx, id, from, to)
		}
	case h.handoffkeep != nil:
		var store fleet.JobStore
		hk := h.handoffkeep.env
		store, err = fleet.NewJobStore(hk.URL, hk.Token, hk.CFID, hk.CFSecret)
		if err == nil {
			supported, err = fleet.TransferJobOwner(ctx, store, id, from, to)
		}
	}
	return supported, err
}

func (h *HubServer) noteJobFenceSupport(supported bool) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if supported {
		h.jobFenceLegacy = false
	} else if !h.jobFenceLegacy {
		h.jobFenceLegacy = true
		h.logger.Warn("handoffkeep job owner fencing unavailable; using legacy reassignment")
	}
}

// poolActionOwnerMoved uses hk's durable owner even when a restarted hub has
// no in-memory job or has heard only the predecessor's stale heartbeat.
func poolActionOwnerMoved(action poolAction, record map[string]any) (bool, error) {
	owner, supported, err := fleet.JobOwnerFromRecord(record)
	if err != nil {
		return false, err
	}
	return supported && owner.Node != "" && (owner.Node != action.Node || owner.Epoch != action.Epoch), nil
}

// readJobRecord uses the same configured hk client for fencing and recovery.
func (h *HubServer) readJobRecord(ctx context.Context, id string) (map[string]any, bool, error) {
	var record map[string]any
	var exists bool
	var err error
	switch {
	case h.spawnNewApp != nil || h.handoffkeep == nil:
		var app *fleet.App
		app, err = h.newSpawnApp(io.Discard, io.Discard)
		if err == nil {
			record, exists, err = app.ExistingJob(ctx, id)
		}
	case h.handoffkeep != nil:
		var store fleet.JobStore
		hk := h.handoffkeep.env
		store, err = fleet.NewJobStore(hk.URL, hk.Token, hk.CFID, hk.CFSecret)
		if err == nil {
			record, err = store.Get(ctx, id)
			if errors.Is(err, fleet.ErrJobNotFound) {
				err = nil
			} else {
				exists = err == nil
			}
		}
	}
	if err != nil {
		return nil, false, err
	}
	return record, exists, nil
}

func (h *HubServer) readJobOwner(ctx context.Context, id string) (fleet.JobOwner, bool, bool, error) {
	record, exists, err := h.readJobRecord(ctx, id)
	if err != nil {
		return fleet.JobOwner{}, false, false, err
	}
	if !exists {
		return fleet.JobOwner{}, false, false, nil
	}
	owner, supported, err := fleet.JobOwnerFromRecord(record)
	return owner, supported, true, err
}

// errOwnerTransferPending is an ownership answer that waits for the transfer
// journal to be reconciled. errOwnerTransferVoid is that wait for a job hk has
// no record of: the transfer can no longer commit, so nothing reconciles it.
var (
	errOwnerTransferPending = errors.New("job owner transfer pending")
	errOwnerTransferVoid    = errors.New("job owner transfer pending for a job hk has no record of")
)

// firstSeenJobOwned uses hk's owner, or a persisted hub assignment for a
// legacy record. The caller holds the per-job lock through admission.
func (h *HubServer) firstSeenJobOwned(ctx context.Context, id, node string, epoch uint64, terminalAllowed bool) bool {
	owned, _ := h.firstSeenJobOwnership(ctx, id, node, epoch, terminalAllowed)
	return owned
}

// firstSeenJobOwnership is firstSeenJobOwned that says when it could not
// answer: an error means an hk or assignment store read failed, hk's owner
// could not be decoded, or a transfer is still open, so the false beside it is
// not a refusal (hk 9243).
func (h *HubServer) firstSeenJobOwnership(ctx context.Context, id, node string, epoch uint64, terminalAllowed bool) (bool, error) {
	record, exists, err := h.readJobRecord(ctx, id)
	var owner fleet.JobOwner
	var supported bool
	if err == nil && exists {
		state, _ := record["state"].(string)
		if !terminalAllowed && hkTerminalState(state) {
			return false, nil
		}
		owner, supported, err = fleet.JobOwnerFromRecord(record)
	}
	if err == nil && exists && supported && owner.Node != "" {
		return owner.Node == node && owner.Epoch == epoch, nil
	}
	assignment, held, assignmentErr := h.ownerAssignment(id)
	if assignmentErr != nil {
		if h.ownerTransferDir == "" {
			// A hub with no assignment store has hk's answer alone.
			return false, err
		}
		return false, assignmentErr
	}
	if held {
		if assignment.Ended || assignment.Node != node || assignment.Epoch != epoch {
			return false, nil
		}
		// The saved predecessor can lag an HK CAS until the journal is
		// reconciled. Never use it as an outage or empty-owner fallback.
		pending, pendingErr := h.hasPendingOwnerTransfer(id)
		if pendingErr != nil {
			return false, pendingErr
		}
		if pending {
			if err == nil && !exists {
				return false, errOwnerTransferVoid
			}
			return false, errOwnerTransferPending
		}
		if err == nil {
			h.scheduleOwnerSeed(assignment)
		}
		return true, nil
	}
	if err != nil {
		return false, err
	}
	return (!exists || !supported || owner.Node == "") && epoch == 1, nil
}
