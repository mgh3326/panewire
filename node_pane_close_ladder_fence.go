package panewire

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/jobowner"
)

// The ladder close's ownership fence and the fence op (hk 5864;
// docs/escalate-author.md).
const (
	nodeCommandLadderFence = "pane.ladder_close_fence"

	// Refusals of the composite check: known facts, nothing was closed.
	ladderGrantChanged = "grant_changed"
	ladderRevoked      = "revoked"
	ladderUnbound      = "receipt_unbound"
	// Failures of the check: it could not say, so the result is unknown.
	ladderOwnerBusy   = "owner_busy"
	ladderFenceUnread = "fence_unreadable"
)

// ladderFenceCheck is the close's last check, run after the pane guards and
// right before `herdr pane close`. It tries the job's ownership lock once (no
// retry: contention is unknown), stores the release in held so the caller keeps
// the lock through the close, and makes ONE composite check under it:
//
//   - the job's grant equals the request's epoch exactly;
//   - the hub has not revoked that grant (a revocation leaves the grant file
//     as it was, so the grant alone cannot say);
//   - the spawn receipt of the attempt binds this pane and herdr session, and
//     was written at this epoch (a receipt with no epoch predates epochs and
//     is epoch 1), so a reassignment that returns the job at a later epoch
//     does not make an earlier attempt's receipt pass.
//
// Anything that cannot be read is unknown; missing provenance is refused.
func (client *HubClient) ladderFenceCheck(args nodeLadderCloseArgs, held *func()) func() error {
	return func() error {
		jobs := filepath.Join(client.jobsInboxRoot, "jobs")
		job, _, found, code := client.openCloseOpJobDir(args.Job)
		if code != "" {
			return nodeCloseHookStop{code: code}
		}
		if !found {
			return nodeCloseHookStop{outcome: ladderUnbound}
		}
		defer job.Close()
		release, ok, err := jobowner.TryLock(jobs, args.Job)
		switch {
		case err != nil:
			return nodeCloseHookStop{code: ladderFenceUnread}
		case !ok:
			return nodeCloseHookStop{code: ladderOwnerBusy}
		}
		*held = release
		grant, grantErr := jobowner.Epoch(jobs, args.Job)
		revoked, revokedErr := jobowner.Revoked(jobs, args.Job)
		target, targetErr := readNodeCloseTarget(job)
		if grantErr != nil || revokedErr != nil || targetErr != nil {
			return nodeCloseHookStop{code: ladderFenceUnread}
		}
		receiptEpoch := target.receiptEpoch
		if receiptEpoch == 0 {
			receiptEpoch = 1
		}
		switch {
		case grant != args.Epoch:
			return nodeCloseHookStop{outcome: ladderGrantChanged}
		case revoked > grant:
			return nodeCloseHookStop{outcome: ladderRevoked}
		case !target.receipt || target.attempt != args.Attempt || target.pane != args.PaneID || target.session == "" ||
			target.session != client.herdrSessionFor(args.Name, args.PaneID) || receiptEpoch != args.Epoch:
			return nodeCloseHookStop{outcome: ladderUnbound}
		}
		// The final first-close admission gate (hk 7874): after every blocking
		// guard, with the ownership lock held, and immediately before the
		// pane-close runner. A settled K was answered before this point, so a
		// replay of closed or unknown is unaffected by the cutoff.
		if client.ladderActBeforeExpired(args) {
			return nodeCloseHookStop{outcome: ladderDeadlinePassed}
		}
		return nil
	}
}

// nodeLadderFenceArgs names the close to fence by request id alone (the
// request id's K is read from the index) or with its K, for a close the node
// never received; the K fields travel together. RequestOnly asks for the
// request-scoped fence (hk 7875): it requires the complete K and writes no
// K-wide tombstone.
type nodeLadderFenceArgs struct {
	RequestID   string `json:"request_id"`
	Job         string `json:"job,omitempty"`
	Node        string `json:"node,omitempty"`
	Epoch       uint64 `json:"epoch,omitempty"`
	Attempt     string `json:"attempt,omitempty"`
	PaneID      string `json:"pane_id,omitempty"`
	RequestOnly *bool  `json:"request_only,omitempty"`
}

func validNodeLadderFenceArgs(args nodeLadderFenceArgs) bool {
	if !fleet.ValidCloseOpID(args.RequestID) {
		return false
	}
	if args.RequestOnly != nil {
		// The extended shape is exactly request_only:true with the full K; a
		// bare request id cannot select it.
		return *args.RequestOnly && validLadderKey(args.Job, args.Node, args.Epoch, args.Attempt, args.PaneID)
	}
	if args.Job == "" && args.Node == "" && args.Epoch == 0 && args.Attempt == "" && args.PaneID == "" {
		return true
	}
	return validLadderKey(args.Job, args.Node, args.Epoch, args.Attempt, args.PaneID)
}

// nodeLadderFence settles a K: it answers the record that exists (a stored
// result, or unknown for one left closing), and otherwise writes a fenced
// tombstone, so a close delayed past this call finds it and never runs. The
// caller holds nodeCommandMu, as the close does.
//
// With request_only (hk 7875) it answers an existing K record first, a legacy
// K-wide fence included, and otherwise writes a durable tombstone for that
// request only: another request id for the same K still acts. It binds the
// request index before looking, so a request id can never name two Ks. An
// unreadable or failed journal is an error, never a conclusive fence.
func (client *HubClient) nodeLadderFence(_ context.Context, args nodeLadderFenceArgs) (any, string) {
	if client.ladderFenceEnter != nil {
		client.ladderFenceEnter()
	}
	if client.machineID != "" && args.Node != "" && args.Node != client.machineID {
		return nil, "invalid_args"
	}
	store, err := client.openLadderStore()
	switch {
	case errors.Is(err, errNodeJobsRootUnset):
		return nil, "jobs_root_unset"
	case err != nil:
		return nil, "journal_failed"
	}
	defer store.close()
	var binding, request nodeLadderRecord
	if args.Job == "" {
		found, err := store.read(ladderRequestName(args.RequestID), &request)
		switch {
		case err != nil:
			return nil, "journal_failed"
		case !found:
			// No K to fence: the request id was never seen and names none.
			return nil, "invalid_args"
		case !request.validRequestIndex():
			return nil, "journal_failed"
		}
		binding = request
	} else {
		binding = nodeLadderRecord{Job: args.Job, Node: args.Node, Epoch: args.Epoch, Attempt: args.Attempt, PaneID: args.PaneID}
		var same bool
		request, same, err = store.bindRequest(args.RequestID, binding)
		switch {
		case err != nil:
			return nil, "journal_failed"
		case !same:
			return nil, "invalid_args"
		}
	}
	name := ladderKName(ladderKey(nodeLadderCloseArgs{Job: binding.Job, Node: binding.Node, Epoch: binding.Epoch, Attempt: binding.Attempt, PaneID: binding.PaneID}))
	var record nodeLadderRecord
	found, err := store.read(name, &record)
	if err != nil {
		return nil, "journal_failed"
	}
	if found {
		// The filename is not proof of identity: the record must name this K
		// and hold a state the journal keeps, or the answer is unreadable.
		if !record.validLadderVerdict(binding) {
			return nil, "journal_failed"
		}
		if record, err = store.settle(name, record); err != nil {
			return nil, "journal_failed"
		}
		scope := ""
		if record.State == nodeLadderFenced {
			scope = nodeLadderFenceScopeKey
		}
		return answerLadderFence(record.State, scope, true), ""
	}
	if args.RequestOnly != nil {
		// The request tombstone bars this request id alone; the K stays without
		// a verdict for every other request that names it.
		fenced := request
		replayed := fenced.State == nodeLadderFenced
		fenced.State = nodeLadderFenced
		if !replayed && store.write(ladderRequestName(args.RequestID), fenced) != nil {
			return nil, "journal_failed"
		}
		return answerLadderFence(nodeLadderFenced, nodeLadderFenceScopeRequest, replayed), ""
	}
	binding.State = nodeLadderFenced
	if store.write(name, binding) != nil {
		return nil, "journal_failed"
	}
	return answerLadderFence(nodeLadderFenced, nodeLadderFenceScopeKey, false), ""
}
