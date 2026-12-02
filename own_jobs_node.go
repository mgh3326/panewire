package panewire

import (
	"context"
	"errors"
	"time"

	"github.com/mgh3326/panewire/internal/herdrpanes"
)

// job.reap is the node half of `panewire jobs close`: the hub has already
// checked that the caller's lane owns the job, and the node re-proves the same
// facts from the job's own ledger and herdr before it closes anything, because
// the ledger and herdr are the only truths about a pane this process did not
// spawn. The safety rules are reap's (docs/jobs-own.md): never a pane that is
// not the job's, never a job spawned with --keep, and a pane that is still
// working or waiting at a prompt only with force.
const nodeCommandJobReap = "job.reap"

const (
	nodeJobReapClosed        = "closed"
	nodeJobReapPaneGone      = "pane-gone"
	nodeJobReapPaneChanged   = "pane-changed"
	nodeJobReapJobWorking    = "job-working"
	nodeJobReapPaneBlocked   = "pane-blocked"
	nodeJobReapProtected     = "protected"
	nodeJobReapOwnerMismatch = "owner-mismatch"
	nodeJobReapNotAJob       = "not-a-job"
	// nodeJobReapIdentityUnconfirmed: the pane is listed, but nothing the
	// ledger proves ties it to the job (a failed launch recorded no receipt),
	// so it is neither closed nor reported gone.
	nodeJobReapIdentityUnconfirmed = "identity_unconfirmed"
)

type nodeJobReapArgs struct {
	Job   string `json:"job"`
	Lane  string `json:"lane"`
	Force bool   `json:"force"`
	// Expect is the agent status a forced close must still see on the
	// verified pane, or "" for no recheck. A forced close that finds the
	// pane working, gone, relabeled or otherwise not as proven refuses
	// instead of closing a resumed session. Human `jobs close --force`
	// sends none and keeps its old meaning.
	Expect string `json:"expect,omitempty"`
}

// nodeJobReapResult names the pane the node acted on, so the hub retires the
// lane rows that pointed at the pane it actually closed.
type nodeJobReapResult struct {
	Outcome string `json:"outcome"`
	Pane    string `json:"pane,omitempty"`
}

func validNodeJobReapArgs(args nodeJobReapArgs) bool {
	if !validNodeJobName(args.Job) || !validLaneReference(args.Lane) {
		return false
	}
	return args.Expect == "" || nodePaneClosableStatus[args.Expect]
}

func validNodeJobReapResult(result nodeJobReapResult) bool {
	switch result.Outcome {
	case nodeJobReapClosed:
		return nodeCommandPaneIDPattern.MatchString(result.Pane)
	case nodeJobReapPaneGone, nodeJobReapPaneChanged, nodeJobReapIdentityUnconfirmed, nodeJobReapJobWorking, nodeJobReapPaneBlocked, nodeJobReapProtected, nodeJobReapOwnerMismatch, nodeJobReapNotAJob:
		return result.Pane == "" || nodeCommandPaneIDPattern.MatchString(result.Pane)
	}
	return false
}

// nodeJobReapTarget is what the job's ledger says about the attempt to close:
// the newest claim's owner lane, the pane and label the job's identity names,
// and the receipt's keep flag. A claim after a reclaim wins the owner.
//
// The pane comes from the spawn receipt (job.spawned) when there is one. A
// launch that failed before its receipt was written leaves no receipt: it
// keeps its pane under job.cleanup_pending or job.cleanup_refused, and its
// label comes from the cleanup record or else the claim. Those records are
// evidence, not the spawn's receipt, so receipted tells the two apart.
type nodeJobReapTarget struct {
	owner, pane, label string
	keep               bool
	receipted          bool
}

// nodeJobFailedLaunchKind is a cleanup record a failed launch wrote for the
// pane it kept open (spawn_cleanup.go, spawn.go markSpawnUncertain).
func nodeJobFailedLaunchKind(kind string) bool {
	return kind == "job.cleanup_pending" || kind == "job.cleanup_refused"
}

func nodeJobReapTargetFrom(events []nodeJobLedgerEvent) nodeJobReapTarget {
	var target nodeJobReapTarget
	claimLabel := ""
	for _, event := range events {
		switch {
		case nodeJobClaimKind(event.kind):
			target.owner, claimLabel = event.owner, event.label
		case event.kind == "job.spawned":
			target.pane, target.label = event.pane, event.label
			target.receipted = true
			if target.owner == "" {
				target.owner = event.owner
			}
		case nodeJobFailedLaunchKind(event.kind) && event.pane != "" && !target.receipted:
			// The newest failed launch names the pane until a receipt does.
			target.pane, target.label = event.pane, event.label
		}
		target.keep = target.keep || event.keep
	}
	if !target.receipted && target.label == "" {
		target.label = claimLabel
	}
	return target
}

// mismatchOutcome is the refusal for a pane whose label is not the job's. A
// receipt names its pane authoritatively, so another label means another pane:
// pane-changed. A failed launch wrote no receipt, so its record only names a
// pane that could not be verified; a different label leaves the identity
// unconfirmed, and the pane is neither closed nor reported gone.
func (target nodeJobReapTarget) mismatchOutcome() string {
	if target.receipted {
		return nodeJobReapPaneChanged
	}
	return nodeJobReapIdentityUnconfirmed
}

// nodeJobReap closes the pane of a job this node ran, or names why it did not.
func (client *HubClient) nodeJobReap(ctx context.Context, args nodeJobReapArgs) (any, string) {
	job, _, found, err := client.openNodeJobDir(args.Job)
	switch {
	case errors.Is(err, errNodeJobsRootUnset):
		return nil, "jobs_root_unset"
	case err != nil:
		return nil, "reap_failed"
	case !found:
		return nodeJobReapResult{Outcome: nodeJobReapNotAJob}, ""
	}
	defer job.Close()
	events, err := readNodeJobLedgerEvents(job)
	if err != nil {
		return nil, "reap_failed"
	}
	target := nodeJobReapTargetFrom(events)
	if target.owner != args.Lane {
		return nodeJobReapResult{Outcome: nodeJobReapOwnerMismatch, Pane: target.pane}, ""
	}
	if target.pane == "" {
		return nodeJobReapResult{Outcome: nodeJobReapPaneGone}, ""
	}
	row, found, err := client.nodeJobReapRow(ctx, args.Job, target.pane, !target.receipted)
	if err != nil {
		return nil, "herdr_failed"
	}
	if !found {
		// A kept job whose pane is gone has nothing left to protect, so its
		// record settles like any other job's (hk 5295).
		return nodeJobReapResult{Outcome: nodeJobReapPaneGone, Pane: target.pane}, ""
	}
	// A pane id is host-local and reused, so the label the job names is what
	// proves the pane still runs this job.
	if target.label == "" || row.Name != target.label {
		return nodeJobReapResult{Outcome: target.mismatchOutcome(), Pane: target.pane}, ""
	}
	// A kept job's pane that is still the job's is protected, with or without force.
	if target.keep {
		return nodeJobReapResult{Outcome: nodeJobReapProtected, Pane: target.pane}, ""
	}
	if args.Force && args.Expect != "" {
		// A forced close that carries what an earlier proof saw re-reads
		// the pane just before closing and refuses a pane that resumed
		// working or otherwise left the proven state. A pane that finished
		// meanwhile (idle or done) is still safe to close. The recheck
		// narrows the race to the close call itself: herdr's pane close
		// takes only the pane id, so a pane answered between this read and
		// the close is still closed.
		fresh, found, err := client.nodeJobReapRow(ctx, args.Job, target.pane, !target.receipted)
		if err != nil {
			return nil, "herdr_failed"
		}
		if !found {
			return nodeJobReapResult{Outcome: nodeJobReapPaneGone, Pane: target.pane}, ""
		}
		if target.label == "" || fresh.Name != target.label {
			return nodeJobReapResult{Outcome: target.mismatchOutcome(), Pane: target.pane}, ""
		}
		switch {
		case fresh.AgentStatus == "working":
			return nodeJobReapResult{Outcome: nodeJobReapJobWorking, Pane: target.pane}, ""
		case fresh.AgentStatus != args.Expect && !nodePaneIdleStatus[fresh.AgentStatus]:
			return nodeJobReapResult{Outcome: nodeJobReapPaneChanged, Pane: target.pane}, ""
		}
	}
	if !args.Force {
		switch {
		case row.AgentStatus == "working":
			return nodeJobReapResult{Outcome: nodeJobReapJobWorking, Pane: target.pane}, ""
		case row.AgentStatus == "blocked":
			return nodeJobReapResult{Outcome: nodeJobReapPaneBlocked, Pane: target.pane}, ""
		case !nodePaneIdleStatus[row.AgentStatus]:
			return nodeJobReapResult{Outcome: nodeJobReapPaneChanged, Pane: target.pane}, ""
		}
		settled, err := client.nodeJobReapSettled(ctx, args.Job, row)
		if err != nil {
			return nil, "herdr_failed"
		}
		if !settled {
			return nodeJobReapResult{Outcome: nodeJobReapPaneChanged, Pane: target.pane}, ""
		}
	}
	if _, err := client.nodeHerdrRunnerFor(args.Job, target.pane)(ctx, "pane", "close", target.pane); err != nil {
		return nil, "close_failed"
	}
	return nodeJobReapResult{Outcome: nodeJobReapClosed, Pane: target.pane}, ""
}

// nodeJobReapRow finds the pane's row. An agent row is the pane's live harness.
// When shellPanes is set (a failed launch's target, which has no receipt), a
// pane the agent list does not name is read from the pane list: a pane whose
// harness never started has a label and no agent. A receipted job keeps its
// agent-only reading, so an exited agent's pane still reads as gone. A pane
// is reported gone only when every list it was asked of was read and names
// neither; an unreadable pane list is an error, never an absence.
func (client *HubClient) nodeJobReapRow(ctx context.Context, job, pane string, shellPanes bool) (nodeHerdrRow, bool, error) {
	session := client.herdrSessionFor(job, pane)
	agents, err := client.readNodeAgentsInSession(ctx, session)
	if err != nil {
		return nodeHerdrRow{}, false, err
	}
	for _, agent := range agents {
		if agent.PaneID == pane {
			return agent, true, nil
		}
	}
	if !shellPanes {
		return nodeHerdrRow{}, false, nil
	}
	panes, err := client.readNodePaneRowsInSession(ctx, session)
	if err != nil {
		return nodeHerdrRow{}, false, err
	}
	for _, row := range panes {
		if row.PaneID == pane {
			// The pane list names a label, not an agent name, and a pane with
			// no agent has no status that a close may rely on: it is never idle,
			// so only a forced close takes it.
			row.Name, row.AgentStatus, row.Agent = firstNonempty(row.Label, row.Name), "", ""
			return row, true, nil
		}
	}
	return nodeHerdrRow{}, false, nil
}

// readNodePaneRowsInSession reads `herdr pane list`, which names every pane,
// agent or plain shell. A reply that cannot be read is an error, not an empty
// list.
func (client *HubClient) readNodePaneRowsInSession(ctx context.Context, session string) ([]nodeHerdrRow, error) {
	var rows []nodeHerdrRow
	_, err := herdrpanes.List(ctx, client.nodeHerdrRunnerForSession(session), func(output []byte) (err error) {
		rows, err = nodeHerdrRows(output, "panes")
		return err
	})
	return rows, err
}

// nodeJobReapSettled is pane.close's two-read settle for a job close: the
// finished status and an empty composer must still hold one settle interval
// later, with an unchanged state_change_seq where herdr reports one. A failed
// screen read refuses the close, because an unknown composer is never empty.
func (client *HubClient) nodeJobReapSettled(ctx context.Context, job string, first nodeHerdrRow) (bool, error) {
	composerEmpty := func() bool {
		screen, err := client.nodeReadScreen(ctx, job, first.PaneID)
		return err == nil && nodeComposerState(first.Agent, screen) == nodeComposerEmpty
	}
	if !composerEmpty() {
		return false, nil
	}
	settle := client.nodeCloseSettle
	if settle == 0 {
		settle = nodePaneCloseSettle
	}
	timer := time.NewTimer(settle)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		return false, nil
	}
	// The first read was an agent row, and only its agent status is compared here,
	// so the second read stays agent-only (a receipted job reads as it always has).
	second, found, err := client.nodeJobReapRow(ctx, job, first.PaneID, false)
	if err != nil {
		return false, err
	}
	if !found || second.Name != first.Name || second.AgentStatus != first.AgentStatus {
		return false, nil
	}
	if first.StateChangeSeq != nil && second.StateChangeSeq != nil && *first.StateChangeSeq != *second.StateChangeSeq {
		return false, nil
	}
	return composerEmpty(), nil
}
