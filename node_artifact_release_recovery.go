package panewire

import "time"

// The recovery table decides what the supervisor does next. It is a pure
// function of the phase and one observation, and it is built on two rules.
// docs/config.md ("Node release activation") and the consult
// reports/consult-7870-ss/sha256/af091436df893f9818e63f4066551c0bc50bab70c8d281ded1d2fdd98aa21d97.md
// describe them:
//
//  1. Every wait is bounded. Each deadline phase carries a saved deadline
//     (releaseHostIntent.Until). At or after it, anything short of proof takes
//     the phase's deadline action: prepared and armed defer, trial rolls back,
//     rollback fences. The only wait that outlives its deadline is
//     rollback_local with proven local health, which waits for hub
//     confirmation.
//  2. Health evidence never fences early. Before the deadline only structural
//     evidence fences: a selector that is not one the phase allows, an invalid
//     predecessor, or a corrupt intent.
//
// A fence is not terminal. In recovery_blocked the supervisor keeps observing
// without mutating anything, and finalizes only on proof of the selector,
// full-roster health and hub confirmation.

type releaseActivationPhase string

const (
	releaseStaged          releaseActivationPhase = "staged"
	releasePrepared        releaseActivationPhase = "prepared"
	releaseArmed           releaseActivationPhase = "armed"
	releaseTrial           releaseActivationPhase = "trial"
	releaseRollback        releaseActivationPhase = "rollback"
	releaseRollbackLocal   releaseActivationPhase = "rollback_local"
	releaseTerminal        releaseActivationPhase = "terminal"
	releaseRecoveryBlocked releaseActivationPhase = "recovery_blocked"
)

const (
	releaseSupervisorPrepareBudget  = 2 * time.Minute
	releaseSupervisorArmBudget      = 2 * time.Minute
	releaseSupervisorTrialBudget    = 3 * time.Minute
	releaseSupervisorRollbackBudget = 3 * time.Minute
)

func (p releaseActivationPhase) known() bool {
	switch p {
	case releaseStaged, releasePrepared, releaseArmed, releaseTrial, releaseRollback,
		releaseRollbackLocal, releaseTerminal, releaseRecoveryBlocked:
		return true
	}
	return false
}

// hasDeadline reports whether the phase's saved deadline bounds its waits.
func (p releaseActivationPhase) hasDeadline() bool {
	switch p {
	case releasePrepared, releaseArmed, releaseTrial, releaseRollback, releaseRollbackLocal:
		return true
	}
	return false
}

// budget is the deadline a phase receives when the supervisor enters it.
// rollback_local keeps the rollback deadline it inherited.
func (p releaseActivationPhase) budget() time.Duration {
	switch p {
	case releasePrepared:
		return releaseSupervisorPrepareBudget
	case releaseArmed:
		return releaseSupervisorArmBudget
	case releaseTrial:
		return releaseSupervisorTrialBudget
	case releaseRollback:
		return releaseSupervisorRollbackBudget
	}
	return 0
}

// releaseSelectorState is what the supervisor proved about the live selector.
// The zero value proves nothing.
type releaseSelectorState uint8

const (
	// Unreadable means the selector could not be read: transient evidence.
	releaseSelectorUnreadable releaseSelectorState = iota
	releaseSelectorPrevious
	releaseSelectorTarget
	// Unknown means a readable selector is missing, malformed or unexpected.
	releaseSelectorUnknown
)

// allowedIn reports whether a readable selector may legitimately be in this
// state during the phase. Any other readable selector is structural evidence.
func (s releaseSelectorState) allowedIn(phase releaseActivationPhase) bool {
	switch phase {
	case releasePrepared, releaseRollbackLocal:
		return s == releaseSelectorPrevious
	case releaseTrial:
		return s == releaseSelectorTarget
	case releaseArmed, releaseRollback, releaseRecoveryBlocked:
		return s == releaseSelectorPrevious || s == releaseSelectorTarget
	}
	return false
}

type releaseExecutableProof uint8

const (
	releaseExecutableUnreadable releaseExecutableProof = iota
	releaseExecutableInvalid
	releaseExecutableVerified
)

// releaseHealth is the classified observation of the enrolled roster. Every
// uncertain reading is Unproven: it authorizes no action other than waiting
// for the phase deadline.
type releaseHealth uint8

const (
	// Unproven: the manager is busy or unreachable, a probe is unavailable, a
	// unit is missing or changed, or a process is not ready yet.
	releaseHealthUnproven releaseHealth = iota
	// Stale: the manager is idle and at least one unit has no process, still
	// runs the pre-switch process, or runs a different executable. Only this
	// observation may authorize a restart.
	releaseHealthStale
	// Local: every unit runs the expected executable as a new, ready process,
	// and the local health record is written. The hub has not confirmed it.
	releaseHealthLocal
	// Confirmed: Local, and the hub confirmed the same health record.
	releaseHealthConfirmed
)

type releaseRecoveryAction uint8

const (
	// releaseWait polls again before the deadline.
	releaseWait releaseRecoveryAction = iota
	// releaseHold observes again while fenced. It mutates nothing.
	releaseHold
	// releaseStop ends the attempt: nothing is left to do.
	releaseStop
	// releaseCancel settles an attempt whose selector is proven old.
	releaseCancel
	// releaseSwitch writes the armed checkpoint, then selects the target.
	releaseSwitch
	// releaseAdvance only writes the transition's checkpoint.
	releaseAdvance
	releaseRestartTrial
	// releaseRestore selects the predecessor again.
	releaseRestore
	releaseRestartRollback
	releaseFinalize
	releaseFence
)

// releaseRecoveryInput is one observation. Every field is classified by the
// caller; the table never reads the filesystem or the clock.
type releaseRecoveryInput struct {
	Phase       releaseActivationPhase
	Now, Until  time.Time
	Selector    releaseSelectorState
	Predecessor releaseExecutableProof
	Health      releaseHealth
	// Armable is true only for the live handoff's first look at a prepared
	// attempt whose final admission recheck still passes.
	Armable bool
	// Restarted is true when the phase's restart is already journaled.
	Restarted bool
	// Untried is true when the attempt never recorded trial_started, so the
	// target was never selected for a trial.
	Untried bool
}

type releaseRecoveryStep struct {
	Phase  releaseActivationPhase
	Action releaseRecoveryAction
	Event  string
}

func releaseRecoveryDecision(in releaseRecoveryInput) releaseRecoveryStep {
	phase := in.Phase
	stay := func(action releaseRecoveryAction) releaseRecoveryStep {
		return releaseRecoveryStep{Phase: phase, Action: action}
	}
	switch phase {
	case releaseStaged, releaseTerminal:
		return stay(releaseStop)
	case releaseRecoveryBlocked:
		if in.Selector == releaseSelectorPrevious && in.Untried {
			// The fence came before any trial and the selector is proven old:
			// nothing changed, so the attempt settles as it would have at row 9.
			return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.deferred"}
		}
		if in.Health == releaseHealthConfirmed {
			switch in.Selector {
			case releaseSelectorPrevious:
				return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.rolled_back"}
			case releaseSelectorTarget:
				return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.installed"}
			}
		}
		return stay(releaseHold)
	}
	fence := releaseRecoveryStep{Phase: releaseRecoveryBlocked, Action: releaseFence, Event: "node.release.recovery_blocked"}
	if !phase.hasDeadline() || in.Until.IsZero() {
		// A phase the table does not know, or a deadline phase with no saved
		// deadline, is a corrupt intent.
		return fence
	}
	expired := !in.Now.Before(in.Until)
	// Rule 1: a wait lasts until the deadline, then the phase's deadline action.
	waitUntilDeadline := func(onDeadline releaseRecoveryStep) releaseRecoveryStep {
		if expired {
			return onDeadline
		}
		return stay(releaseWait)
	}
	cancel := releaseRecoveryStep{Phase: releaseTerminal, Action: releaseCancel, Event: "node.release.deferred"}
	restore := releaseRecoveryStep{Phase: releaseRollback, Action: releaseRestore, Event: "node.release.rollback_started"}

	// Rule 2: only structural evidence fences before the deadline.
	if in.Selector != releaseSelectorUnreadable && !in.Selector.allowedIn(phase) {
		return fence
	}
	switch phase {
	case releaseTrial, releaseRollback, releaseRollbackLocal:
		if in.Predecessor == releaseExecutableInvalid {
			return fence
		}
	}
	if in.Selector == releaseSelectorUnreadable {
		// Nothing about the selector is proven, so no phase may act on it.
		switch phase {
		case releaseTrial:
			return waitUntilDeadline(restore)
		default:
			return waitUntilDeadline(fence)
		}
	}

	switch phase {
	case releasePrepared:
		if in.Armable && !expired && in.Predecessor == releaseExecutableVerified {
			return releaseRecoveryStep{Phase: releaseArmed, Action: releaseSwitch}
		}
		return cancel
	case releaseArmed:
		if in.Selector == releaseSelectorPrevious {
			return cancel
		}
		// The rename landed before the trial checkpoint.
		return releaseRecoveryStep{Phase: releaseTrial, Action: releaseAdvance, Event: "node.release.trial_started"}
	case releaseTrial:
		switch {
		case in.Health == releaseHealthConfirmed:
			return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.installed"}
		case expired:
			return restore
		case in.Health == releaseHealthStale && !in.Restarted:
			return stay(releaseRestartTrial)
		}
		return stay(releaseWait)
	}

	// rollback and rollback_local share their cells, with two exceptions:
	// rollback may still restore a target selector, and only rollback_local
	// waits past its deadline.
	if phase == releaseRollback && in.Selector == releaseSelectorTarget {
		if in.Predecessor == releaseExecutableVerified {
			return stay(releaseRestore)
		}
		return waitUntilDeadline(fence)
	}
	switch {
	case in.Health == releaseHealthConfirmed:
		return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.rolled_back"}
	case in.Health == releaseHealthLocal && phase == releaseRollback:
		return releaseRecoveryStep{Phase: releaseRollbackLocal, Action: releaseAdvance, Event: "node.release.deferred"}
	case in.Health == releaseHealthLocal:
		return stay(releaseWait)
	case expired:
		return fence
	case in.Health == releaseHealthStale && !in.Restarted:
		return stay(releaseRestartRollback)
	}
	return stay(releaseWait)
}
