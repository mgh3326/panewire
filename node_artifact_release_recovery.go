package panewire

import "time"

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

type releaseSelectorState uint8

const (
	releaseSelectorUnknown releaseSelectorState = iota
	releaseSelectorPrevious
	releaseSelectorTarget
)

type releaseHealth uint8

const (
	releaseHealthPending releaseHealth = iota
	releaseHealthFailed
	releaseHealthLocal
	releaseHealthConfirmed
)

type releaseRecoveryAction uint8

const (
	releaseWait releaseRecoveryAction = iota
	releaseCancel
	releaseProbeTrial
	releaseRestore
	releaseProbeRollback
	releaseFinalize
	releaseFence
)

type releaseRecoveryObservation struct {
	Selector            releaseSelectorState
	Trial               releaseHealth
	Rollback            releaseHealth
	PredecessorVerified bool
}

type releaseRecoveryStep struct {
	Phase  releaseActivationPhase
	Action releaseRecoveryAction
	Event  string
}

// releaseRecoveryDecision maps observations into the next transition. The
// supervisor must persist a transition before taking any selector or service
// action. In particular, armed is the last record before the forward rename.
func releaseRecoveryDecision(phase releaseActivationPhase, observed releaseRecoveryObservation, now, trialUntil, rollbackUntil time.Time) releaseRecoveryStep {
	if phase == releaseTerminal {
		return releaseRecoveryStep{Phase: phase, Action: releaseWait}
	}
	blocked := releaseRecoveryStep{Phase: releaseRecoveryBlocked, Action: releaseFence, Event: "node.release.recovery_blocked"}
	if phase == releaseRecoveryBlocked || observed.Selector == releaseSelectorUnknown {
		return blocked
	}
	cancel := releaseRecoveryStep{Phase: releaseTerminal, Action: releaseCancel, Event: "node.release.deferred"}
	if phase == releasePrepared {
		if observed.Selector == releaseSelectorPrevious {
			return cancel
		}
		return blocked
	}
	if phase == releaseArmed {
		if observed.Selector == releaseSelectorPrevious {
			return cancel
		}
		// The rename may have landed before the trial checkpoint. The
		// process evidence determines what needs to happen next.
		if !observed.PredecessorVerified {
			return blocked
		}
		return releaseRecoveryStep{Phase: releaseTrial, Action: releaseProbeTrial, Event: "node.release.trial_started"}
	}
	if phase == releaseTrial {
		if observed.Selector != releaseSelectorTarget || !observed.PredecessorVerified || trialUntil.IsZero() {
			return blocked
		}
		if observed.Trial == releaseHealthFailed || !now.Before(trialUntil) {
			return releaseRecoveryStep{Phase: releaseRollback, Action: releaseRestore, Event: "node.release.rollback_started"}
		}
		if observed.Trial == releaseHealthConfirmed {
			return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.installed"}
		}
		return releaseRecoveryStep{Phase: phase, Action: releaseProbeTrial}
	}
	if phase != releaseRollback && phase != releaseRollbackLocal || !observed.PredecessorVerified || rollbackUntil.IsZero() {
		return blocked
	}
	if observed.Selector == releaseSelectorTarget {
		if phase == releaseRollbackLocal || !now.Before(rollbackUntil) {
			return blocked
		}
		return releaseRecoveryStep{Phase: releaseRollback, Action: releaseRestore}
	}
	switch observed.Rollback {
	case releaseHealthConfirmed:
		return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.rolled_back"}
	case releaseHealthLocal:
		if phase == releaseRollbackLocal {
			return releaseRecoveryStep{Phase: phase, Action: releaseWait}
		}
		return releaseRecoveryStep{Phase: releaseRollbackLocal, Action: releaseWait, Event: "node.release.deferred"}
	case releaseHealthFailed:
		return blocked
	default:
		if phase == releaseRollbackLocal {
			return releaseRecoveryStep{Phase: phase, Action: releaseWait}
		}
		if !now.Before(rollbackUntil) {
			return blocked
		}
		return releaseRecoveryStep{Phase: phase, Action: releaseProbeRollback}
	}
}
