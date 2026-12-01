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
	// Unknown means a readable selector is missing, malformed or unexpected.
	releaseSelectorUnknown releaseSelectorState = iota
	releaseSelectorPrevious
	releaseSelectorTarget
	releaseSelectorUnreadable
)

type releaseExecutableProof uint8

const (
	releaseExecutableUnreadable releaseExecutableProof = iota
	releaseExecutableInvalid
	releaseExecutableVerified
)

type releaseHealth uint8

const (
	releaseHealthUnknown releaseHealth = iota
	releaseHealthPending
	releaseHealthInactive
	releaseHealthWrongExecutable
	releaseHealthFailed
	releaseHealthLocal
	releaseHealthConfirmed
)

type releaseArmGate uint8

const (
	releaseArmUnavailable releaseArmGate = iota
	releaseArmEligible
	releaseArmRosterChanged
	releaseArmDisabled
)

type releaseRecoveryAction uint8

const (
	releaseWait releaseRecoveryAction = iota
	releaseCancel
	releaseSwitch
	releaseAdvance
	releaseRestartTrial
	releaseRestore
	releaseRestartRollback
	releaseFinalize
	releaseFence
)

type releaseRecoveryObservation struct {
	Selector         releaseSelectorState
	Trial            releaseHealth
	Rollback         releaseHealth
	Predecessor      releaseExecutableProof
	Handoff          bool
	ArmGate          releaseArmGate
	RestartJournaled bool
	RestartFailed    bool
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
	wait := releaseRecoveryStep{Phase: phase, Action: releaseWait}
	if phase == releaseTerminal {
		return wait
	}
	blocked := releaseRecoveryStep{Phase: releaseRecoveryBlocked, Action: releaseFence, Event: "node.release.recovery_blocked"}
	if phase == releaseRecoveryBlocked || observed.Selector == releaseSelectorUnknown {
		return blocked
	}
	if observed.Selector == releaseSelectorUnreadable {
		return wait
	}
	cancel := releaseRecoveryStep{Phase: releaseTerminal, Action: releaseCancel, Event: "node.release.deferred"}
	if phase == releasePrepared {
		if observed.Selector != releaseSelectorPrevious {
			return blocked
		}
		if observed.Handoff {
			switch observed.Predecessor {
			case releaseExecutableInvalid:
				return blocked
			case releaseExecutableVerified:
				if observed.ArmGate == releaseArmEligible {
					return releaseRecoveryStep{Phase: releaseArmed, Action: releaseSwitch}
				}
			}
		}
		return cancel
	}
	if phase == releaseArmed && observed.Selector == releaseSelectorPrevious {
		return cancel
	}
	if observed.Predecessor == releaseExecutableInvalid {
		return blocked
	}
	if observed.Predecessor == releaseExecutableUnreadable {
		return wait
	}
	if phase == releaseArmed {
		// The rename may have landed before the trial checkpoint. The
		// process evidence determines what needs to happen next.
		return releaseRecoveryStep{Phase: releaseTrial, Action: releaseAdvance, Event: "node.release.trial_started"}
	}
	if phase == releaseTrial {
		if observed.Selector != releaseSelectorTarget || trialUntil.IsZero() {
			return blocked
		}
		restore := releaseRecoveryStep{Phase: releaseRollback, Action: releaseRestore, Event: "node.release.rollback_started"}
		if !now.Before(trialUntil) {
			return restore
		}
		switch observed.Trial {
		case releaseHealthFailed, releaseHealthWrongExecutable:
			return restore
		case releaseHealthConfirmed:
			return releaseRecoveryStep{Phase: releaseTerminal, Action: releaseFinalize, Event: "node.release.installed"}
		case releaseHealthPending, releaseHealthInactive:
			if observed.RestartFailed {
				return restore
			}
			if !observed.RestartJournaled {
				return releaseRecoveryStep{Phase: phase, Action: releaseRestartTrial}
			}
		}
		return wait
	}
	if phase != releaseRollback && phase != releaseRollbackLocal || rollbackUntil.IsZero() {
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
			return wait
		}
		return releaseRecoveryStep{Phase: releaseRollbackLocal, Action: releaseWait, Event: "node.release.deferred"}
	case releaseHealthFailed:
		return blocked
	case releaseHealthWrongExecutable:
		if observed.RestartJournaled || phase == releaseRollbackLocal {
			return blocked
		}
		fallthrough
	case releaseHealthInactive, releaseHealthPending:
		if phase == releaseRollbackLocal {
			if observed.Rollback == releaseHealthInactive && !now.Before(rollbackUntil) {
				return blocked
			}
			return wait
		}
		if observed.RestartFailed || !now.Before(rollbackUntil) {
			return blocked
		}
		if !observed.RestartJournaled {
			return releaseRecoveryStep{Phase: phase, Action: releaseRestartRollback}
		}
	}
	return wait
}
