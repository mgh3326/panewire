package panewire

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"time"
)

const (
	releaseSupervisorTrialBudget    = 3 * time.Minute
	releaseSupervisorRollbackBudget = 3 * time.Minute
	releaseSupervisorProbeInterval  = time.Second
)

// releaseServiceController owns the exact enrolled service set. When a
// restart may have escaped, Observe reports current process evidence before
// the supervisor decides whether it can take another action.
type releaseServiceController interface {
	Observe(context.Context, releaseHostIntent) (releaseRecoveryObservation, error)
	Restart(context.Context, releaseHostIntent, bool) error
}

type releaseSupervisor struct {
	store    *releaseArtifactStore
	services releaseServiceController
	boundary func(string) error
	arm      func(*releaseHostIntent) releaseArmGate
}

func (s releaseSupervisor) checkpoint(intent *releaseHostIntent, phase releaseActivationPhase, event string) error {
	if event == "node.release.rolled_back" {
		if err := s.store.rejectReleaseDigest(intent.Grant.Order); err != nil {
			return err
		}
	}
	intent.Phase = phase
	if event != "" {
		intent.Events = append(intent.Events, releaseActivationEvent{Kind: event, At: s.store.now().UTC()})
	}
	if err := s.store.writeHostIntent(*intent); err != nil {
		return err
	}
	if event != "" {
		slog.Info(event, "machine", intent.Grant.Order.Machine, "attempt", intent.Grant.Order.Attempt,
			"release", intent.Grant.Order.Release, "event_id", releaseEventID(intent.Grant.Order.Attempt, len(intent.Events)),
			"reason", releaseEventReason(event))
	}
	return s.afterBoundary(string(phase))
}

func (s releaseSupervisor) afterBoundary(name string) error {
	if s.boundary != nil {
		return s.boundary(name)
	}
	return nil
}

// run holds the host mutation lock through settlement. Resume passes no
// start callback. The only way to switch from a prepared, old selector is a
// live handoff that rechecks admission under all enrollment fences.
func (s releaseSupervisor) run(ctx context.Context, start func(*releaseHostIntent) releaseArmGate) error {
	_, unlock, err := tryArtifactStoreLock(filepath.Join(s.store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return err
	}
	defer unlock()
	return s.runLocked(ctx, start)
}

func (s releaseSupervisor) runLocked(ctx context.Context, start func(*releaseHostIntent) releaseArmGate) error {
	intent, err := s.store.hostIntent()
	if err != nil || intent == nil {
		return err
	}
	if intent.Phase == releaseStaged {
		return nil
	}
	s.arm = start
	for intent.Phase != releaseTerminal && intent.Phase != releaseRecoveryBlocked {
		wait, err := s.advance(ctx, intent)
		if err != nil {
			return err
		}
		if wait {
			interval := releaseSupervisorProbeInterval
			if intent.Phase == releaseRollbackLocal {
				interval *= 10
			}
			if err := sleepReleaseArtifact(ctx, interval); err != nil {
				return err
			}
		}
	}
	return nil
}

func (s *releaseSupervisor) advance(ctx context.Context, intent *releaseHostIntent) (wait bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	observed := releaseRecoveryObservation{
		Selector:    s.store.selectorState(*intent),
		Predecessor: releaseExecutableObservation(verifyReleaseArtifactFile(s.store.stagedPredecessorPath(*intent), intent.Predecessor)),
	}
	if intent.Phase == releasePrepared && s.arm != nil {
		observed.Handoff = true
		if observed.Selector == releaseSelectorPrevious && observed.Predecessor == releaseExecutableVerified {
			observed.ArmGate = s.arm(intent)
		}
		// A later pass recovers the saved attempt. It has no live handoff.
		s.arm = nil
	}
	if observed.Predecessor == releaseExecutableVerified &&
		(intent.Phase == releaseTrial && observed.Selector == releaseSelectorTarget ||
			(intent.Phase == releaseRollback || intent.Phase == releaseRollbackLocal) && observed.Selector == releaseSelectorPrevious) {
		observed.RestartJournaled = intent.RestoreRestart
		observed.RestartFailed = intent.RestoreFailed
		if intent.Phase == releaseTrial {
			observed.RestartJournaled = intent.TrialRestart
			observed.RestartFailed = intent.TrialFailed
		}
		proof, err := s.services.Observe(ctx, *intent)
		if err == nil {
			observed.Trial, observed.Rollback = proof.Trial, proof.Rollback
		}
	}
	step := releaseRecoveryDecision(intent.Phase, observed, s.store.now().UTC(), intent.TrialUntil, intent.RollbackUntil)
	if step.Phase != intent.Phase || step.Event != "" {
		if step.Phase == releaseArmed {
			intent.TrialUntil = s.store.now().UTC().Add(releaseSupervisorTrialBudget)
		}
		if step.Phase == releaseRollback {
			intent.RollbackUntil = s.store.now().UTC().Add(releaseSupervisorRollbackBudget)
		}
		if err := s.checkpoint(intent, step.Phase, step.Event); err != nil {
			return false, err
		}
	}
	switch step.Action {
	case releaseSwitch:
		if err := s.store.switchReleaseSelector(ctx, *intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
			// A rename may have landed before a directory sync error.
			return false, err
		}
		return false, s.afterBoundary("forward_switch")
	case releaseRestore:
		if err := s.store.switchReleaseSelector(ctx, *intent, releaseSelectorTarget, releaseSelectorPrevious); err != nil {
			return false, err
		}
		return false, s.afterBoundary("rollback_switch")
	case releaseRestartTrial:
		return false, s.restart(ctx, intent, true)
	case releaseRestartRollback:
		return false, s.restart(ctx, intent, false)
	default:
		return step.Action == releaseWait, nil
	}
}

func (s releaseSupervisor) restart(ctx context.Context, intent *releaseHostIntent, target bool) error {
	until := intent.RollbackUntil
	name := "rollback_restart"
	if target {
		intent.TrialRestart = true
		until = intent.TrialUntil
		name = "trial_restart"
	} else {
		intent.RestoreRestart = true
	}
	if err := s.store.writeHostIntent(*intent); err != nil {
		return err
	}
	if err := s.afterBoundary(name + "_intent"); err != nil {
		return err
	}
	restart, cancel := context.WithTimeout(ctx, until.Sub(s.store.now()))
	defer cancel()
	err := s.services.Restart(restart, *intent, target)
	if boundaryErr := s.afterBoundary(name); boundaryErr != nil {
		return boundaryErr
	}
	if err == nil || errors.Is(err, errReleaseRestartUnconfirmed) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	if target {
		intent.TrialFailed = true
	} else {
		intent.RestoreFailed = true
	}
	return s.store.writeHostIntent(*intent)
}
