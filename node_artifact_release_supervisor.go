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
func (s releaseSupervisor) run(ctx context.Context, start func(*releaseHostIntent) error) error {
	_, unlock, err := tryArtifactStoreLock(filepath.Join(s.store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return err
	}
	defer unlock()
	return s.runLocked(ctx, start)
}

func (s releaseSupervisor) runLocked(ctx context.Context, start func(*releaseHostIntent) error) error {
	intent, err := s.store.hostIntent()
	if err != nil || intent == nil {
		return err
	}
	if intent.Phase == releaseStaged {
		return nil
	}
	if intent.Phase == releasePrepared && start != nil {
		if err := s.startTrial(ctx, intent, start); err != nil {
			return err
		}
	}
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

func (s releaseSupervisor) startTrial(ctx context.Context, intent *releaseHostIntent, recheck func(*releaseHostIntent) error) error {
	if s.store.selectorState(*intent) != releaseSelectorPrevious || !s.store.verifyReleasePredecessor(*intent) {
		return s.checkpoint(intent, releaseRecoveryBlocked, "node.release.recovery_blocked")
	}
	if err := recheck(intent); err != nil {
		return s.checkpoint(intent, releaseTerminal, "node.release.deferred")
	}
	intent.TrialUntil = s.store.now().UTC().Add(releaseSupervisorTrialBudget)
	if err := s.checkpoint(intent, releaseArmed, ""); err != nil {
		return err
	}
	if err := s.store.switchReleaseSelector(ctx, *intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
		// A directory sync can fail after rename. Recovery uses the actual
		// selector before deciding whether to cancel or initiate rollback.
		return err
	}
	return s.afterBoundary("forward_switch")
}

func (s releaseSupervisor) advance(ctx context.Context, intent *releaseHostIntent) (wait bool, err error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	observed := releaseRecoveryObservation{
		Selector: s.store.selectorState(*intent), PredecessorVerified: s.store.verifyReleasePredecessor(*intent),
	}
	observedServices := false
	if intent.Phase == releaseArmed || intent.Phase == releaseTrial || intent.Phase == releaseRollback || intent.Phase == releaseRollbackLocal {
		proof, err := s.services.Observe(ctx, *intent)
		if err == nil {
			observedServices = true
			observed.Trial, observed.Rollback = proof.Trial, proof.Rollback
		}
		if intent.TrialFailed {
			observed.Trial = releaseHealthFailed
		}
		if intent.RestoreFailed {
			observed.Rollback = releaseHealthFailed
		}
	}
	step := releaseRecoveryDecision(intent.Phase, observed, s.store.now().UTC(), intent.TrialUntil, intent.RollbackUntil)
	if step.Phase != intent.Phase || step.Event != "" {
		if step.Phase == releaseRollback {
			intent.RollbackUntil = s.store.now().UTC().Add(releaseSupervisorRollbackBudget)
		}
		if err := s.checkpoint(intent, step.Phase, step.Event); err != nil {
			return false, err
		}
	}
	switch step.Action {
	case releaseRestore:
		if err := s.store.switchReleaseSelector(ctx, *intent, releaseSelectorTarget, releaseSelectorPrevious); err != nil {
			return false, err
		}
		return false, s.afterBoundary("rollback_switch")
	case releaseProbeTrial:
		if observedServices && observed.Trial == releaseHealthPending && !intent.TrialRestart {
			return false, s.restart(ctx, intent, true)
		}
		return true, nil
	case releaseProbeRollback:
		if observedServices && !intent.RestoreRestart {
			return false, s.restart(ctx, intent, false)
		}
		return true, nil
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
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return nil
	}
	if target {
		intent.TrialFailed = true
	} else {
		intent.RestoreFailed = true
	}
	return s.store.writeHostIntent(*intent)
}
