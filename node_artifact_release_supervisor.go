package panewire

import (
	"context"
	"errors"
	"log/slog"
	"path/filepath"
	"slices"
	"time"
)

const releaseSupervisorProbeInterval = time.Second

// releaseServiceController owns the exact enrolled service set. Observe
// classifies the whole roster, never returns an error, and judges the
// target's executable when target is true and the predecessor's otherwise.
type releaseServiceController interface {
	Observe(ctx context.Context, intent releaseHostIntent, target bool) releaseHealth
	Restart(ctx context.Context, intent releaseHostIntent)
}

// releaseArm is the live handoff's gate. Only a supervisor started by a
// daemon's GRANT has one, and only its first look at a prepared attempt may
// use it; a supervisor that resumes a saved attempt can never arm.
type releaseArm struct {
	// eligible rechecks, under the inherited host lock, that the enrollment
	// that allowed the handoff still holds.
	eligible       func(releaseHostIntent) bool
	reviewerCapped bool
	spent          bool
}

// releaseCloseBarrier is the close-ops lock the supervisor holds from its
// first service-disturbing action through settlement. Taking it can fail, so
// it is a precondition of those actions and bounded by the phase deadline.
type releaseCloseBarrier struct {
	acquire func(context.Context) (func(), error)
	release func()
}

func (b *releaseCloseBarrier) hold(ctx context.Context) error {
	if b == nil || b.release != nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, releaseObserveLimit)
	defer cancel()
	release, err := b.acquire(ctx)
	if err != nil {
		return err
	}
	b.release = release
	return nil
}

func (b *releaseCloseBarrier) drop() {
	if b != nil && b.release != nil {
		b.release()
		b.release = nil
	}
}

type releaseSupervisor struct {
	store    *releaseArtifactStore
	services releaseServiceController
	barrier  *releaseCloseBarrier
	arm      *releaseArm
	// boundary is called after each durable boundary. Production uses it to
	// acknowledge the handoff; tests use it to die at a named boundary.
	boundary func(string) error
}

func (s releaseSupervisor) afterBoundary(name string) error {
	if s.boundary != nil {
		return s.boundary(name)
	}
	return nil
}

// checkpoint persists the transition before any selector or service action
// that depends on it. Entering a deadline phase saves that phase's deadline.
func (s releaseSupervisor) checkpoint(intent *releaseHostIntent, step releaseRecoveryStep) error {
	if step.Event == "node.release.rolled_back" {
		// The failed target stays refused on this host.
		if err := s.store.rejectReleaseDigest(intent.Grant.Order); err != nil {
			return err
		}
	}
	if step.Phase != intent.Phase && step.Phase.budget() > 0 {
		intent.Until = s.store.now().UTC().Add(step.Phase.budget())
	}
	intent.Phase = step.Phase
	if step.Event != "" {
		intent.Events = append(intent.Events, releaseActivationEvent{Kind: step.Event, At: s.store.now().UTC()})
	}
	if err := s.store.writeHostIntent(*intent); err != nil {
		return err
	}
	if step.Event != "" {
		slog.Info(step.Event, "machine", intent.Grant.Order.Machine, "attempt", intent.Grant.Order.Attempt,
			"release", intent.Grant.Order.Release, "event_id", releaseEventID(intent.Grant.Order.Attempt, len(intent.Events)),
			"reason", releaseEventReason(step.Event))
	}
	return s.afterBoundary(string(step.Phase))
}

// run takes the host mutation lock and holds it through settlement.
func (s releaseSupervisor) run(ctx context.Context) error {
	_, unlock, err := tryArtifactStoreLock(filepath.Join(s.store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return err
	}
	defer unlock()
	return s.runLocked(ctx)
}

// runLocked drives the attempt to its terminal record. A fence is not an
// exit: while recovery_blocked the loop keeps observing and mutates nothing.
func (s releaseSupervisor) runLocked(ctx context.Context) error {
	defer s.barrier.drop()
	intent, err := s.store.hostIntent()
	if err != nil || intent == nil || intent.Phase == releaseStaged {
		return err
	}
	for intent.Phase != releaseTerminal {
		wait, err := s.advance(ctx, intent)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			// Every action is bounded by its saved deadline, so retrying from
			// the durable state cannot wait forever; the supervisor does not
			// depend on the boot watcher to enforce its own deadlines.
			slog.Warn("release supervisor step failed; retrying", "attempt", intent.Grant.Order.Attempt, "phase", string(intent.Phase), "error", err)
			if err := s.reload(intent); err != nil {
				return err
			}
			wait = releaseSupervisorProbeInterval
		}
		if wait > 0 {
			if err := sleepReleaseArtifact(ctx, wait); err != nil {
				return err
			}
		}
	}
	return nil
}

// reload replaces the in-memory intent with the durable one, so a retry never
// acts on a checkpoint that failed to persist.
func (s releaseSupervisor) reload(intent *releaseHostIntent) error {
	saved, err := s.store.hostIntent()
	if err != nil || saved == nil {
		return errors.Join(errors.New("release journal unavailable"), err)
	}
	*intent = *saved
	return nil
}

func (s *releaseSupervisor) observe(ctx context.Context, intent *releaseHostIntent) releaseRecoveryInput {
	in := releaseRecoveryInput{
		Phase: intent.Phase, Now: s.store.now().UTC(), Until: intent.Until,
		Selector:    s.store.selectorState(*intent),
		Predecessor: releaseExecutableObservation(verifyReleaseArtifactFile(s.store.stagedPredecessorPath(*intent), intent.Predecessor)),
		Restarted:   intent.TrialRestart,
		Untried:     !slices.ContainsFunc(intent.Events, func(e releaseActivationEvent) bool { return e.Kind == "node.release.trial_started" }),
	}
	if intent.Phase != releaseTrial {
		in.Restarted = intent.RestoreRestart
	}
	if intent.Phase == releasePrepared && s.arm != nil && !s.arm.spent {
		s.arm.spent = true
		in.Armable = in.Selector == releaseSelectorPrevious && in.Predecessor == releaseExecutableVerified && s.arm.eligible(*intent)
	}
	switch intent.Phase {
	case releaseTrial, releaseRollback, releaseRollbackLocal, releaseRecoveryBlocked:
		selected := in.Selector == releaseSelectorPrevious || in.Selector == releaseSelectorTarget
		if selected && !(intent.Phase == releaseRollback && in.Selector == releaseSelectorTarget) {
			in.Health = s.services.Observe(ctx, *intent, in.Selector == releaseSelectorTarget)
		}
	}
	return in
}

// advance takes one step and returns how long to wait before the next.
func (s *releaseSupervisor) advance(ctx context.Context, intent *releaseHostIntent) (time.Duration, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	step := releaseRecoveryDecision(s.observe(ctx, intent))
	switch step.Action {
	case releaseSwitch, releaseRestartTrial, releaseRestartRollback:
		// A barrier that cannot be taken fails the action. The failure is
		// retried and, at the deadline, the table takes the deadline action.
		if err := s.barrier.hold(ctx); err != nil {
			return 0, err
		}
	}
	if step.Phase != intent.Phase || step.Event != "" {
		if step.Action == releaseSwitch && s.arm != nil && s.arm.reviewerCapped {
			intent.Events = append(intent.Events, releaseActivationEvent{Kind: "node.release.reviewer_wait_elapsed", At: s.store.now().UTC()})
		}
		if err := s.checkpoint(intent, step); err != nil {
			return 0, err
		}
	}
	var err error
	switch step.Action {
	case releaseSwitch:
		if err = s.store.switchReleaseSelector(ctx, *intent, releaseSelectorPrevious, releaseSelectorTarget); err == nil {
			err = s.afterBoundary("forward_switch")
		}
	case releaseRestore:
		if err = s.store.switchReleaseSelector(ctx, *intent, releaseSelectorTarget, releaseSelectorPrevious); err != nil && !s.store.now().Before(intent.Until) {
			// The table offers a restore until it succeeds, so a restore that
			// keeps failing has no later deadline action of its own: it fences.
			slog.Warn("release restore failed at its deadline", "attempt", intent.Grant.Order.Attempt, "error", err)
			return 0, s.checkpoint(intent, releaseRecoveryStep{Phase: releaseRecoveryBlocked, Action: releaseFence, Event: "node.release.recovery_blocked"})
		}
		if err == nil {
			err = s.afterBoundary("rollback_switch")
		}
	case releaseRestartTrial, releaseRestartRollback:
		err = s.restart(ctx, intent, step.Action == releaseRestartTrial)
	case releaseWait:
		if intent.Phase == releaseRollbackLocal {
			return 10 * releaseSupervisorProbeInterval, nil
		}
		return releaseSupervisorProbeInterval, nil
	case releaseHold:
		return 10 * releaseSupervisorProbeInterval, nil
	}
	return 0, err
}

// restart journals the restart before the command runs, so a crash between
// the journal and the command is never replayed.
func (s *releaseSupervisor) restart(ctx context.Context, intent *releaseHostIntent, target bool) error {
	name := "rollback_restart"
	if target {
		intent.TrialRestart, name = true, "trial_restart"
	} else {
		intent.RestoreRestart = true
	}
	if err := s.store.writeHostIntent(*intent); err != nil {
		return err
	}
	if err := s.afterBoundary(name + "_intent"); err != nil {
		return err
	}
	restart, cancel := context.WithTimeout(ctx, intent.Until.Sub(s.store.now()))
	defer cancel()
	s.services.Restart(restart, *intent)
	return s.afterBoundary(name)
}
