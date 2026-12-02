package panewire

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// releaseTestClock is the store's injected clock. The supervisor reads every
// recorded timestamp and deadline from it, so a test moves time explicitly.
type releaseTestClock struct{ at time.Time }

func (c *releaseTestClock) now() time.Time { return c.at }

// releaseFakeServices scripts the roster's classified health. Each Observe on
// a side consumes the next scripted value; the last value repeats. Restart
// records the phase it ran in and may change the script.
type releaseFakeServices struct {
	target, predecessor []releaseHealth
	onRestart           func(*releaseFakeServices, releaseHostIntent)
	onObserve           func(releaseHostIntent, bool)
	restarts            []releaseActivationPhase
}

func (s *releaseFakeServices) next(script *[]releaseHealth) releaseHealth {
	if len(*script) == 0 {
		return releaseHealthUnproven
	}
	health := (*script)[0]
	if len(*script) > 1 {
		*script = (*script)[1:]
	}
	return health
}

func (s *releaseFakeServices) Observe(_ context.Context, intent releaseHostIntent, target bool) releaseHealth {
	if s.onObserve != nil {
		s.onObserve(intent, target)
	}
	if target {
		return s.next(&s.target)
	}
	return s.next(&s.predecessor)
}

func (s *releaseFakeServices) Restart(_ context.Context, intent releaseHostIntent) {
	s.restarts = append(s.restarts, intent.Phase)
	if s.onRestart != nil {
		s.onRestart(s, intent)
	}
}

// prepareReleaseSupervisorFixture returns a store holding a prepared attempt
// whose selector still names the incumbent.
func prepareReleaseSupervisorFixture(t *testing.T) (*releaseArtifactStore, releaseHostIntent, *releaseTestClock) {
	t.Helper()
	store, intent := prepareReleaseStagedFixture(t)
	clock := &releaseTestClock{at: time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)}
	store.now = clock.now
	intent.Phase = releasePrepared
	intent.Until = clock.at.Add(releaseSupervisorPrepareBudget)
	intent.Services = []releaseServiceTarget{{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "node-a"}}
	intent.Baseline = []releaseServiceProcess{{PID: 1, Generation: "old", Ready: true}}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	return store, intent, clock
}

func allowReleaseTestArm(reviewerCapped bool) *releaseArm {
	return &releaseArm{eligible: func(releaseHostIntent) bool { return true }, reviewerCapped: reviewerCapped}
}

// driveReleaseSupervisor advances the supervisor without sleeping: it moves
// the fixture clock by every wait the supervisor asks for, until stop holds.
func driveReleaseSupervisor(t *testing.T, s *releaseSupervisor, clock *releaseTestClock, stop func(*releaseHostIntent) bool) *releaseHostIntent {
	t.Helper()
	intent, err := s.store.hostIntent()
	if err != nil || intent == nil {
		t.Fatalf("read activation intent: %v %+v", err, intent)
	}
	for range 5000 {
		if stop(intent) {
			return intent
		}
		wait, err := s.advance(t.Context(), intent)
		if err != nil {
			t.Fatalf("advance in %s: %v", intent.Phase, err)
		}
		clock.at = clock.at.Add(wait)
	}
	t.Fatalf("supervisor did not reach the stop condition: phase=%s events=%v", intent.Phase, releaseEventKinds(intent))
	return nil
}

func releaseUntilPhase(phase releaseActivationPhase) func(*releaseHostIntent) bool {
	return func(i *releaseHostIntent) bool { return i.Phase == phase }
}

func releaseEventKinds(intent *releaseHostIntent) []string {
	var kinds []string
	for _, event := range intent.Events {
		kinds = append(kinds, event.Kind)
	}
	return kinds
}

func checkReleaseSupervisorResult(t *testing.T, store *releaseArtifactStore, selector releaseSelectorState, events ...string) *releaseHostIntent {
	t.Helper()
	intent, err := store.hostIntent()
	if err != nil || intent == nil {
		t.Fatalf("read activation intent: %v, %+v", err, intent)
	}
	if got := releaseEventKinds(intent); !slices.Equal(got, events) || store.selectorState(*intent) != selector {
		t.Fatalf("phase=%s selector=%v events=%v, want selector=%v events=%v", intent.Phase, store.selectorState(*intent), got, selector, events)
	}
	return intent
}

// restartToHealthy models managers that restart the roster onto whatever the
// selector chose: the trial restart brings the candidate up, the rollback
// restart brings the predecessor up.
func restartToHealthy(s *releaseFakeServices, intent releaseHostIntent) {
	switch intent.Phase {
	case releaseTrial:
		s.target = []releaseHealth{releaseHealthLocal}
	default:
		s.predecessor = []releaseHealth{releaseHealthLocal}
	}
}

// moveSelector points the live selector at link, as an outside actor would.
func moveSelector(t *testing.T, store *releaseArtifactStore, link string) {
	t.Helper()
	selector := filepath.Join(store.root, releaseHostSelector)
	if err := os.Remove(selector); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(link, selector); err != nil {
		t.Fatal(err)
	}
}

func TestReleaseSupervisorJournalsRestartBeforeRunningItAndNeverReplaysIt(t *testing.T) {
	for _, point := range []string{"trial_restart_intent", "trial_restart"} {
		t.Run(point, func(t *testing.T) {
			store, _, clock := prepareReleaseSupervisorFixture(t)
			services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale}}
			died := errors.New("supervisor killed")
			first := releaseRowSupervisor(store, services, allowReleaseTestArm(false))
			first.boundary = func(name string) error {
				if name != point {
					return nil
				}
				// The restart is journaled before the command may run.
				saved, err := store.hostIntent()
				if err != nil || !saved.TrialRestart || len(services.restarts) != btoi(point == "trial_restart") {
					t.Fatalf("at %s: journal=%+v err=%v restarts=%v", point, saved, err, services.restarts)
				}
				return died
			}
			intent, err := store.hostIntent()
			if err != nil {
				t.Fatal(err)
			}
			for err == nil {
				_, err = first.advance(t.Context(), intent)
			}
			if !errors.Is(err, died) {
				t.Fatalf("first supervisor stopped with %v", err)
			}
			before := len(services.restarts)
			// A new supervisor reconciles from the journal and observations
			// alone. The ambiguous restart is never replayed; the trial ends
			// at its saved deadline.
			recovered := releaseRowSupervisor(store, services, nil)
			final := driveReleaseSupervisor(t, recovered, clock, releaseUntilPhase(releaseRollback))
			if len(services.restarts) != before || !final.TrialRestart {
				t.Fatalf("restart replayed after recovery: before=%d after=%v", before, services.restarts)
			}
		})
	}
}

func btoi(b bool) int {
	if b {
		return 1
	}
	return 0
}

func TestReleaseSupervisorRestartsAtMostOncePerPhase(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale}, predecessor: []releaseHealth{releaseHealthStale}}
	s := releaseRowSupervisor(store, services, allowReleaseTestArm(false))
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseRecoveryBlocked))
	if !slices.Equal(services.restarts, []releaseActivationPhase{releaseTrial, releaseRollback}) {
		t.Fatalf("restarts = %v, want one per phase", services.restarts)
	}
	intent := checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.recovery_blocked")
	if !intent.TrialRestart || !intent.RestoreRestart {
		t.Fatalf("restarts were not journaled: %+v", intent)
	}
}

func TestReleaseSupervisorWritesArmedBeforeTheSelectorAndSettlesNothingEarly(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	s := releaseRowSupervisor(store, &releaseFakeServices{}, allowReleaseTestArm(false))
	s.boundary = func(point string) error {
		intent, err := store.hostIntent()
		if err != nil {
			t.Fatal(err)
		}
		if point == "armed" && (intent.Phase != releaseArmed || store.selectorState(*intent) != releaseSelectorPrevious) {
			t.Fatalf("armed boundary saw phase=%s selector=%v: the checkpoint must be durable before the rename", intent.Phase, store.selectorState(*intent))
		}
		return nil
	}
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTrial))
}

// A selector write that keeps failing must still end at its phase deadline.
func TestReleaseSupervisorFencesAFailingRestoreAtItsDeadline(t *testing.T) {
	store, intent, clock := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.Until = releaseRollback, clock.at.Add(time.Minute)
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	moveSelector(t, store, store.targetReleaseLink(intent))
	// Every selector replacement names the same scratch entry, which exists.
	store.newAttempt = func() string { return "blocked" }
	if err := os.Mkdir(filepath.Join(store.root, ".activation-blocked"), 0700); err != nil {
		t.Fatal(err)
	}
	s := releaseRowSupervisor(store, &releaseFakeServices{}, nil)
	saved, err := store.hostIntent()
	if err != nil {
		t.Fatal(err)
	}
	failures := 0
	for saved.Phase == releaseRollback {
		if _, err := s.advance(t.Context(), saved); err != nil {
			failures++
		}
		clock.at = clock.at.Add(10 * time.Second)
		if failures > 100 {
			t.Fatal("restore failed forever without a fence")
		}
	}
	if saved.Phase != releaseRecoveryBlocked || failures == 0 || store.selectorState(*saved) != releaseSelectorTarget {
		t.Fatalf("phase=%s failures=%d selector=%v", saved.Phase, failures, store.selectorState(*saved))
	}
}

func TestReleaseSupervisorHoldsTheCloseBarrierThroughTrial(t *testing.T) {
	jobs := t.TempDir()
	if err := fleet.BeginCloseOpsDrain(t.Context(), jobs); err != nil {
		t.Fatal(err)
	}
	store, _, clock := prepareReleaseSupervisorFixture(t)
	probe := func() error {
		ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
		defer cancel()
		return fleet.EnableCloseOps(ctx, jobs, nil, time.Now())
	}
	services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale, releaseHealthUnproven}}
	var probes []error
	services.onRestart = func(*releaseFakeServices, releaseHostIntent) { probes = append(probes, probe()) }
	s := releaseRowSupervisor(store, services, allowReleaseTestArm(false))
	s.barrier = &releaseCloseBarrier{acquire: func(ctx context.Context) (func(), error) {
		return lockReleaseCloseScopes(ctx, []releaseServiceTarget{{Jobs: jobs}})
	}}
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseRollback))
	if len(probes) != 1 || !errors.Is(probes[0], context.DeadlineExceeded) {
		t.Fatalf("close admission during the trial: probes=%v", probes)
	}
	// The barrier covers the whole attempt, so close admission is still shut
	// out between the trial and the rollback.
	if err := probe(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close admission after the trial ended: %v", err)
	}
	s.barrier.drop()
	if err := probe(); errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("barrier outlived its supervisor: %v", err)
	}
}

// Without the barrier no service may be restarted, yet the saved deadline
// still ends the wait: the attempt rolls back, then fences, never hanging.
func TestReleaseSupervisorBoundsAnUnavailableCloseBarrier(t *testing.T) {
	store, saved, clock := prepareReleaseSupervisorFixture(t)
	saved.Phase, saved.Until = releaseTrial, clock.at.Add(releaseSupervisorTrialBudget)
	saved.Events = []releaseActivationEvent{{Kind: "node.release.trial_started", At: clock.at}}
	if err := store.writeHostIntent(saved); err != nil {
		t.Fatal(err)
	}
	moveSelector(t, store, store.targetReleaseLink(saved))
	services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale}, predecessor: []releaseHealth{releaseHealthStale}}
	s := releaseRowSupervisor(store, services, nil)
	s.barrier = &releaseCloseBarrier{acquire: func(context.Context) (func(), error) { return nil, errors.New("close ops are not drained") }}
	intent, err := store.hostIntent()
	if err != nil {
		t.Fatal(err)
	}
	for step := 0; intent.Phase != releaseRecoveryBlocked; step++ {
		// A failed pass exits and the watcher runs it again a moment later.
		_, _ = s.advance(t.Context(), intent)
		clock.at = clock.at.Add(5 * time.Second)
		if step > 500 {
			t.Fatalf("an unavailable barrier waited forever in %s", intent.Phase)
		}
	}
	if len(services.restarts) != 0 {
		t.Fatalf("a service restarted without the close-ops barrier: %v", services.restarts)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.recovery_blocked")
}

// A step that fails is retried in the same process, from the durable state.
// The supervisor does not hand its deadlines to the boot watcher.
func TestReleaseSupervisorRetriesAFailedStepInProcess(t *testing.T) {
	store, intent, clock := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.Until = releaseTrial, clock.at.Add(releaseSupervisorTrialBudget)
	intent.Events = []releaseActivationEvent{{Kind: "node.release.trial_started", At: clock.at}}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	moveSelector(t, store, store.targetReleaseLink(intent))
	services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale, releaseHealthStale, releaseHealthConfirmed}}
	attempts := 0
	s := releaseRowSupervisor(store, services, nil)
	s.barrier = &releaseCloseBarrier{acquire: func(context.Context) (func(), error) {
		attempts++
		if attempts == 1 {
			return nil, errors.New("a close operation holds the barrier")
		}
		return func() {}, nil
	}}
	if err := s.runLocked(t.Context()); err != nil {
		t.Fatalf("runLocked gave up on a transient failure: %v", err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorTarget, "node.release.trial_started", "node.release.installed")
	if attempts != 2 || len(services.restarts) != 1 {
		t.Fatalf("barrier attempts=%d restarts=%v", attempts, services.restarts)
	}
}
