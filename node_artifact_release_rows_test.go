package panewire

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

// These tests cover rows 8-16 of the consult's decision table
// (reports/consult-7676-split, "Decision table"): each drives the real
// supervisor and store with scripted service health, and asserts the action
// taken and the node.release.<suffix> event it recorded.

func releaseRowSupervisor(store *releaseArtifactStore, services *releaseFakeServices, arm *releaseArm) *releaseSupervisor {
	return &releaseSupervisor{store: store, services: services, arm: arm}
}

// Row 8: a live reviewer still running at the cap, with every other gate
// passing, installs with the recorded exception.
func TestReleaseRow8ReviewerCapInstallsWithRecordedException(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	services := &releaseFakeServices{target: []releaseHealth{releaseHealthStale}}
	s := releaseRowSupervisor(store, services, allowReleaseTestArm(true))
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTrial))
	checkReleaseSupervisorResult(t, store, releaseSelectorTarget, "node.release.reviewer_wait_elapsed", "node.release.trial_started")
}

// Row 9: the attempt cannot arm - the permit or enrollment changed, work
// raced admission, or the switch failed. The selector is proven old and the
// attempt is deferred; no service is touched.
func TestReleaseRow9PreparedDefersWhenItCannotArm(t *testing.T) {
	for name, setup := range map[string]func(*testing.T, *releaseArtifactStore, releaseHostIntent) *releaseArm{
		"gate changed": func(*testing.T, *releaseArtifactStore, releaseHostIntent) *releaseArm {
			return &releaseArm{eligible: func(releaseHostIntent) bool { return false }}
		},
		"no live handoff": func(*testing.T, *releaseArtifactStore, releaseHostIntent) *releaseArm { return nil },
		"predecessor copy unreadable": func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent) *releaseArm {
			if err := os.Remove(store.stagedPredecessorPath(intent)); err != nil {
				t.Fatal(err)
			}
			return allowReleaseTestArm(false)
		},
		"deadline passed": func(*testing.T, *releaseArtifactStore, releaseHostIntent) *releaseArm {
			return allowReleaseTestArm(false)
		},
	} {
		t.Run(name, func(t *testing.T) {
			store, intent, clock := prepareReleaseSupervisorFixture(t)
			arm := setup(t, store, intent)
			if name == "deadline passed" {
				clock.at = intent.Until
			}
			services := &releaseFakeServices{}
			driveReleaseSupervisor(t, releaseRowSupervisor(store, services, arm), clock, releaseUntilPhase(releaseTerminal))
			checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
			if len(services.restarts) != 0 {
				t.Fatalf("a service restarted before the switch: %v", services.restarts)
			}
		})
	}
	t.Run("switch fails", func(t *testing.T) {
		store, intent, clock := prepareReleaseSupervisorFixture(t)
		if err := os.Remove(filepath.Join(store.root, store.targetReleaseLink(intent))); err != nil {
			t.Fatal(err)
		}
		s := releaseRowSupervisor(store, &releaseFakeServices{}, allowReleaseTestArm(false))
		saved, err := store.hostIntent()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.advance(t.Context(), saved); err == nil {
			t.Fatal("switch to a missing candidate succeeded")
		}
		if got := checkReleaseSupervisorResult(t, store, releaseSelectorPrevious); got.Phase != releaseArmed {
			t.Fatalf("phase after failed switch = %s, want armed", got.Phase)
		}
		// Recovery owns the saved attempt: the selector is proven old.
		recovery := releaseRowSupervisor(store, &releaseFakeServices{}, nil)
		driveReleaseSupervisor(t, recovery, clock, releaseUntilPhase(releaseTerminal))
		checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
	})
}

// Row 10: every gate passes under the fences and the owner is durable. The
// attempt arms before it switches, then starts its trial.
func TestReleaseRow10PreparedInstallsTrial(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	var seen []string
	s := releaseRowSupervisor(store, &releaseFakeServices{target: []releaseHealth{releaseHealthUnproven}}, allowReleaseTestArm(false))
	s.boundary = func(point string) error {
		intent, err := store.hostIntent()
		if err != nil || intent == nil {
			t.Fatalf("journal unreadable at %s: %v", point, err)
		}
		seen = append(seen, point+":"+string(intent.Phase)+":"+selectorName(store.selectorState(*intent)))
		return nil
	}
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTrial))
	want := []string{"armed:armed:previous", "forward_switch:armed:target", "trial:trial:target"}
	if !slices.Equal(seen, want) {
		t.Fatalf("boundaries = %v, want %v (the armed checkpoint must precede the rename)", seen, want)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorTarget, "node.release.trial_started")
}

func selectorName(s releaseSelectorState) string {
	return map[releaseSelectorState]string{
		releaseSelectorUnreadable: "unreadable", releaseSelectorPrevious: "previous",
		releaseSelectorTarget: "target", releaseSelectorUnknown: "unknown",
	}[s]
}

// Row 11: a supervisor that resumes a saved attempt has no live handoff. With
// the selector proven old it defers, whether the attempt was prepared or had
// reached armed, and it restarts nothing.
func TestReleaseRow11RestartRecoveryDefersWithOldSelector(t *testing.T) {
	for _, phase := range []releaseActivationPhase{releasePrepared, releaseArmed} {
		t.Run(string(phase), func(t *testing.T) {
			store, intent, clock := prepareReleaseSupervisorFixture(t)
			intent.Phase = phase
			if err := store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
			services := &releaseFakeServices{}
			driveReleaseSupervisor(t, releaseRowSupervisor(store, services, nil), clock, releaseUntilPhase(releaseTerminal))
			checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
			if len(services.restarts) != 0 {
				t.Fatalf("recovery of an unarmed attempt restarted a service: %v", services.restarts)
			}
		})
	}
}

// Row 12: the target is healthy and the hub confirmed it within the trial
// budget. The attempt installs and finalizes with the target selected.
func TestReleaseRow12HealthyTrialInstalls(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	services := &releaseFakeServices{target: []releaseHealth{
		releaseHealthStale, releaseHealthUnproven, releaseHealthLocal, releaseHealthConfirmed,
	}}
	driveReleaseSupervisor(t, releaseRowSupervisor(store, services, allowReleaseTestArm(false)), clock, releaseUntilPhase(releaseTerminal))
	checkReleaseSupervisorResult(t, store, releaseSelectorTarget, "node.release.trial_started", "node.release.installed")
	if !slices.Equal(services.restarts, []releaseActivationPhase{releaseTrial}) {
		t.Fatalf("restarts = %v, want exactly one trial restart", services.restarts)
	}
}

// Row 13: the trial cannot prove the target - a failed exec, a process that
// stays stale, no evidence, or local health the hub never confirms. At the
// saved deadline the attempt rolls back under the same permit.
func TestReleaseRow13TrialRollsBackAtItsDeadline(t *testing.T) {
	for name, script := range map[string][]releaseHealth{
		"failed exec":       {releaseHealthStale},
		"no evidence":       {releaseHealthUnproven},
		"never confirmed":   {releaseHealthStale, releaseHealthLocal},
		"inactive restarts": {releaseHealthStale, releaseHealthStale, releaseHealthUnproven},
	} {
		t.Run(name, func(t *testing.T) {
			store, _, clock := prepareReleaseSupervisorFixture(t)
			services := &releaseFakeServices{target: script}
			s := releaseRowSupervisor(store, services, allowReleaseTestArm(false))
			trial := driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTrial))
			started := clock.at
			rollback := driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseRollback))
			if clock.at.Before(trial.Until) || clock.at.Sub(started) > releaseSupervisorTrialBudget+10*time.Second {
				t.Fatalf("rolled back at %v, want the saved deadline %v", clock.at, trial.Until)
			}
			if got := releaseEventKinds(rollback); !slices.Equal(got, []string{"node.release.trial_started", "node.release.rollback_started"}) {
				t.Fatalf("events = %v", got)
			}
			if len(services.restarts) > 1 {
				t.Fatalf("trial restarted %d times", len(services.restarts))
			}
			if rollback.Until.Sub(clock.at) <= 0 {
				t.Fatalf("rollback saved no fresh deadline: %v", rollback.Until)
			}
		})
	}
}

// Row 14: the selector is restored and the predecessor is healthy and
// confirmed. The attempt rolls back, finalizes and refuses the failed target.
func TestReleaseRow14RollbackFinalizesAndSuppressesTarget(t *testing.T) {
	store, intent, clock := prepareReleaseSupervisorFixture(t)
	services := &releaseFakeServices{
		target:      []releaseHealth{releaseHealthUnproven},
		predecessor: []releaseHealth{releaseHealthStale, releaseHealthUnproven, releaseHealthLocal, releaseHealthConfirmed},
	}
	driveReleaseSupervisor(t, releaseRowSupervisor(store, services, allowReleaseTestArm(false)), clock, releaseUntilPhase(releaseTerminal))
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.deferred", "node.release.rolled_back")
	if rejected, err := store.releaseDigestRejected(intent.Grant.Order); err != nil || !rejected {
		t.Fatalf("failed target not suppressed on this host: %v %v", rejected, err)
	}
}

// Row 15: the predecessor is healthy locally but the hub has not confirmed.
// The attempt records the deferral, keeps the permit (never terminal), and
// waits past every deadline until the hub's confirmation arrives.
func TestReleaseRow15LocalRollbackRetainsPermitUntilConfirmed(t *testing.T) {
	store, _, clock := prepareReleaseSupervisorFixture(t)
	services := &releaseFakeServices{
		target:      []releaseHealth{releaseHealthUnproven},
		predecessor: []releaseHealth{releaseHealthLocal},
	}
	s := releaseRowSupervisor(store, services, allowReleaseTestArm(false))
	local := driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseRollbackLocal))
	for range 20 {
		clock.at = clock.at.Add(24 * time.Hour)
		if _, err := s.advance(t.Context(), local); err != nil {
			t.Fatal(err)
		}
		if local.Phase != releaseRollbackLocal {
			t.Fatalf("a locally healthy predecessor left rollback_local without hub evidence: %s", local.Phase)
		}
	}
	if got := releaseEventKinds(local); got[len(got)-1] != "node.release.deferred" {
		t.Fatalf("events = %v, want the deferral recorded last", got)
	}
	services.predecessor = []releaseHealth{releaseHealthConfirmed}
	driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTerminal))
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.deferred", "node.release.rolled_back")
}

// Row 16: corrupt intent, an unexpected selector, or a predecessor that
// cannot be restored or shown healthy fences the attempt and mutates nothing
// further. The fence leaves only on proof (decision pw-7870-split-at-grant,
// item 3), and settles with the event the proven selector implies.
func TestReleaseRow16FenceRefusesMutationAndLeavesOnProof(t *testing.T) {
	type fenceCase struct {
		name   string
		phase  releaseActivationPhase
		until  func(time.Time) time.Time
		mutate func(*testing.T, *releaseArtifactStore, releaseHostIntent)
		// early: the fence is structural, so it happens before the deadline.
		early bool
	}
	for _, tc := range []fenceCase{
		{name: "corrupt intent", phase: releaseTrial, until: func(time.Time) time.Time { return time.Time{} }, early: true},
		{name: "unexpected selector", phase: releaseTrial, early: true,
			mutate: func(t *testing.T, store *releaseArtifactStore, _ releaseHostIntent) {
				moveSelector(t, store, "elsewhere")
			}},
		{name: "invalid predecessor", phase: releaseRollback, early: true,
			mutate: func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent) {
				if err := os.WriteFile(store.stagedPredecessorPath(intent), []byte("corrupt"), 0700); err != nil {
					t.Fatal(err)
				}
			}},
		{name: "predecessor never healthy", phase: releaseRollback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, intent, clock := prepareReleaseSupervisorFixture(t)
			intent.Phase, intent.Until = tc.phase, clock.at.Add(time.Minute)
			intent.Events = []releaseActivationEvent{{Kind: "node.release.trial_started", At: clock.at}}
			if tc.until != nil {
				intent.Until = tc.until(clock.at)
			}
			if err := store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
			if tc.phase == releaseTrial {
				moveSelector(t, store, store.targetReleaseLink(intent))
			}
			if tc.mutate != nil {
				tc.mutate(t, store, intent)
			}
			services := &releaseFakeServices{predecessor: []releaseHealth{releaseHealthUnproven}, target: []releaseHealth{releaseHealthUnproven}}
			s := releaseRowSupervisor(store, services, nil)
			start := clock.at
			fenced := driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseRecoveryBlocked))
			if tc.early == (clock.at.Sub(start) > 0) {
				t.Fatalf("fence after %v: early=%t", clock.at.Sub(start), tc.early)
			}
			if kinds := releaseEventKinds(fenced); kinds[len(kinds)-1] != "node.release.recovery_blocked" {
				t.Fatalf("events = %v", kinds)
			}
			selector, restarts := store.selectorState(*fenced), len(services.restarts)
			// A fence refuses every mutation, however long it lasts.
			for range 50 {
				clock.at = clock.at.Add(time.Hour)
				if _, err := s.advance(t.Context(), fenced); err != nil {
					t.Fatal(err)
				}
			}
			if fenced.Phase != releaseRecoveryBlocked || store.selectorState(*fenced) != selector || len(services.restarts) != restarts {
				t.Fatalf("fenced attempt mutated: phase=%s selector=%v restarts=%d", fenced.Phase, store.selectorState(*fenced), len(services.restarts))
			}
		})
	}

	for name, tc := range map[string]struct {
		selector func(*testing.T, *releaseArtifactStore, releaseHostIntent)
		services *releaseFakeServices
		event    string
	}{
		"old selector": {
			services: &releaseFakeServices{predecessor: []releaseHealth{releaseHealthLocal, releaseHealthLocal, releaseHealthConfirmed}},
			event:    "node.release.rolled_back",
		},
		"target selector": {
			selector: func(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent) {
				moveSelector(t, store, store.targetReleaseLink(intent))
			},
			services: &releaseFakeServices{target: []releaseHealth{releaseHealthLocal, releaseHealthLocal, releaseHealthConfirmed}},
			event:    "node.release.installed",
		},
	} {
		t.Run("leaves on proof of the "+name, func(t *testing.T) {
			store, intent, clock := prepareReleaseSupervisorFixture(t)
			intent.Phase, intent.Until = releaseRecoveryBlocked, clock.at
			intent.Events = []releaseActivationEvent{
				{Kind: "node.release.trial_started", At: clock.at}, {Kind: "node.release.recovery_blocked", At: clock.at},
			}
			if err := store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
			if tc.selector != nil {
				tc.selector(t, store, intent)
			}
			s := releaseRowSupervisor(store, tc.services, nil)
			fenced, err := store.hostIntent()
			if err != nil {
				t.Fatal(err)
			}
			// Local health alone is not proof: the hub has not confirmed.
			for range 2 {
				clock.at = clock.at.Add(time.Hour)
				if _, err := s.advance(t.Context(), fenced); err != nil || fenced.Phase != releaseRecoveryBlocked {
					t.Fatalf("fence left without hub confirmation: %s %v", fenced.Phase, err)
				}
			}
			final := driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTerminal))
			if got := releaseEventKinds(final); got[len(got)-1] != tc.event || len(tc.services.restarts) != 0 {
				t.Fatalf("events = %v restarts = %v, want %s with no restart", got, tc.services.restarts, tc.event)
			}
		})
	}
	t.Run("a fence before any trial settles as deferred once the selector is proven old", func(t *testing.T) {
		store, intent, clock := prepareReleaseSupervisorFixture(t)
		intent.Phase, intent.Until = releaseRecoveryBlocked, clock.at
		intent.Events = []releaseActivationEvent{{Kind: "node.release.recovery_blocked", At: clock.at}}
		if err := store.writeHostIntent(intent); err != nil {
			t.Fatal(err)
		}
		// The selector was unreadable when the deadline fenced the attempt.
		moveSelector(t, store, "elsewhere")
		services := &releaseFakeServices{}
		s := releaseRowSupervisor(store, services, nil)
		fenced, err := store.hostIntent()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.advance(t.Context(), fenced); err != nil || fenced.Phase != releaseRecoveryBlocked {
			t.Fatalf("an unknown selector left the fence: %s %v", fenced.Phase, err)
		}
		moveSelector(t, store, intent.PreviousLink)
		driveReleaseSupervisor(t, s, clock, releaseUntilPhase(releaseTerminal))
		checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.recovery_blocked", "node.release.deferred")
		if len(services.restarts) != 0 {
			t.Fatalf("a fence restarted a service: %v", services.restarts)
		}
	})
	t.Run("a fence after a trial does not settle on the old selector alone", func(t *testing.T) {
		store, intent, clock := prepareReleaseSupervisorFixture(t)
		intent.Phase, intent.Until = releaseRecoveryBlocked, clock.at
		intent.Events = []releaseActivationEvent{
			{Kind: "node.release.trial_started", At: clock.at}, {Kind: "node.release.recovery_blocked", At: clock.at},
		}
		if err := store.writeHostIntent(intent); err != nil {
			t.Fatal(err)
		}
		s := releaseRowSupervisor(store, &releaseFakeServices{predecessor: []releaseHealth{releaseHealthLocal}}, nil)
		fenced, err := store.hostIntent()
		if err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if _, err := s.advance(t.Context(), fenced); err != nil || fenced.Phase != releaseRecoveryBlocked {
				t.Fatalf("a tried attempt left its fence without confirmation: %s %v", fenced.Phase, err)
			}
		}
	})
	t.Run("an unknown selector stays fenced even when health is confirmed", func(t *testing.T) {
		store, intent, clock := prepareReleaseSupervisorFixture(t)
		intent.Phase, intent.Until = releaseRecoveryBlocked, clock.at
		intent.Events = []releaseActivationEvent{{Kind: "node.release.trial_started", At: clock.at}}
		if err := store.writeHostIntent(intent); err != nil {
			t.Fatal(err)
		}
		moveSelector(t, store, "elsewhere")
		services := &releaseFakeServices{predecessor: []releaseHealth{releaseHealthConfirmed}, target: []releaseHealth{releaseHealthConfirmed}}
		s := releaseRowSupervisor(store, services, nil)
		fenced, err := store.hostIntent()
		if err != nil {
			t.Fatal(err)
		}
		for range 5 {
			if _, err := s.advance(t.Context(), fenced); err != nil || fenced.Phase != releaseRecoveryBlocked {
				t.Fatalf("unknown selector left the fence: %s %v", fenced.Phase, err)
			}
		}
	})
}
