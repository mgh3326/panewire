package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

func TestReleaseSupervisorRejectsMissingVerifiedPredecessor(t *testing.T) {
	store, intent := prepareReleaseSupervisorFixture(t)
	if err := os.Remove(store.stagedPredecessorPath(intent)); err != nil {
		t.Fatal(err)
	}
	services := &releaseSupervisorTestServices{}
	s := releaseSupervisor{store: store, services: services}
	if err := s.run(t.Context(), allowReleaseTestArm); err != nil {
		t.Fatal(err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.recovery_blocked")
	if len(services.restarts) != 0 {
		t.Fatalf("service restarted without predecessor bytes: %v", services.restarts)
	}
}

type releaseSupervisorTestServices struct {
	trial, predecessor releaseHealth
	failCandidate      bool
	observeError       error
	restarts           []bool
}

func allowReleaseTestArm(*releaseHostIntent) releaseArmGate { return releaseArmEligible }

func (s *releaseSupervisorTestServices) Observe(context.Context, releaseHostIntent) (releaseRecoveryObservation, error) {
	return releaseRecoveryObservation{Trial: s.trial, Rollback: s.predecessor}, s.observeError
}

func (s *releaseSupervisorTestServices) Restart(_ context.Context, _ releaseHostIntent, target bool) error {
	s.restarts = append(s.restarts, target)
	if target {
		if s.failCandidate {
			s.predecessor = releaseHealthPending
			return errors.New("candidate could not exec")
		}
		s.trial, s.predecessor = releaseHealthConfirmed, releaseHealthPending
	} else {
		s.trial, s.predecessor = releaseHealthPending, releaseHealthConfirmed
	}
	return nil
}

func prepareReleaseSupervisorFixture(t *testing.T) (*releaseArtifactStore, releaseHostIntent) {
	t.Helper()
	store, root := releaseArtifactTestStore(t)
	fixture := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, releaseArtifactTestScript(releaseArtifactTestTag))
	req := fixture.request()
	candidate, err := store.stageReleaseCandidate(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	old := filepath.Join(root, "incumbent")
	if err := os.WriteFile(old, releaseArtifactTestScript("v1.2.2"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("incumbent", filepath.Join(root, releaseHostSelector)); err != nil {
		t.Fatal(err)
	}
	predecessor, err := store.stageReleasePredecessor(t.Context(), old)
	if err != nil {
		t.Fatal(err)
	}
	permit := testReleaseActivationPermit("node-a", "attempt-a")
	permit.Order.Release, permit.Order.Digest = candidate.Tag, candidate.Digest
	permit.Incumbent = "v1.2.2"
	intent := releaseHostIntent{
		Grant: permit, Phase: releasePrepared, PreviousLink: "incumbent",
		PreviousTag: "v1.2.2", Predecessor: predecessor, Candidate: candidate,
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	return store, intent
}

func checkReleaseSupervisorResult(t *testing.T, store *releaseArtifactStore, selector releaseSelectorState, events ...string) {
	t.Helper()
	intent, err := store.hostIntent()
	if err != nil || intent == nil {
		t.Fatalf("read activation intent: %v, %+v", err, intent)
	}
	var actual []string
	for _, event := range intent.Events {
		actual = append(actual, event.Kind)
	}
	if !slices.Equal(actual, events) || store.selectorState(*intent) != selector {
		t.Fatalf("selector=%v, events=%v, want %v, %v", store.selectorState(*intent), actual, selector, events)
	}
}

func TestReleaseSupervisorFinalGuardDefersBeforeSwitch(t *testing.T) {
	store, _ := prepareReleaseSupervisorFixture(t)
	services := &releaseSupervisorTestServices{}
	s := releaseSupervisor{store: store, services: services}
	if err := s.run(t.Context(), func(*releaseHostIntent) releaseArmGate {
		return releaseArmUnavailable
	}); err != nil {
		t.Fatal(err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
	if len(services.restarts) != 0 {
		t.Fatalf("service restarted after guard failure: %v", services.restarts)
	}
}

func TestReleaseSupervisorRecoversKnownOldSelector(t *testing.T) {
	store, _ := prepareReleaseSupervisorFixture(t)
	services := &releaseSupervisorTestServices{}
	s := releaseSupervisor{store: store, services: services}
	if err := s.run(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
	if len(services.restarts) != 0 {
		t.Fatalf("recovery of an unarmed attempt restarted a service: %v", services.restarts)
	}
}

func TestReleaseSupervisorRestartRecoveryUsesActualSelector(t *testing.T) {
	for _, tc := range []struct {
		killAt string
		where  releaseSelectorState
		events []string
	}{
		{"armed", releaseSelectorPrevious, []string{"node.release.deferred"}},
		{"forward_switch", releaseSelectorTarget, []string{"node.release.trial_started", "node.release.installed"}},
		{"trial", releaseSelectorTarget, []string{"node.release.trial_started", "node.release.installed"}},
		{"trial_restart", releaseSelectorTarget, []string{"node.release.trial_started", "node.release.installed"}},
		{"terminal", releaseSelectorTarget, []string{"node.release.trial_started", "node.release.installed"}},
	} {
		t.Run(tc.killAt, func(t *testing.T) {
			store, _ := prepareReleaseSupervisorFixture(t)
			services := &releaseSupervisorTestServices{trial: releaseHealthPending, predecessor: releaseHealthConfirmed}
			lost := errors.New("supervisor interrupted at durable boundary")
			s := releaseSupervisor{store: store, services: services, boundary: func(boundary string) error {
				if boundary == tc.killAt {
					return lost
				}
				return nil
			}}
			if err := s.run(t.Context(), allowReleaseTestArm); !errors.Is(err, lost) {
				t.Fatalf("supervisor interruption = %v, want injected failure", err)
			}
			restarted, err := openReleaseArtifactStore(store.root, store.now)
			if err != nil {
				t.Fatal(err)
			}
			recovery := releaseSupervisor{store: restarted, services: services}
			if err := recovery.run(t.Context(), nil); err != nil {
				t.Fatal(err)
			}
			checkReleaseSupervisorResult(t, restarted, tc.where, tc.events...)
			if len(services.restarts) > 1 {
				t.Fatalf("ambiguous restart replayed: %v", services.restarts)
			}
		})
	}
}

func TestReleaseSupervisorCandidateExecFailureRestoresHealthyPredecessor(t *testing.T) {
	store, _ := prepareReleaseSupervisorFixture(t)
	services := &releaseSupervisorTestServices{trial: releaseHealthPending, failCandidate: true}
	s := releaseSupervisor{store: store, services: services}
	if err := s.run(t.Context(), allowReleaseTestArm); err != nil {
		t.Fatal(err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.rolled_back")
	if !slices.Equal(services.restarts, []bool{true, false}) {
		t.Fatalf("restart sequence %v, want candidate then predecessor", services.restarts)
	}
}

func TestReleaseRecoveryDecisionsFenceFailedPredecessor(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	proof := releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: releaseExecutableVerified, Rollback: releaseHealthFailed}
	actual := releaseRecoveryDecision(releaseRollback, proof, now, time.Time{}, now.Add(time.Minute))
	if actual.Action != releaseFence || actual.Event != "node.release.recovery_blocked" {
		t.Fatalf("failed rollback decision = %+v, want fenced recovery_blocked", actual)
	}
}

func TestReleaseSupervisorDoesNotReplayAmbiguousRestart(t *testing.T) {
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.TrialUntil, intent.TrialRestart = releaseArmed, store.now().Add(time.Minute), true
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	if err := store.switchReleaseSelector(t.Context(), intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
		t.Fatal(err)
	}
	intent.Phase = releaseTrial
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	services := &releaseSupervisorTestServices{}
	s := releaseSupervisor{store: store, services: services}
	wait, err := s.advance(t.Context(), &intent)
	if err != nil || !wait || len(services.restarts) != 0 {
		t.Fatalf("ambiguous restart was replayed: restarts=%v wait=%t err=%v", services.restarts, wait, err)
	}
}

func TestReleaseRecoveryDecisionsDeferLocalRollbackUntilHubEvidence(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	proof := releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: releaseExecutableVerified, Rollback: releaseHealthLocal}
	actual := releaseRecoveryDecision(releaseRollback, proof, now, time.Time{}, now.Add(time.Minute))
	if actual.Action != releaseWait || actual.Phase != releaseRollbackLocal || actual.Event != "node.release.deferred" {
		t.Fatalf("local-only rollback decision = %+v, want deferred with permit held", actual)
	}
}

func TestReleaseLocalRollbackRetriesInconclusiveReadiness(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	proof := releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: releaseExecutableVerified}
	deadline := now.Add(-time.Minute)
	missed := releaseRecoveryDecision(releaseRollbackLocal, proof, now, time.Time{}, deadline)
	if missed.Phase != releaseRollbackLocal || missed.Action != releaseWait || missed.Event != "" {
		t.Fatalf("missed readiness permanently fenced the local rollback: %+v", missed)
	}
	proof.Rollback = releaseHealthConfirmed
	confirmed := releaseRecoveryDecision(missed.Phase, proof, now, time.Time{}, deadline)
	if confirmed.Phase != releaseTerminal || confirmed.Action != releaseFinalize || confirmed.Event != "node.release.rolled_back" {
		t.Fatalf("recovered readiness and confirmation did not settle: %+v", confirmed)
	}
}

func TestReleaseRecoveryTransitionTable(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	verified := releaseExecutableVerified
	old := releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: verified}
	target := releaseRecoveryObservation{Selector: releaseSelectorTarget, Predecessor: verified}
	arm := func(gate releaseArmGate, predecessor releaseExecutableProof) releaseRecoveryObservation {
		return releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: predecessor, Handoff: true, ArmGate: gate}
	}
	trial := func(health releaseHealth, sent bool) releaseRecoveryObservation {
		return releaseRecoveryObservation{Selector: releaseSelectorTarget, Predecessor: verified, Trial: health, RestartJournaled: sent}
	}
	rollback := func(health releaseHealth, sent bool) releaseRecoveryObservation {
		return releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: verified, Rollback: health, RestartJournaled: sent}
	}
	fenced := releaseRecoveryStep{releaseRecoveryBlocked, releaseFence, "node.release.recovery_blocked"}
	cancel := releaseRecoveryStep{releaseTerminal, releaseCancel, "node.release.deferred"}
	restore := releaseRecoveryStep{releaseRollback, releaseRestore, "node.release.rollback_started"}
	for _, row := range []struct {
		name    string
		phase   releaseActivationPhase
		proof   releaseRecoveryObservation
		expired bool
		want    releaseRecoveryStep
	}{
		{"terminal_is_immutable", releaseTerminal, old, true, releaseRecoveryStep{releaseTerminal, releaseWait, ""}},
		{"unexpected_selector", releaseTrial, releaseRecoveryObservation{Predecessor: verified}, false, fenced},
		{"unreadable_selector", releaseRollback, releaseRecoveryObservation{Selector: releaseSelectorUnreadable}, true, releaseRecoveryStep{releaseRollback, releaseWait, ""}},
		{"prepared_target_without_arm", releasePrepared, target, false, fenced},
		{"prepared_without_live_handoff", releasePrepared, old, false, cancel},
		{"prepared_profile_unknown", releasePrepared, arm(releaseArmUnavailable, verified), false, cancel},
		{"prepared_roster_changed", releasePrepared, arm(releaseArmRosterChanged, verified), false, cancel},
		{"prepared_acceptance_disabled", releasePrepared, arm(releaseArmDisabled, verified), false, cancel},
		{"prepared_predecessor_unreadable", releasePrepared, arm(releaseArmEligible, releaseExecutableUnreadable), false, cancel},
		{"prepared_predecessor_invalid", releasePrepared, arm(releaseArmEligible, releaseExecutableInvalid), false, fenced},
		{"prepared_current_roster_eligible", releasePrepared, arm(releaseArmEligible, verified), false, releaseRecoveryStep{releaseArmed, releaseSwitch, ""}},
		{"armed_rename_did_not_land", releaseArmed, old, false, cancel},
		{"armed_target_observed", releaseArmed, target, false, releaseRecoveryStep{releaseTrial, releaseAdvance, "node.release.trial_started"}},
		{"armed_target_predecessor_unreadable", releaseArmed, releaseRecoveryObservation{Selector: releaseSelectorTarget}, true, releaseRecoveryStep{releaseArmed, releaseWait, ""}},
		{"armed_target_predecessor_invalid", releaseArmed, releaseRecoveryObservation{Selector: releaseSelectorTarget, Predecessor: releaseExecutableInvalid}, false, fenced},
		{"trial_wrong_selector", releaseTrial, old, false, fenced},
		{"trial_process_unknown", releaseTrial, trial(releaseHealthUnknown, false), false, releaseRecoveryStep{releaseTrial, releaseWait, ""}},
		{"trial_locally_ready_hub_absent", releaseTrial, trial(releaseHealthLocal, true), false, releaseRecoveryStep{releaseTrial, releaseWait, ""}},
		{"trial_locally_ready_hub_absent_at_deadline", releaseTrial, trial(releaseHealthLocal, true), true, restore},
		{"trial_process_unknown_at_deadline", releaseTrial, trial(releaseHealthUnknown, true), true, restore},
		{"trial_failed", releaseTrial, trial(releaseHealthFailed, true), false, restore},
		{"trial_wrong_executable", releaseTrial, trial(releaseHealthWrongExecutable, true), false, restore},
		{"trial_start_failed_with_pending_process", releaseTrial, releaseRecoveryObservation{Selector: releaseSelectorTarget, Predecessor: verified, RestartFailed: true, Trial: releaseHealthPending}, false, restore},
		{"trial_requires_restart", releaseTrial, trial(releaseHealthPending, false), false, releaseRecoveryStep{releaseTrial, releaseRestartTrial, ""}},
		{"trial_restart_is_ambiguous", releaseTrial, trial(releaseHealthInactive, true), false, releaseRecoveryStep{releaseTrial, releaseWait, ""}},
		{"trial_hub_confirmed", releaseTrial, trial(releaseHealthConfirmed, true), false, releaseRecoveryStep{releaseTerminal, releaseFinalize, "node.release.installed"}},
		{"rollback_rename_pending", releaseRollback, target, false, releaseRecoveryStep{releaseRollback, releaseRestore, ""}},
		{"rollback_rename_expired", releaseRollback, target, true, fenced},
		{"rollback_manager_inconclusive_at_deadline", releaseRollback, rollback(releaseHealthUnknown, true), true, releaseRecoveryStep{releaseRollback, releaseWait, ""}},
		{"rollback_requires_restart", releaseRollback, rollback(releaseHealthInactive, false), false, releaseRecoveryStep{releaseRollback, releaseRestartRollback, ""}},
		{"rollback_restart_is_ambiguous", releaseRollback, rollback(releaseHealthInactive, true), false, releaseRecoveryStep{releaseRollback, releaseWait, ""}},
		{"rollback_inactive_at_deadline", releaseRollback, rollback(releaseHealthInactive, true), true, fenced},
		{"rollback_invalid_artifact", releaseRollback, rollback(releaseHealthFailed, true), false, fenced},
		{"rollback_wrong_executable_before_restart", releaseRollback, rollback(releaseHealthWrongExecutable, false), false, releaseRecoveryStep{releaseRollback, releaseRestartRollback, ""}},
		{"rollback_wrong_executable_after_restart", releaseRollback, rollback(releaseHealthWrongExecutable, true), false, fenced},
		{"rollback_restart_failed_with_pending_process", releaseRollback, releaseRecoveryObservation{Selector: releaseSelectorPrevious, Predecessor: verified, RestartFailed: true, Rollback: releaseHealthPending}, false, fenced},
		{"rollback_ready_without_hub", releaseRollback, rollback(releaseHealthLocal, true), false, releaseRecoveryStep{releaseRollbackLocal, releaseWait, "node.release.deferred"}},
		{"rollback_local_lost_selector", releaseRollbackLocal, target, false, fenced},
		{"rollback_local_unknown_process_at_deadline", releaseRollbackLocal, rollback(releaseHealthUnknown, true), true, releaseRecoveryStep{releaseRollbackLocal, releaseWait, ""}},
		{"rollback_local_healthy_after_deadline", releaseRollbackLocal, rollback(releaseHealthLocal, true), true, releaseRecoveryStep{releaseRollbackLocal, releaseWait, ""}},
		{"rollback_local_inactive_within_budget", releaseRollbackLocal, rollback(releaseHealthInactive, true), false, releaseRecoveryStep{releaseRollbackLocal, releaseWait, ""}},
		{"rollback_local_inactive_at_deadline", releaseRollbackLocal, rollback(releaseHealthInactive, true), true, fenced},
		{"rollback_local_hub_confirmed_after_deadline", releaseRollbackLocal, rollback(releaseHealthConfirmed, true), true, releaseRecoveryStep{releaseTerminal, releaseFinalize, "node.release.rolled_back"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			until := now.Add(time.Minute)
			if row.expired {
				until = now
			}
			if got := releaseRecoveryDecision(row.phase, row.proof, now, until, until); got != row.want {
				t.Fatalf("transition = %+v, want %+v", got, row.want)
			}
		})
	}
}

func TestReleaseSupervisorRetriesObservationErrorBeforeRestart(t *testing.T) {
	for _, target := range []bool{true, false} {
		t.Run(fmt.Sprintf("target=%t", target), func(t *testing.T) {
			store, intent := prepareReleaseSupervisorFixture(t)
			intent.TrialUntil, intent.RollbackUntil = store.now().Add(time.Minute), store.now().Add(time.Minute)
			intent.Phase = releaseRollback
			if target {
				intent.Phase = releaseTrial
				if err := store.switchReleaseSelector(t.Context(), intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
					t.Fatal(err)
				}
			}
			services := &releaseSupervisorTestServices{trial: releaseHealthPending, predecessor: releaseHealthPending,
				observeError: errors.New("manager observation unavailable")}
			s := releaseSupervisor{store: store, services: services}
			if wait, err := s.advance(t.Context(), &intent); !wait || err != nil || len(services.restarts) != 0 {
				t.Fatalf("failed observation requested restart: wait=%t restarts=%v err=%v", wait, services.restarts, err)
			}
			services.observeError = nil
			if wait, err := s.advance(t.Context(), &intent); wait || err != nil || !slices.Equal(services.restarts, []bool{target}) {
				t.Fatalf("confirmed pending process did not restart: wait=%t restarts=%v err=%v", wait, services.restarts, err)
			}
		})
	}
}

func TestReleaseRollbackRestartsWhileCandidateStillRunning(t *testing.T) {
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.RollbackUntil = releaseRollback, store.now().Add(time.Minute)
	target := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	intent.Services = []releaseServiceTarget{target}
	intent.Baseline = []releaseServiceProcess{{PID: 1, Generation: "original"}}
	oldRunning, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	var restarts int
	selector := filepath.Join(store.root, releaseHostSelector)
	services := enrolledReleaseServices{store: store, runner: func(_ context.Context, binary string, args ...string) ([]byte, error) {
		if binary == "/usr/sbin/lsof" {
			return []byte("n" + oldRunning + "\n"), nil
		}
		if args[1] == "restart" {
			restarts++
			return nil, nil
		}
		return []byte(releaseTestSystemdProperties(target.Name, selector, os.Getpid(), "")), nil
	}}
	s := releaseSupervisor{store: store, services: services}
	if wait, err := s.advance(t.Context(), &intent); wait || err != nil || restarts != 1 || intent.Phase != releaseRollback {
		t.Fatalf("running candidate prevented the predecessor restart: phase=%s restarts=%d wait=%t err=%v", intent.Phase, restarts, wait, err)
	}
	if _, err := s.advance(t.Context(), &intent); err != nil || restarts != 1 || intent.Phase != releaseRecoveryBlocked {
		t.Fatalf("persistent wrong executable was not fenced after restart: phase=%s restarts=%d err=%v", intent.Phase, restarts, err)
	}
}

func TestReleaseRollbackRetriesInconclusiveProcessIdentity(t *testing.T) {
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.RollbackUntil = releaseRollback, store.now().Add(time.Minute)
	intent.RestoreRestart = true
	target := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	intent.Services = []releaseServiceTarget{target}
	intent.Baseline = []releaseServiceProcess{{PID: 1, Generation: "original"}}
	selector := filepath.Join(store.root, releaseHostSelector)
	services := enrolledReleaseServices{store: store, runner: func(_ context.Context, binary string, _ ...string) ([]byte, error) {
		if binary == "/usr/sbin/lsof" {
			return nil, context.DeadlineExceeded
		}
		// This PID has no /proc entry on Linux, as when a process exits
		// before its manager's previously sampled PID can be inspected.
		return []byte(releaseTestSystemdProperties(target.Name, selector, 2147483647, "")), nil
	}}
	s := releaseSupervisor{store: store, services: services}
	if wait, err := s.advance(t.Context(), &intent); !wait || err != nil || intent.Phase != releaseRollback || len(intent.Events) != 0 {
		t.Fatalf("unavailable process identity fenced rollback: phase=%s events=%v wait=%t err=%v", intent.Phase, intent.Events, wait, err)
	}
}
