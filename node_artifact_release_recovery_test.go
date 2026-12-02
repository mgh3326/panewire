package panewire

import (
	"fmt"
	"testing"
	"time"
)

// The recovery table is tested by enumerating its whole input product, not by
// example rows. Every property below is stated independently of the table's
// code, in terms of the two rules in node_artifact_release_recovery.go.

var (
	releaseTestPhases = []releaseActivationPhase{
		releaseStaged, releasePrepared, releaseArmed, releaseTrial, releaseRollback,
		releaseRollbackLocal, releaseTerminal, releaseRecoveryBlocked,
	}
	releaseTestSelectors = []releaseSelectorState{
		releaseSelectorUnreadable, releaseSelectorPrevious, releaseSelectorTarget, releaseSelectorUnknown,
	}
	releaseTestProofs = []releaseExecutableProof{releaseExecutableUnreadable, releaseExecutableInvalid, releaseExecutableVerified}
	releaseTestHealth = []releaseHealth{releaseHealthUnproven, releaseHealthStale, releaseHealthLocal, releaseHealthConfirmed}
)

// forEveryReleaseRecoveryInput calls visit for the full product of phase,
// selector, predecessor proof, health, arm and restart journal, at a time
// before, exactly at and long after the saved deadline, and with no saved
// deadline at all.
func forEveryReleaseRecoveryInput(visit func(releaseRecoveryInput)) {
	until := time.Date(2026, 12, 1, 12, 3, 0, 0, time.UTC)
	for _, phase := range releaseTestPhases {
		for _, now := range []time.Time{until.Add(-time.Second), until, until.Add(48 * time.Hour)} {
			for _, deadline := range []time.Time{until, {}} {
				for _, selector := range releaseTestSelectors {
					for _, proof := range releaseTestProofs {
						for _, health := range releaseTestHealth {
							for _, armable := range []bool{false, true} {
								for _, restarted := range []bool{false, true} {
									for _, untried := range []bool{false, true} {
										visit(releaseRecoveryInput{
											Phase: phase, Now: now, Until: deadline, Selector: selector, Predecessor: proof,
											Health: health, Armable: armable, Restarted: restarted, Untried: untried,
										})
									}
								}
							}
						}
					}
				}
			}
		}
	}
}

func describeReleaseInput(in releaseRecoveryInput) string {
	return fmt.Sprintf("phase=%s selector=%v predecessor=%v health=%v armable=%t restarted=%t untried=%t at=%s until=%s",
		in.Phase, in.Selector, in.Predecessor, in.Health, in.Armable, in.Restarted, in.Untried, in.Now.Format(time.TimeOnly), in.Until.Format(time.TimeOnly))
}

// A readable selector the phase does not allow, an invalid predecessor in a
// phase that needs a rollback, and a deadline phase without a saved deadline
// are the only structural cases. Health is never structural.
func releaseStructuralCase(in releaseRecoveryInput) bool {
	deadlinePhase := map[releaseActivationPhase]bool{
		releasePrepared: true, releaseArmed: true, releaseTrial: true, releaseRollback: true, releaseRollbackLocal: true,
	}[in.Phase]
	allowed := map[releaseActivationPhase][]releaseSelectorState{
		releasePrepared:      {releaseSelectorPrevious},
		releaseArmed:         {releaseSelectorPrevious, releaseSelectorTarget},
		releaseTrial:         {releaseSelectorTarget},
		releaseRollback:      {releaseSelectorPrevious, releaseSelectorTarget},
		releaseRollbackLocal: {releaseSelectorPrevious},
	}[in.Phase]
	unexpected := in.Selector != releaseSelectorUnreadable
	for _, selector := range allowed {
		unexpected = unexpected && in.Selector != selector
	}
	needsRollback := in.Phase == releaseTrial || in.Phase == releaseRollback || in.Phase == releaseRollbackLocal
	return deadlinePhase && (in.Until.IsZero() || unexpected || needsRollback && in.Predecessor == releaseExecutableInvalid)
}

func TestReleaseRecoveryTableIsTotalAndStaysOnItsGraph(t *testing.T) {
	next := map[releaseActivationPhase][]releaseActivationPhase{
		releaseStaged:          {releaseStaged},
		releasePrepared:        {releasePrepared, releaseArmed, releaseTerminal, releaseRecoveryBlocked},
		releaseArmed:           {releaseArmed, releaseTrial, releaseTerminal, releaseRecoveryBlocked},
		releaseTrial:           {releaseTrial, releaseRollback, releaseTerminal, releaseRecoveryBlocked},
		releaseRollback:        {releaseRollback, releaseRollbackLocal, releaseTerminal, releaseRecoveryBlocked},
		releaseRollbackLocal:   {releaseRollbackLocal, releaseTerminal, releaseRecoveryBlocked},
		releaseRecoveryBlocked: {releaseRecoveryBlocked, releaseTerminal},
		releaseTerminal:        {releaseTerminal},
	}
	events := map[string]releaseActivationPhase{
		"": "", "node.release.deferred": "", "node.release.trial_started": releaseTrial,
		"node.release.rollback_started": releaseRollback, "node.release.installed": releaseTerminal,
		"node.release.rolled_back": releaseTerminal, "node.release.recovery_blocked": releaseRecoveryBlocked,
	}
	seen := map[releaseRecoveryAction]bool{}
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		step := releaseRecoveryDecision(in)
		seen[step.Action] = true
		if !slicesContainsPhase(next[in.Phase], step.Phase) {
			t.Fatalf("%s leaves the phase graph: %+v", describeReleaseInput(in), step)
		}
		want, known := events[step.Event]
		if !known || want != "" && want != step.Phase {
			t.Fatalf("%s: event %q does not belong to phase %s", describeReleaseInput(in), step.Event, step.Phase)
		}
		// An event is recorded exactly when the phase changes, except the
		// deferral that closes a prepared or armed attempt.
		if step.Phase != in.Phase && step.Event == "" && step.Action != releaseSwitch {
			t.Fatalf("%s: phase changed without a recorded event: %+v", describeReleaseInput(in), step)
		}
	})
	for _, action := range []releaseRecoveryAction{
		releaseWait, releaseHold, releaseStop, releaseCancel, releaseSwitch, releaseAdvance, releaseRestartTrial,
		releaseRestore, releaseRestartRollback, releaseFinalize, releaseFence,
	} {
		if !seen[action] {
			t.Errorf("action %d is unreachable: the table has dead cells or the product misses a case", action)
		}
	}
}

func slicesContainsPhase(set []releaseActivationPhase, phase releaseActivationPhase) bool {
	for _, p := range set {
		if p == phase {
			return true
		}
	}
	return false
}

// Rule 1: no cell waits at or after its phase deadline, except rollback_local
// with proven local health, which waits for the hub's confirmation.
func TestReleaseRecoveryTableNeverWaitsPastItsDeadline(t *testing.T) {
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		step := releaseRecoveryDecision(in)
		deadlinePhase := in.Phase.hasDeadline()
		if !deadlinePhase || in.Until.IsZero() || in.Now.Before(in.Until) || step.Action != releaseWait {
			return
		}
		if in.Phase != releaseRollbackLocal || in.Health != releaseHealthLocal {
			t.Fatalf("%s waits past its deadline: %+v", describeReleaseInput(in), step)
		}
	})
}

// Rule 2: nothing fences before the deadline except the three structural
// cases; health alone never does. A fence at or after the deadline needs no
// excuse, and a structural case always fences.
func TestReleaseRecoveryTableFencesEarlyOnlyOnStructuralEvidence(t *testing.T) {
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		step := releaseRecoveryDecision(in)
		fenced := step.Action == releaseFence
		if fenced != (step.Phase == releaseRecoveryBlocked && in.Phase != releaseRecoveryBlocked) {
			t.Fatalf("%s: fence action and fence phase disagree: %+v", describeReleaseInput(in), step)
		}
		early := !in.Until.IsZero() && in.Now.Before(in.Until)
		if fenced && early && !releaseStructuralCase(in) {
			t.Fatalf("%s fences on non-structural evidence before its deadline: %+v", describeReleaseInput(in), step)
		}
		if !fenced && releaseStructuralCase(in) {
			// Proof beats a structural-looking cell only where the phase has
			// already settled the attempt without the predecessor.
			if step.Action != releaseCancel && step.Action != releaseFinalize && step.Action != releaseAdvance {
				t.Fatalf("%s is structural but did not fence: %+v", describeReleaseInput(in), step)
			}
		}
	})
}

// A restart needs its journaled checkpoint, so it is offered at most once per
// phase: only while the journal says no restart ran, only on settled evidence
// of a stale roster, only before the deadline, and only with the selector the
// restart is meant to serve.
func TestReleaseRecoveryTableOffersRestartOnlyOnceAndOnStaleEvidence(t *testing.T) {
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		step := releaseRecoveryDecision(in)
		expired := !in.Until.IsZero() && !in.Now.Before(in.Until)
		switch step.Action {
		case releaseRestartTrial, releaseRestartRollback:
			wantSelector, wantPhase := releaseSelectorPrevious, in.Phase == releaseRollback || in.Phase == releaseRollbackLocal
			if step.Action == releaseRestartTrial {
				wantSelector, wantPhase = releaseSelectorTarget, in.Phase == releaseTrial
			}
			if in.Restarted || in.Health != releaseHealthStale || expired || in.Selector != wantSelector || !wantPhase {
				t.Fatalf("%s offers a restart it should not: %+v", describeReleaseInput(in), step)
			}
		}
	})
}

// A terminal or fenced attempt writes no selector and restarts no service.
func TestReleaseRecoveryTableMutatesNothingFromTerminalOrFence(t *testing.T) {
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		if in.Phase != releaseTerminal && in.Phase != releaseRecoveryBlocked && in.Phase != releaseStaged {
			return
		}
		switch step := releaseRecoveryDecision(in); step.Action {
		case releaseStop, releaseHold, releaseFinalize:
		default:
			t.Fatalf("%s mutates: %+v", describeReleaseInput(in), step)
		}
	})
}

// Each action is reachable only on its proof: arming needs a live, eligible
// handoff with a verified predecessor inside the deadline; finalizing needs
// hub-confirmed health on the selector it reports; cancelling needs the
// selector proven old; a restore needs a verified predecessor to restore.
func TestReleaseRecoveryTableActsOnlyOnItsProof(t *testing.T) {
	forEveryReleaseRecoveryInput(func(in releaseRecoveryInput) {
		step := releaseRecoveryDecision(in)
		expired := !in.Until.IsZero() && !in.Now.Before(in.Until)
		fail := func(why string) {
			t.Helper()
			t.Fatalf("%s: %s: %+v", describeReleaseInput(in), why, step)
		}
		switch step.Action {
		case releaseSwitch:
			if in.Phase != releasePrepared || !in.Armable || expired || in.Selector != releaseSelectorPrevious || in.Predecessor != releaseExecutableVerified {
				fail("arms without its proof")
			}
		case releaseCancel:
			if in.Phase != releasePrepared && in.Phase != releaseArmed || in.Selector != releaseSelectorPrevious {
				fail("cancels without the selector proven old")
			}
		case releaseFinalize:
			if step.Event == "node.release.deferred" {
				// A fence that came before any trial leaves on proof that
				// the selector is old: nothing was ever changed.
				if in.Phase != releaseRecoveryBlocked || !in.Untried || in.Selector != releaseSelectorPrevious {
					fail("defers a fence without proof that nothing changed")
				}
				return
			}
			if in.Health != releaseHealthConfirmed {
				fail("finalizes without hub-confirmed health")
			}
			rolledBack := step.Event == "node.release.rolled_back"
			if rolledBack != (in.Selector == releaseSelectorPrevious) || !rolledBack && in.Selector != releaseSelectorTarget {
				fail("reports an outcome the selector does not show")
			}
			if in.Phase == releaseRecoveryBlocked && step.Phase != releaseTerminal {
				fail("a fence that finalizes must settle")
			}
		case releaseRestore:
			if in.Phase != releaseTrial && in.Phase != releaseRollback || !in.Selector.allowedIn(in.Phase) && in.Selector != releaseSelectorUnreadable {
				fail("restores from the wrong phase or selector")
			}
			if in.Phase == releaseRollback && in.Predecessor != releaseExecutableVerified {
				fail("restores an unverified predecessor")
			}
		case releaseAdvance:
			if in.Phase == releaseArmed && in.Selector != releaseSelectorTarget ||
				in.Phase == releaseRollback && in.Health != releaseHealthLocal {
				fail("advances without proof")
			}
		}
	})
}
