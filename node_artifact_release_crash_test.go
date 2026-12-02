package panewire

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/google/uuid"
)

// TestReleaseActivationDiesAtEveryOwnerBoundary kills the actual owner of an
// attempt at each durable boundary of the real handoff and proves the attempt
// converges to the old executable, the new one, or a fence that observes.
// Before the acknowledgement the owner is the daemon (its beginReleaseHandoff,
// its start of the supervisor); afterwards it is the supervisor (the
// superviseReleaseFromCLI of a process started with the inherited lock and
// acknowledgement descriptors). Only the service manager is a file-backed fake.
func TestReleaseActivationDiesAtEveryOwnerBoundary(t *testing.T) {
	for _, tc := range []struct {
		boundary string
		// failCandidate and local steer the shared fake managers.
		failCandidate, local bool
		// expired runs recovery after the saved deadline.
		expired bool
	}{
		{boundary: "prepared"},
		{boundary: "armed"},
		{boundary: "forward_switch"},
		{boundary: "trial"},
		{boundary: "trial_restart_intent", expired: true},
		{boundary: "trial_restart"},
		{boundary: "rollback", failCandidate: true},
		{boundary: "rollback_switch", failCandidate: true},
		{boundary: "rollback_restart_intent", failCandidate: true, expired: true},
		{boundary: "rollback_restart", failCandidate: true},
		{boundary: "rollback_local", failCandidate: true, local: true},
		{boundary: "terminal"},
	} {
		t.Run(tc.boundary, func(t *testing.T) {
			w := newReleaseHandoffWorld(t)
			services := releaseFileServices{root: w.root}
			services.save(releaseFileState{Target: releaseHealthStale, Predecessor: releaseHealthConfirmed,
				FailCandidate: tc.failCandidate, LocalOnly: tc.local})
			w.env = append(w.env, releaseWorldClockEnv+"=120")
			killed, output := w.runDaemon(t, tc.boundary)
			if killed != (tc.boundary == "prepared") {
				t.Fatalf("daemon killed=%t at %s\n%s", killed, tc.boundary, output)
			}
			eventually(t, 30*time.Second, "the owner to die and release the host lock", w.ownerGone)
			saved, err := w.store.hostIntent()
			if err != nil || saved == nil || (tc.boundary == "prepared") != (saved.Phase == releasePrepared) {
				t.Fatalf("durable intent after the kill: %+v %v", saved, err)
			}
			if tc.local {
				state := services.load(t)
				state.Predecessor = releaseHealthConfirmed
				services.save(state)
			}
			recover := func(timeout time.Duration, now time.Time) {
				t.Helper()
				ctx, cancel := context.WithTimeout(t.Context(), timeout)
				defer cancel()
				store := &releaseArtifactStore{root: w.root, now: func() time.Time { return now }, newAttempt: uuid.NewString}
				// A fence observes forever; the bounded context ends the pass.
				superviseReleaseFromCLI(ctx, store, "recover", nil, releaseSupervisorSeams{services: services})
			}
			now := time.Now()
			if tc.expired && saved.Phase.hasDeadline() {
				now = saved.Until.Add(time.Second)
			}
			recover(10*time.Second, now)
			final, err := w.store.hostIntent()
			if err != nil || final == nil {
				t.Fatalf("read final intent: %v", err)
			}
			if final.Phase == releaseRecoveryBlocked {
				// Decision pw-7870-split-at-grant, item 3: the fence leaves
				// when the old executable is shown healthy and confirmed.
				state := services.load(t)
				state.Predecessor = releaseHealthConfirmed
				services.save(state)
				recover(10*time.Second, now)
				if final, err = w.store.hostIntent(); err != nil || final == nil {
					t.Fatalf("read final intent: %v", err)
				}
			}
			if final.Phase != releaseTerminal {
				t.Fatalf("attempt did not converge: phase=%s events=%v", final.Phase, releaseEventKinds(final))
			}
			last := final.Events[len(final.Events)-1].Kind
			selector := w.store.selectorState(*final)
			switch last {
			case "node.release.installed":
				if selector != releaseSelectorTarget {
					t.Fatalf("installed with selector %v", selector)
				}
			case "node.release.deferred", "node.release.rolled_back":
				if selector != releaseSelectorPrevious {
					t.Fatalf("%s with selector %v", last, selector)
				}
			default:
				t.Fatalf("unexpected settlement %q in %v", last, releaseEventKinds(final))
			}
			if state := services.load(t); state.TrialRestarts > 1 || state.RollbackRestarts > 1 {
				t.Fatalf("an ambiguous restart was replayed: %+v", state)
			}
			if !w.ownerGone() {
				t.Fatal("a process still holds the host lock after settlement")
			}
		})
	}
}

// The daemon dies after it started the supervisor and before the
// acknowledgement. The supervisor inherited the host lock, so it keeps
// ownership and finishes the attempt without any recovery pass.
func TestReleaseSupervisorOutlivesTheDaemonKilledBeforeItsAcknowledgement(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	services := releaseFileServices{root: w.root}
	// Hold keeps the supervisor in its trial while the daemon is gone.
	services.save(releaseFileState{Target: releaseHealthStale, Predecessor: releaseHealthConfirmed, Hold: true})
	killed, output := w.runDaemon(t, "handoff_started")
	if !killed {
		t.Fatalf("daemon survived its kill point\n%s", output)
	}
	eventually(t, 15*time.Second, "the supervisor to take over and wait in its trial", func() bool {
		intent, err := w.store.hostIntent()
		return err == nil && intent != nil && intent.Phase == releaseTrial
	})
	if w.ownerGone() {
		t.Fatal("the host lock was released with the daemon: the supervisor did not inherit it")
	}
	state := services.load(t)
	state.Hold = false
	services.save(state)
	eventually(t, 30*time.Second, "the supervisor to settle the attempt alone", func() bool {
		intent, err := w.store.hostIntent()
		return err == nil && intent != nil && intent.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, w.store, releaseSelectorTarget, "node.release.trial_started", "node.release.installed")
	eventually(t, 5*time.Second, "the supervisor to exit", w.ownerGone)
}

// An attempt the daemon could not hand off is settled where it stands: with
// no supervisor binary the daemon still owns the lock and defers it sealed.
func TestReleaseHandoffWithoutASupervisorDefersSealed(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	if err := os.Remove(filepath.Join(w.root, "supervisor")); err != nil {
		t.Fatal(err)
	}
	killed, output := w.runDaemon(t, "")
	if killed {
		t.Fatalf("daemon killed\n%s", output)
	}
	got := checkReleaseSupervisorResult(t, w.store, releaseSelectorPrevious, "node.release.deferred")
	if got.Phase != releaseTerminal || !w.ownerGone() || !slices.Contains([]releaseActivationPhase{releaseTerminal}, got.Phase) {
		t.Fatalf("intent = %+v", got)
	}
}
