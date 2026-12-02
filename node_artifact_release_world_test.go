package panewire

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/fleet"
)

// releaseHandoffWorld is a node whose enrollment, evidence and supervisor
// wrapper are all on disk, so a child process can run the production daemon
// side (beginReleaseHandoff) and the production supervisor side
// (superviseReleaseFromCLI) exactly as a node would. Only the service
// manager is replaced, by a file-backed controller the children share.
type releaseHandoffWorld struct {
	store   *releaseArtifactStore
	intent  releaseHostIntent
	root    string
	profile string
	service releaseServiceTarget
	env     []string
}

const (
	releaseWorldRootEnv     = "PANEWIRE_TEST_RELEASE_WORLD"
	releaseWorldRoleEnv     = "PANEWIRE_TEST_RELEASE_ROLE"
	releaseWorldBoundaryEnv = "PANEWIRE_TEST_RELEASE_BOUNDARY"
	releaseWorldClockEnv    = "PANEWIRE_TEST_RELEASE_CLOCK"
	releaseWorldBinaryEnv   = "PANEWIRE_TEST_RELEASE_BINARY"
)

func newReleaseHandoffWorld(t *testing.T) *releaseHandoffWorld {
	t.Helper()
	store, intent := prepareReleaseStagedFixture(t)
	root := store.root
	store.now = time.Now
	machine := intent.Grant.Order.Machine
	inbox := filepath.Join(root, "inbox")
	service := releaseServiceTarget{
		Machine: machine, Manager: releaseSystemd, Scope: "user", Name: "fixture.service",
		Jobs: filepath.Join(inbox, "jobs"), Journal: filepath.Join(root, "spawn-inbox.sqlite3"),
		Socket: filepath.Join(root, "daemon.sock"),
	}
	if runtime.GOOS == "darwin" {
		service.Manager, service.Scope, service.Name = releaseLaunchd, "gui/501", "fixture"
	}
	wrapper := filepath.Join(root, "supervisor")
	const script = "#!/bin/sh\n" +
		"echo $$ > \"$" + releaseWorldRootEnv + "/supervisor.pid\"\n" +
		"exec env " + releaseWorldRoleEnv + "=supervisor \"$" + releaseWorldBinaryEnv + "\" -test.run='^TestReleaseHandoffChild$'\n"
	if err := os.WriteFile(wrapper, []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	config := nodeReleaseEnrollment{
		Accept: true, Store: root, Origin: "https://example.invalid", Supervisor: wrapper,
		Snapshot: filepath.Join(root, "snapshot"), CloseOpsProof: filepath.Join(root, "close-proof"),
		CompatibleTags: []string{intent.Grant.Incumbent}, Services: []releaseServiceTarget{service},
	}
	profile := filepath.Join(root, "profile.json")
	if err := writeArtifactRecord(profile, config); err != nil {
		t.Fatal(err)
	}
	// The evidence the final guard reads: aged snapshot, settled close-ops
	// proof, a readable spawn journal with nothing executing, a jobs
	// directory with no reviewer, and the close-ops drain marker.
	snapshotAt := time.Now().Add(-releaseSnapshotAgeMin)
	for path, record := range map[string]any{
		config.Snapshot:      releaseSnapshotProof{Machine: machine, At: snapshotAt},
		config.CloseOpsProof: releaseCloseProof{Machine: machine, Machines: machine, At: snapshotAt, Settled: true},
	} {
		if err := writeArtifactRecord(path, record); err != nil {
			t.Fatal(err)
		}
	}
	journal, err := openNodeSpawnJournal(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := journal.db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(service.Jobs, 0700); err != nil {
		t.Fatal(err)
	}
	if err := fleet.BeginCloseOpsDrain(t.Context(), service.Jobs); err != nil {
		t.Fatal(err)
	}
	intent.Services = config.Services
	intent.Baseline = []releaseServiceProcess{{PID: 1, Generation: "old", Ready: true}}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	w := &releaseHandoffWorld{store: store, intent: intent, root: root, profile: profile, service: service}
	w.env = []string{
		nodeReleaseConfigEnv + "=" + profile, hubReleaseConfigEnv + "=",
		releaseWorldRootEnv + "=" + root, releaseWorldBinaryEnv + "=" + os.Args[0],
	}
	t.Cleanup(w.killSupervisor)
	return w
}

// killSupervisor ends a supervisor a test left running, by the PID its wrapper
// recorded.
func (w *releaseHandoffWorld) killSupervisor() {
	if raw, err := os.ReadFile(filepath.Join(w.root, "supervisor.pid")); err == nil {
		if pid, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil && pid > 0 {
			_ = syscall.Kill(pid, syscall.SIGKILL)
		}
	}
}

// ownerGone reports whether nothing holds the host lock any more: the
// daemon and every supervisor that inherited the descriptor have died.
func (w *releaseHandoffWorld) ownerGone() bool {
	_, unlock, err := tryArtifactStoreLock(filepath.Join(w.store.releaseDir(), releaseHostLockFile))
	if err != nil {
		return false
	}
	unlock()
	return true
}

// runDaemon runs the production daemon side in a child process and waits for
// it. A boundary name makes the child SIGKILL itself there.
func (w *releaseHandoffWorld) runDaemon(t *testing.T, boundary string) (killed bool, output []byte) {
	t.Helper()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseHandoffChild$")
	child.Env = append(child.Environ(), w.env...)
	child.Env = append(child.Env, releaseWorldRoleEnv+"=daemon", releaseWorldBoundaryEnv+"="+boundary)
	output, err := child.CombinedOutput()
	if exit, ok := err.(*exec.ExitError); ok {
		if status, ok := exit.Sys().(syscall.WaitStatus); ok && status.Signaled() && status.Signal() == syscall.SIGKILL {
			return true, output
		}
	}
	if err != nil {
		t.Fatalf("daemon child failed: %v\n%s", err, output)
	}
	return false, output
}

// releaseFileState is the shared, file-backed stand-in for the managers.
type releaseFileState struct {
	Target, Predecessor releaseHealth
	TrialRestarts       int
	RollbackRestarts    int
	// FailCandidate keeps the candidate from ever becoming healthy.
	FailCandidate bool
	// LocalOnly leaves the restored predecessor locally healthy until the
	// hub's confirmation is simulated.
	LocalOnly bool
	// Hold makes every observation Unproven.
	Hold bool
}

type releaseFileServices struct{ root string }

const releaseFileStateName = "fixture-manager.json"

func (s releaseFileServices) load(t testing.TB) releaseFileState {
	if t != nil {
		t.Helper()
	}
	state := releaseFileState{Target: releaseHealthStale, Predecessor: releaseHealthConfirmed}
	root, err := os.OpenRoot(s.root)
	if err != nil {
		panic(err)
	}
	defer root.Close()
	if _, err := readPrivateReleaseRecord(root, releaseFileStateName, releaseConfigLimit, &state); err != nil {
		panic(err)
	}
	return state
}

func (s releaseFileServices) save(state releaseFileState) {
	if err := writeArtifactRecord(filepath.Join(s.root, releaseFileStateName), state); err != nil {
		panic(err)
	}
}

func (s releaseFileServices) Observe(_ context.Context, _ releaseHostIntent, target bool) releaseHealth {
	state := s.load(nil)
	switch {
	case state.Hold:
		return releaseHealthUnproven
	case target:
		return state.Target
	}
	return state.Predecessor
}

func (s releaseFileServices) Restart(_ context.Context, intent releaseHostIntent) {
	state := s.load(nil)
	if intent.Phase == releaseTrial {
		state.TrialRestarts++
		state.Predecessor, state.Target = releaseHealthStale, releaseHealthStale
		if !state.FailCandidate {
			state.Target = releaseHealthConfirmed
		}
	} else {
		state.RollbackRestarts++
		state.Target, state.Predecessor = releaseHealthStale, releaseHealthConfirmed
		if state.LocalOnly {
			state.Predecessor = releaseHealthLocal
		}
	}
	s.save(state)
}

// TestReleaseHandoffChild is the child-process body for the daemon and the
// supervisor of a releaseHandoffWorld. The daemon runs the production
// beginReleaseHandoff; the wrapper the daemon starts re-enters here as the
// supervisor and runs the production superviseReleaseFromCLI on the
// inherited lock and acknowledgement descriptors.
func TestReleaseHandoffChild(t *testing.T) {
	role, root := os.Getenv(releaseWorldRoleEnv), os.Getenv(releaseWorldRootEnv)
	if role == "" {
		t.Skip("release handoff child runs only under a parent test")
	}
	boundary := os.Getenv(releaseWorldBoundaryEnv)
	killAt := func(point string) {
		if point == boundary {
			_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
			select {}
		}
	}
	now := time.Now
	if factor, err := strconv.Atoi(os.Getenv(releaseWorldClockEnv)); err == nil && factor > 1 {
		// Deadlines are minutes long; the accelerated clock makes the
		// trial and rollback budgets elapse in seconds without a test seam
		// in the production code.
		start := time.Now()
		now = func() time.Time { return start.Add(time.Since(start) * time.Duration(factor)) }
	}
	store := &releaseArtifactStore{root: root, now: now, newAttempt: uuid.NewString}
	switch role {
	case "daemon":
		intent, err := store.hostIntent()
		if err != nil || intent == nil {
			t.Fatalf("read staged intent: %v %+v", err, intent)
		}
		client := &HubClient{machineID: intent.Grant.Order.Machine, version: intent.Grant.Incumbent,
			jobsInboxRoot: filepath.Join(root, "inbox"), spawnJournalDir: root}
		ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
		defer cancel()
		result, handled := client.beginReleaseHandoff(ctx, store, *intent, killAt)
		t.Logf("handled=%t state=%s event=%s sealed=%t", handled, result.State, result.Receipt.Event, result.Receipt.Sealed)
	case "supervisor":
		ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
		defer cancel()
		seams := releaseSupervisorSeams{services: releaseFileServices{root: root}, boundary: func(point string) error {
			killAt(point)
			return nil
		}}
		if code := superviseReleaseFromCLI(ctx, store, "handoff", os.Stdin, seams); code != ExitOK {
			t.Fatalf("supervisor exited with %d", code)
		}
	default:
		releaseLockChild(t, role, root)
	}
}
