package panewire

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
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

// The isolated service-manager fixtures create uniquely named units or labels
// in the CI runner's own manager, run the production watcher against them,
// and remove them on cleanup. They never touch a panewired unit.

func TestReleaseSystemdServiceFixture(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("systemd fixture runs in Ubuntu CI")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("isolated systemd units are created only in GitHub Actions")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	if err := exec.CommandContext(ctx, "/usr/bin/systemctl", "--user", "show", "--property=Version").Run(); err != nil {
		t.Skipf("Ubuntu runner has no reachable systemd user manager: %v", err)
	}
	testReleaseServiceManagerCases(t, releaseSystemd, "user")
}

func TestReleaseLaunchdServiceFixture(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("launchd fixture runs in deploy.yml macOS shards")
	}
	if os.Getenv("GITHUB_ACTIONS") != "true" {
		t.Skip("isolated launchd labels are created only in GitHub Actions")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	domain := fmt.Sprintf("gui/%d", os.Getuid())
	if err := exec.CommandContext(ctx, "/bin/launchctl", "print", domain).Run(); err != nil {
		t.Skipf("macOS runner has no reachable launchd GUI domain for its user: %v", err)
	}
	testReleaseServiceManagerCases(t, releaseLaunchd, domain)
}

// releaseManagerFixture selects one boot-recovery scenario. Every scenario
// stops the whole roster first and proves the watcher survives it.
type releaseManagerFixture struct {
	units int
	// trial is how long the saved trial deadline has left; zero is expired.
	trial time.Duration
	// dependent makes the second unit PartOf the first (systemd only).
	dependent bool
	// removed deletes the last unit after the switch, before the watcher
	// resumes the attempt.
	removed bool
}

func testReleaseServiceManagerCases(t *testing.T, manager releaseServiceManager, scope string) {
	t.Run("expired_boot", func(t *testing.T) { testReleaseServiceManager(t, manager, scope, releaseManagerFixture{units: 2}) })
	t.Run("candidate_exit", func(t *testing.T) {
		testReleaseServiceManager(t, manager, scope, releaseManagerFixture{units: 2, trial: 35 * time.Second})
	})
	t.Run("eight_units_inside_the_budget", func(t *testing.T) {
		testReleaseServiceManager(t, manager, scope, releaseManagerFixture{units: releaseMaxServices})
	})
	t.Run("unit_removed_after_the_switch", func(t *testing.T) {
		testReleaseServiceManager(t, manager, scope, releaseManagerFixture{units: 2, removed: true})
	})
	if manager == releaseSystemd {
		t.Run("dependent_pair", func(t *testing.T) {
			testReleaseServiceManager(t, manager, scope, releaseManagerFixture{units: 2, dependent: true})
		})
	}
}

func testReleaseServiceManager(t *testing.T, manager releaseServiceManager, scope string, fixture releaseManagerFixture) {
	t.Helper()
	store, root := releaseArtifactTestStore(t)
	store.now = time.Now
	old := filepath.Join(root, "incumbent")
	buildReleaseManagerFixture(t, old, "v1.2.2")
	selector := filepath.Join(root, releaseHostSelector)
	if err := os.Symlink("incumbent", selector); err != nil {
		t.Fatal(err)
	}
	var targets []releaseServiceTarget
	sockets, err := os.MkdirTemp("", "pw-release-sock-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockets) })
	for i := range fixture.units {
		name := "panewire-release-fixture-" + uuid.NewString()
		if manager == releaseSystemd {
			name += ".service"
		}
		target := releaseServiceTarget{Manager: manager, Scope: scope, Name: name, Machine: fmt.Sprintf("fixture-%d", i),
			Socket: filepath.Join(sockets, strconv.Itoa(i))}
		target.Jobs = t.TempDir()
		target.Journal = filepath.Join(target.Jobs, "spawn-inbox.sqlite3")
		if err := fleet.BeginCloseOpsDrain(t.Context(), target.Jobs); err != nil {
			t.Fatal(err)
		}
		watcher := filepath.Join(root, fmt.Sprintf("watcher-%d.pid", i))
		t.Cleanup(func() {
			if raw, err := os.ReadFile(watcher); err == nil {
				if pid, err := strconv.Atoi(string(raw)); err == nil && pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGTERM)
				}
			}
		})
		var partOf string
		if fixture.dependent && i == 1 {
			partOf = targets[0].Name
		}
		startReleaseManagerFixture(t, target, selector, watcher, partOf)
		targets = append(targets, target)
	}
	baselineOf := func() []releaseServiceProcess {
		var baseline []releaseServiceProcess
		eventually(t, 40*time.Second, "every managed fixture process ready", func() bool {
			var err error
			baseline, err = releaseServiceBaseline(t.Context(), targets, selector)
			return err == nil
		})
		return baseline
	}
	baseline := baselineOf()

	candidatePath := filepath.Join(t.TempDir(), "candidate")
	buildReleaseManagerFixture(t, candidatePath, releaseArtifactTestTag)
	body, err := os.ReadFile(candidatePath)
	if err != nil {
		t.Fatal(err)
	}
	origin := newReleaseArtifactTestFixture(t, releaseArtifactTestTag, body)
	candidate, err := store.stageReleaseCandidate(t.Context(), origin.request())
	if err != nil {
		t.Fatal(err)
	}
	previous, err := store.stageReleasePredecessor(t.Context(), old)
	if err != nil {
		t.Fatal(err)
	}
	p := testReleaseActivationPermit(targets[0].Machine, "fixture-attempt")
	p.Order.Release, p.Order.Platform, p.Order.Digest, p.Incumbent = candidate.Tag, candidate.Platform, candidate.Digest, "v1.2.2"
	intent := releaseHostIntent{
		Grant: p, Phase: releasePrepared, PreviousLink: "incumbent", PreviousTag: p.Incumbent,
		Candidate: candidate, Predecessor: previous, Services: targets, Baseline: baseline,
		Until: time.Now().Add(releaseSupervisorPrepareBudget),
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	profile := filepath.Join(root, "profile.json")
	if err := writeArtifactRecord(profile, nodeReleaseEnrollment{Store: root, Services: targets}); err != nil {
		t.Fatal(err)
	}

	// A resumed prepared attempt has no live handoff: the watcher proves the
	// selector old and defers it.
	first := startReleaseFixtureWatcher(t, profile)
	eventually(t, 15*time.Second, "production watcher recovered the old selector", func() bool {
		current, err := store.hostIntent()
		return err == nil && current != nil && current.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")

	// The watcher is outside every managed service: stopping all of them
	// must not stop it, and a stopped unit with Restart=no stays stopped.
	for _, target := range targets {
		stopReleaseFixtureService(t, target)
	}
	eventually(t, 30*time.Second, "entire managed roster stopped", func() bool {
		for _, target := range targets {
			service := releaseManagedService{target: target, selector: selector, run: runReleaseManager}
			process, err := service.process(t.Context())
			if err != nil || process.PID != 0 {
				return false
			}
		}
		return true
	})
	select {
	case <-first.done:
		t.Fatal("production watcher exited while stopping the managed roster")
	default:
		if err := first.cmd.Process.Signal(syscall.Signal(0)); err != nil {
			t.Fatalf("production watcher did not survive the full roster stop: %v", err)
		}
	}
	first.stop(t)

	if fixture.dependent {
		// Both units must already be active when restart of the first unit
		// propagates through PartOf to the second unit.
		args := []string{"--user", "start", "--"}
		for _, target := range targets {
			args = append(args, target.Name)
		}
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		out, err := exec.CommandContext(ctx, "/usr/bin/systemctl", args...).CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("start isolated dependent services: %v %s", err, out)
		}
		baseline = baselineOf()
		intent.Baseline = baseline
	}

	// Boot after the forward rename and the loss of its supervisor: the
	// attempt is in trial with the target selected, and its saved deadline
	// has either passed or has fixture.trial left.
	until := time.Now().Add(-time.Minute)
	if fixture.trial > 0 {
		until = time.Now().Add(fixture.trial)
	}
	intent.Phase, intent.Events, intent.Until = releaseTrial, nil, until
	if fixture.removed {
		// The last unit disappears after the selector was restored. Its
		// absence is unproven health: nothing is restarted, and the saved
		// rollback deadline ends the attempt in a fence that observes.
		intent.Phase, intent.Until = releaseRollback, time.Now().Add(30*time.Second)
		intent.Events = []releaseActivationEvent{
			{Kind: "node.release.trial_started", At: time.Now()}, {Kind: "node.release.rollback_started", At: time.Now()},
		}
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	if !fixture.removed {
		if err := store.switchReleaseSelector(t.Context(), intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
			t.Fatal(err)
		}
	}
	if fixture.removed {
		removeReleaseFixtureService(t, targets[len(targets)-1])
	}
	started := time.Now()
	second := startReleaseFixtureWatcher(t, profile)
	if second.cmd.Process.Pid == first.cmd.Process.Pid {
		t.Fatal("boot recovery reused the stopped watcher process")
	}
	if fixture.removed {
		testReleaseRemovedUnitFence(t, store, intent, targets, selector, root)
		return
	}
	eventually(t, releaseSupervisorTrialBudget+releaseSupervisorRollbackBudget, "healthy local predecessor after boot recovery", func() bool {
		proof := store.readReleaseHealth(releaseHealthFile)
		return proof != nil && proof.Grant == p && proof.Version == p.Incumbent
	})
	if elapsed := time.Since(started); elapsed > fixture.trial+releaseSupervisorRollbackBudget {
		t.Fatalf("rollback of %d units took %v, past the rollback budget", fixture.units, elapsed)
	}
	proof := store.readReleaseHealth(releaseHealthFile)
	if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseConfirmFile), *proof); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, "authenticated rollback confirmation", func() bool {
		current, err := store.hostIntent()
		return err == nil && current != nil && current.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.rollback_started", "node.release.deferred", "node.release.rolled_back")
	for i, target := range targets {
		service := releaseManagedService{target: target, selector: selector, run: runReleaseManager}
		current, err := service.process(t.Context())
		matches, identityErr := releaseProcessMatches(t.Context(), service, current.PID, old)
		if err != nil || identityErr != nil || current.PID == baseline[i].PID || !matches {
			t.Fatalf("fixture %s did not select a new healthy predecessor: %+v %v %v", target.Name, current, err, identityErr)
		}
		raw, err := os.ReadFile(filepath.Join(root, fmt.Sprintf("watcher-%d.pid", i)))
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(string(raw))
		if err != nil || pid <= 0 || syscall.Kill(pid, 0) != nil {
			t.Fatalf("watcher for %s did not survive unit restart: %q %v", target.Name, raw, err)
		}
		marker := filepath.Join(root, fmt.Sprintf("watcher-%d.pid.candidate", i))
		if fixture.trial > 0 {
			checkReleaseCandidateMarker(t, marker, filepath.Join(root, store.targetReleaseLink(intent)))
		} else if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expired boot attempted candidate for %s: %v", target.Name, err)
		}
	}
}

// testReleaseRemovedUnitFence resumes a rollback whose last unit was removed.
// The roster is unproven, so nothing is restarted, and the saved deadline
// fences the attempt; once the unit is back and the roster is healthy and
// confirmed, the fence settles the attempt.
func testReleaseRemovedUnitFence(t *testing.T, store *releaseArtifactStore, intent releaseHostIntent, targets []releaseServiceTarget, selector, root string) {
	t.Helper()
	removed := targets[len(targets)-1]
	eventually(t, 90*time.Second, "fence at the saved rollback deadline", func() bool {
		current, err := store.hostIntent()
		return err == nil && current != nil && current.Phase == releaseRecoveryBlocked
	})
	for _, target := range targets[:len(targets)-1] {
		service := releaseManagedService{target: target, selector: selector, run: runReleaseManager}
		if process, err := service.process(t.Context()); err != nil || process.PID != 0 {
			t.Fatalf("a unit restarted while the roster was unproven: %+v %v", process, err)
		}
	}
	// The operator restores the unit and starts the roster.
	startReleaseManagerFixture(t, removed, selector, filepath.Join(root, "watcher-restored.pid"), "")
	for _, target := range targets[:len(targets)-1] {
		startReleaseFixtureService(t, target)
	}
	eventually(t, 60*time.Second, "healthy predecessor under the fence", func() bool {
		proof := store.readReleaseHealth(releaseHealthFile)
		return proof != nil && proof.Grant == intent.Grant && proof.Version == intent.PreviousTag
	})
	proof := store.readReleaseHealth(releaseHealthFile)
	if err := writeArtifactRecord(filepath.Join(store.releaseDir(), releaseConfirmFile), *proof); err != nil {
		t.Fatal(err)
	}
	eventually(t, 30*time.Second, "fence settled on proof", func() bool {
		current, err := store.hostIntent()
		return err == nil && current != nil && current.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.recovery_blocked", "node.release.rolled_back")
}

func checkReleaseCandidateMarker(t *testing.T, marker, executable string) {
	t.Helper()
	body, err := os.ReadFile(marker)
	if err != nil {
		t.Fatal(err)
	}
	tag, path, ok := strings.Cut(strings.TrimSuffix(string(body), "\n"), "\n")
	actual, actualErr := os.Stat(path)
	expected, expectedErr := os.Stat(executable)
	if !ok || tag != releaseArtifactTestTag || actualErr != nil || expectedErr != nil || !os.SameFile(actual, expected) {
		t.Fatalf("candidate invocation marker %q does not identify %s: %v %v", body, executable, actualErr, expectedErr)
	}
}

func TestReleaseFixtureCandidateRecordsIdentityBeforeExit(t *testing.T) {
	root := t.TempDir()
	candidate := filepath.Join(root, "candidate")
	buildReleaseManagerFixture(t, candidate, releaseArtifactTestTag)
	watcher := filepath.Join(root, "watcher.pid")
	cmd := exec.CommandContext(t.Context(), candidate, "daemon", watcher, filepath.Join(root, "socket"))
	var exit *exec.ExitError
	if err := cmd.Run(); !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("trial fixture exit = %v, want status 1", err)
	}
	checkReleaseCandidateMarker(t, watcher+".candidate", candidate)
}

func buildReleaseManagerFixture(t *testing.T, path, version string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "build", "-ldflags", "-X main.version="+version, "-o", path, "./testdata/release_service_fixture")
	cmd.Env = append(cmd.Environ(), "GOPROXY=off", "GOSUMDB=off", "GOTOOLCHAIN=local", "GOMAXPROCS=4")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build isolated fixture: %v %s", err, out)
	}
}

func startReleaseManagerFixture(t *testing.T, target releaseServiceTarget, selector, watcher, partOf string) {
	t.Helper()
	run := func(binary string, args ...string) {
		t.Helper()
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		if out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput(); err != nil {
			t.Fatalf("start isolated service %s: %v %s", target.Name, err, out)
		}
	}
	cleanup := func(binary string, args ...string) {
		ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), 10*time.Second)
		defer cancel()
		_ = exec.CommandContext(ctx, binary, args...).Run()
	}
	path := filepath.Join(t.TempDir(), target.Name)
	if target.Manager == releaseSystemd {
		unit := "[Service]\nExecStart=" + selector + " daemon " + watcher + " " + target.Socket + "\nRestart=no\nKillMode=process\nOOMPolicy=continue\nTimeoutStopSec=60s\n"
		if partOf != "" {
			unit = "[Unit]\nPartOf=" + partOf + "\n" + unit
		}
		if err := os.WriteFile(path, []byte(unit), 0600); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { cleanup("/usr/bin/systemctl", "--user", "disable", "--now", target.Name) })
		run("/usr/bin/systemctl", "--user", "link", path)
		run("/usr/bin/systemctl", "--user", "start", target.Name)
		return
	}
	escape := func(s string) string {
		var out strings.Builder
		_ = xml.EscapeText(&out, []byte(s))
		return out.String()
	}
	path += ".plist"
	unit := `<?xml version="1.0" encoding="UTF-8"?>
<plist version="1.0"><dict>
<key>Label</key><string>` + escape(target.Name) + `</string>
<key>Program</key><string>` + escape(selector) + `</string>
<key>ProgramArguments</key><array><string>` + escape(selector) + `</string><string>daemon</string><string>` + escape(watcher) + `</string><string>` + escape(target.Socket) + `</string></array>
<key>AbandonProcessGroup</key><true/>
<key>RunAtLoad</key><true/>
<key>KeepAlive</key><false/>
<key>ExitTimeOut</key><integer>60</integer>
</dict></plist>`
	if err := os.WriteFile(path, []byte(unit), 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanup("/bin/launchctl", "bootout", target.Scope+"/"+target.Name) })
	run("/bin/launchctl", "bootstrap", target.Scope, path)
}

// removeReleaseFixtureService deletes the unit or label outright. The roster
// is already stopped, so the systemd unit is only unlinked: with --now the
// manager would try to stop a unit that the unlink already unloaded and exit 5.
func removeReleaseFixtureService(t *testing.T, target releaseServiceTarget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	binary, args := "/bin/launchctl", []string{"bootout", target.Scope + "/" + target.Name}
	if target.Manager == releaseSystemd {
		binary, args = "/usr/bin/systemctl", []string{"--user", "disable", "--", target.Name}
	}
	if out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput(); err != nil {
		t.Fatalf("remove isolated service %s: %v %s", target.Name, err, out)
	}
}

func startReleaseFixtureService(t *testing.T, target releaseServiceTarget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	binary, args := "/usr/bin/systemctl", []string{"--user", "start", "--", target.Name}
	if target.Manager == releaseLaunchd {
		binary, args = "/bin/launchctl", []string{"kickstart", target.Scope + "/" + target.Name}
	}
	if out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput(); err != nil {
		t.Fatalf("start isolated service %s: %v %s", target.Name, err, out)
	}
}

type releaseFixtureWatcher struct {
	cmd  *exec.Cmd
	done chan struct{}
}

func startReleaseFixtureWatcher(t *testing.T, profile string) releaseFixtureWatcher {
	t.Helper()
	w := releaseFixtureWatcher{
		cmd:  exec.Command(os.Args[0], "-test.run=^TestReleaseManagerWatcherChild$"),
		done: make(chan struct{}),
	}
	w.cmd.Env = append(w.cmd.Environ(), "PANEWIRE_TEST_RELEASE_MANAGER_WATCHER=1", nodeReleaseConfigEnv+"="+profile)
	w.cmd.Stdout, w.cmd.Stderr = io.Discard, io.Discard
	if err := w.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() {
		defer close(w.done)
		_ = w.cmd.Wait()
	}()
	t.Cleanup(func() { w.stop(t) })
	return w
}

func (w releaseFixtureWatcher) stop(t *testing.T) {
	t.Helper()
	select {
	case <-w.done:
		return
	default:
	}
	_ = w.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-w.done:
	case <-time.After(5 * time.Second):
		_ = w.cmd.Process.Kill()
		<-w.done
		t.Error("release watcher did not exit after SIGTERM")
	}
}

func TestReleaseManagerWatcherChild(t *testing.T) {
	if os.Getenv("PANEWIRE_TEST_RELEASE_MANAGER_WATCHER") != "1" {
		t.Skip("isolated service fixture starts the release watcher in a child process")
	}
	if code := MainWithVersion([]string{releaseSupervisorCommand, "watch"}, "v1.2.2"); code != ExitOK {
		t.Fatalf("production watcher exited with %d", code)
	}
}

func stopReleaseFixtureService(t *testing.T, target releaseServiceTarget) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 75*time.Second)
	defer cancel()
	binary, args := "/bin/launchctl", []string{"kill", "SIGTERM", target.Scope + "/" + target.Name}
	if target.Manager == releaseSystemd {
		binary, args = "/usr/bin/systemctl", []string{"--user", "stop", "--", target.Name}
	}
	if out, err := exec.CommandContext(ctx, binary, args...).CombinedOutput(); err != nil {
		t.Fatalf("stop isolated service %s: %v %s", target.Name, err, out)
	}
}

func TestReleaseBootWatcherRecoversPreparedIntentWithoutManager(t *testing.T) {
	for _, profileState := range []string{"unchanged", "disabled_without_services", "different_services"} {
		t.Run(profileState, func(t *testing.T) {
			store, intent, _ := prepareReleaseSupervisorFixture(t)
			store.now = time.Now
			profile := testReleaseEnrollment(store.root)
			profile.Services[0].Jobs = t.TempDir()
			if err := fleet.BeginCloseOpsDrain(t.Context(), profile.Services[0].Jobs); err != nil {
				t.Fatal(err)
			}
			intent.Services = append([]releaseServiceTarget(nil), profile.Services...)
			intent.Until = time.Now().Add(releaseSupervisorPrepareBudget)
			if err := store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
			switch profileState {
			case "disabled_without_services":
				profile = nodeReleaseEnrollment{Store: store.root}
			case "different_services":
				profile.Services[0].Jobs = filepath.Join(store.root, "other-jobs")
			}
			path := filepath.Join(store.root, "profile.json")
			if err := writeArtifactRecord(path, profile); err != nil {
				t.Fatal(err)
			}
			startReleaseFixtureWatcher(t, path)
			eventually(t, 10*time.Second, "watcher recovered using the saved roster", func() bool {
				current, err := store.hostIntent()
				return err == nil && current != nil && current.Phase == releaseTerminal
			})
			checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
		})
	}
}

// The roster restart is one dispatch per scope, all inside one shared budget.
func TestReleaseRestartsFullRosterWithinSharedBudget(t *testing.T) {
	const rosterSize = 8
	var intent releaseHostIntent
	want := make(map[string]bool, rosterSize)
	for i := range rosterSize {
		machine := fmt.Sprintf("fixture-%d", i)
		name := machine + ".service"
		scope := "user"
		if i%2 == 0 {
			scope = "system"
		}
		intent.Services = append(intent.Services, releaseServiceTarget{Manager: releaseSystemd, Scope: scope, Name: name, Machine: machine})
		want[name] = true
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	dispatched := make(chan string, rosterSize)
	releaseStops := make(chan struct{})
	services := enrolledReleaseServices{runner: func(ctx context.Context, _ string, args ...string) ([]byte, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if args[1] != "restart" {
			return nil, fmt.Errorf("unexpected manager call %v", args)
		}
		for _, name := range args[3:] {
			dispatched <- name
		}
		select {
		case <-releaseStops:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		services.Restart(ctx, intent)
	}()
	t.Cleanup(func() {
		cancel()
		<-done
	})
	for range rosterSize {
		select {
		case name := <-dispatched:
			if !want[name] {
				t.Fatalf("unexpected or repeated service restart %q", name)
			}
			delete(want, name)
		case <-ctx.Done():
			t.Fatalf("shared budget elapsed before all services received restart: %v", want)
		}
	}
	close(releaseStops)
	<-done
}
