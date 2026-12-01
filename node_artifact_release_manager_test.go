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
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/mgh3326/panewire/internal/fleet"
)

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

func testReleaseServiceManagerCases(t *testing.T, manager releaseServiceManager, scope string) {
	t.Run("expired_boot", func(t *testing.T) { testReleaseServiceManager(t, manager, scope, false, false) })
	t.Run("candidate_exit", func(t *testing.T) { testReleaseServiceManager(t, manager, scope, true, false) })
	if manager == releaseSystemd {
		t.Run("dependent_live_rollback", func(t *testing.T) { testReleaseServiceManager(t, manager, scope, false, true) })
	}
}

func testReleaseServiceManager(t *testing.T, manager releaseServiceManager, scope string, liveTrial, dependent bool) {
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
	for i := range 2 {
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
		if dependent && i == 1 {
			partOf = targets[0].Name
		}
		startReleaseManagerFixture(t, target, selector, watcher, partOf)
		targets = append(targets, target)
	}
	var baseline []releaseServiceProcess
	eventually(t, 25*time.Second, "both managed fixture processes ready", func() bool {
		var err error
		baseline, err = releaseServiceBaseline(t.Context(), targets, selector)
		return err == nil
	})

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
	p.Order.Release, p.Order.Digest, p.Incumbent = candidate.Tag, candidate.Digest, "v1.2.2"
	intent := releaseHostIntent{
		Grant: p, Phase: releasePrepared, PreviousLink: "incumbent", PreviousTag: p.Incumbent,
		Candidate: candidate, Predecessor: previous, Services: targets, Baseline: baseline,
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	profile := filepath.Join(root, "profile.json")
	if err := writeArtifactRecord(profile, nodeReleaseEnrollment{Store: root, Services: targets}); err != nil {
		t.Fatal(err)
	}
	first := startReleaseFixtureWatcher(t, profile)
	eventually(t, 12*time.Second, "production watcher recovered old selector", func() bool {
		current, err := store.hostIntent()
		return err == nil && current != nil && current.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
	for _, target := range targets {
		stopReleaseFixtureService(t, target)
	}
	eventually(t, 20*time.Second, "entire managed roster stopped", func() bool {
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

	if dependent {
		// Both units must already be active when restart of the first unit
		// propagates through PartOf to the second unit.
		args := []string{"--user", "start", "--", targets[0].Name, targets[1].Name}
		ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
		out, err := exec.CommandContext(ctx, "/usr/bin/systemctl", args...).CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("start isolated dependent services: %v %s", err, out)
		}
		eventually(t, 25*time.Second, "dependent fixture units running before selector change", func() bool {
			var err error
			baseline, err = releaseServiceBaseline(t.Context(), targets, selector)
			return err == nil
		})
		intent.Baseline = baseline
	}

	// Simulate boot after the forward rename and loss of its supervisor.
	intent.Phase, intent.TrialUntil, intent.Events = releaseArmed, time.Now().Add(-time.Minute), nil
	if liveTrial {
		intent.TrialUntil = time.Now().Add(35 * time.Second)
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	if err := store.switchReleaseSelector(t.Context(), intent, releaseSelectorPrevious, releaseSelectorTarget); err != nil {
		t.Fatal(err)
	}
	second := startReleaseFixtureWatcher(t, profile)
	if second.cmd.Process.Pid == first.cmd.Process.Pid {
		t.Fatal("boot recovery reused the stopped watcher process")
	}
	recovered := store
	eventually(t, releaseSupervisorTrialBudget+30*time.Second, "healthy local predecessor after boot recovery", func() bool {
		proof := recovered.readReleaseHealth(releaseHealthFile)
		return proof != nil && proof.Grant == p && proof.Version == p.Incumbent
	})
	proof := recovered.readReleaseHealth(releaseHealthFile)
	if err := writeArtifactRecord(filepath.Join(recovered.releaseDir(), releaseConfirmFile), *proof); err != nil {
		t.Fatal(err)
	}
	eventually(t, 15*time.Second, "authenticated rollback confirmation", func() bool {
		current, err := recovered.hostIntent()
		return err == nil && current != nil && current.Phase == releaseTerminal
	})
	checkReleaseSupervisorResult(t, recovered, releaseSelectorPrevious,
		"node.release.trial_started", "node.release.rollback_started", "node.release.deferred", "node.release.rolled_back")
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
		if liveTrial {
			checkReleaseCandidateMarker(t, marker, filepath.Join(root, store.targetReleaseLink(intent)))
		} else if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expired boot attempted candidate for %s: %v", target.Name, err)
		}
	}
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
		unit := "[Service]\nExecStart=" + selector + " daemon " + watcher + " " + target.Socket + "\nKillMode=process\nOOMPolicy=continue\nTimeoutStopSec=60s\n"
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
<key>ExitTimeOut</key><integer>60</integer>
</dict></plist>`
	if err := os.WriteFile(path, []byte(unit), 0600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cleanup("/bin/launchctl", "bootout", target.Scope+"/"+target.Name) })
	run("/bin/launchctl", "bootstrap", target.Scope, path)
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
			store, intent := prepareReleaseSupervisorFixture(t)
			profile := testReleaseEnrollment(store.root)
			profile.Services[0].Jobs = t.TempDir()
			if err := fleet.BeginCloseOpsDrain(t.Context(), profile.Services[0].Jobs); err != nil {
				t.Fatal(err)
			}
			intent.Services = slices.Clone(profile.Services)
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
			eventually(t, 5*time.Second, "watcher recovered using the saved roster", func() bool {
				current, err := store.hostIntent()
				return err == nil && current != nil && current.Phase == releaseTerminal
			})
			checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred")
		})
	}
}

func TestReleaseManagerMissingEnrollmentIsDefinitive(t *testing.T) {
	ipc := errors.New("manager IPC unavailable")
	unit := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	label := releaseServiceTarget{Manager: releaseLaunchd, Scope: "gui/501", Name: "fixture", Machine: "fixture-a"}
	for _, tc := range []struct {
		name               string
		target             releaseServiceTarget
		stdout, diagnostic string
		err                error
		refuse             bool
	}{
		{name: "systemd_not_found_property", target: unit, stdout: "Id=fixture.service\nLoadState=not-found\nExecStart=\n", refuse: true},
		{name: "systemd_not_found_exit", target: unit, diagnostic: "Unit fixture.service could not be found.", err: ipc, refuse: true},
		{name: "launchd_missing_service", target: label, diagnostic: "Bad request.\nCould not find service \"fixture\" in domain for user gui: 501", err: ipc, refuse: true},
		{name: "launchd_missing_domain", target: label, diagnostic: "Could not find domain for", err: ipc},
		{name: "launchd_invalid_output", target: label, stdout: "unparsed output"},
		{name: "systemd_temporary_incomplete_output", target: unit, stdout: "LoadState=loading\n"},
		{name: "ipc_failure", target: unit, err: ipc},
		{name: "timeout", target: label, err: context.DeadlineExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := releaseManagedService{target: tc.target, selector: "/fixture/current", run: func(context.Context, string, ...string) ([]byte, error) {
				err := tc.err
				if tc.diagnostic != "" {
					err = &releaseManagerCommandError{cause: err, diagnostic: tc.diagnostic}
				}
				return []byte(tc.stdout), err
			}}
			_, err := service.process(t.Context())
			if err == nil || errors.Is(err, errReleaseServiceProfile) != tc.refuse {
				t.Fatalf("classification = %v, definitive refusal wanted %t", err, tc.refuse)
			}
		})
	}
}

func releaseTestSystemdProperties(unit, selector string, pid int, job string) string {
	return fmt.Sprintf("Id=%s\nLoadState=loaded\nExecStart={ path=%s ; argv[]=fixture }\nMainPID=%d\nInvocationID=current\nKillMode=process\nOOMPolicy=continue\nTimeoutStopUSec=1min\nActiveState=active\nSubState=running\nJob=%s\n", unit, selector, pid, job)
}

func TestReleaseSystemdHealthWaitsForTimedOutRestartJob(t *testing.T) {
	target := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	const selector = "/fixture/current"
	var job string
	service := releaseManagedService{target: target, selector: selector, run: func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if args[1] == "restart" {
			job = "41"
			return nil, context.DeadlineExceeded
		}
		return []byte(releaseTestSystemdProperties(target.Name, selector, 42, job)), nil
	}}
	services := enrolledReleaseServices{runner: service.run}
	if err := services.Restart(t.Context(), releaseHostIntent{Services: []releaseServiceTarget{target}}, true); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("restart = %v, want an ambiguous timeout", err)
	}
	if process, err := service.process(t.Context()); err == nil || process.Ready {
		t.Fatalf("queued systemd job reported healthy: %+v %v", process, err)
	}
	job = ""
	if process, err := service.process(t.Context()); err != nil || !process.Ready {
		t.Fatalf("manager with no job did not report its running process: %+v %v", process, err)
	}
}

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
	done := make(chan error, 1)
	go func() { done <- services.Restart(ctx, intent, false) }()
	t.Cleanup(func() {
		cancel()
		if done != nil {
			<-done
		}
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
	err := <-done
	done = nil
	if err != nil {
		t.Fatalf("full roster restart failed: %v", err)
	}
}

func TestReleaseRollbackWaitsForLaterSystemdJob(t *testing.T) {
	testReleaseSystemdRollbackJobs(t, true)
}

func TestReleaseRollbackDispatchesDependentUnitsTogether(t *testing.T) {
	testReleaseSystemdRollbackJobs(t, false)
}

func testReleaseSystemdRollbackJobs(t *testing.T, busyBeforeDispatch bool) {
	t.Helper()
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.RollbackUntil = releaseRollback, store.now().Add(time.Minute)
	for _, name := range []string{"fixture-a", "fixture-b"} {
		intent.Services = append(intent.Services, releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: name + ".service", Machine: name})
		intent.Baseline = append(intent.Baseline, releaseServiceProcess{PID: 1, Generation: "old"})
	}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	selector := filepath.Join(store.root, releaseHostSelector)
	var mu sync.Mutex
	var restarted [][]string
	firstRestart := make(chan struct{})
	services := enrolledReleaseServices{store: store, runner: func(ctx context.Context, _ string, args ...string) ([]byte, error) {
		if args[1] == "restart" {
			mu.Lock()
			defer mu.Unlock()
			if args[3] == "fixture-a.service" {
				close(firstRestart)
			}
			restarted = append(restarted, slices.Clone(args[3:]))
			return nil, errors.New("manager reply lost after accepting restart")
		}
		name, job := args[len(args)-1], ""
		if name == "fixture-b.service" {
			if busyBeforeDispatch {
				job = "41"
			} else {
				journal, err := store.hostIntent()
				if err != nil {
					return nil, err
				}
				if journal.RestoreRestart {
					// PartOf propagates A's restart to B. Its job becomes observable
					// only after A's command is in flight.
					select {
					case <-firstRestart:
						job = "42"
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
			}
		}
		return []byte(releaseTestSystemdProperties(name, selector, 0, job)), nil
	}}
	s := releaseSupervisor{store: store, services: services}
	wait, err := s.advance(t.Context(), &intent)
	if busyBeforeDispatch {
		if !wait || err != nil || intent.RestoreRestart || len(restarted) != 0 {
			t.Fatalf("later queued job consumed restart: wait=%t saved=%t restarts=%v err=%v", wait, intent.RestoreRestart, restarted, err)
		}
		busyBeforeDispatch = false
		wait, err = s.advance(t.Context(), &intent)
	}
	if wait || err != nil || !intent.RestoreRestart || intent.RestoreFailed || len(restarted) != 1 ||
		!slices.Equal(restarted[0], []string{"fixture-a.service", "fixture-b.service"}) {
		t.Fatalf("dependent roster did not receive one exact scoped restart: restarts=%v intent=(%t,%t) wait=%t err=%v",
			restarted, intent.RestoreRestart, intent.RestoreFailed, wait, err)
	}
	if wait, err := s.advance(t.Context(), &intent); !wait || err != nil || intent.Phase != releaseRollback || len(restarted) != 1 {
		t.Fatalf("ambiguous restart did not wait for manager evidence: phase=%s restarts=%v wait=%t err=%v", intent.Phase, restarted, wait, err)
	}
}

func TestReleaseLocalRollbackFencesPersistentInactiveService(t *testing.T) {
	store, intent := prepareReleaseSupervisorFixture(t)
	intent.Phase, intent.RollbackUntil, intent.RestoreRestart = releaseRollbackLocal, store.now().Add(time.Minute), true
	intent.Events = []releaseActivationEvent{{Kind: "node.release.deferred", At: store.now()}}
	target := releaseServiceTarget{Manager: releaseSystemd, Scope: "user", Name: "fixture.service", Machine: "fixture-a"}
	intent.Services = []releaseServiceTarget{target}
	intent.Baseline = []releaseServiceProcess{{PID: 1, Generation: "old"}}
	if err := store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	selector := filepath.Join(store.root, releaseHostSelector)
	services := enrolledReleaseServices{store: store, runner: func(_ context.Context, _ string, args ...string) ([]byte, error) {
		if args[1] != "show" {
			t.Fatalf("rollback-local unexpectedly dispatched a service command: %q", args)
		}
		inactive := strings.NewReplacer("ActiveState=active", "ActiveState=inactive", "SubState=running", "SubState=dead")
		return []byte(inactive.Replace(releaseTestSystemdProperties(target.Name, selector, 0, ""))), nil
	}}
	s := releaseSupervisor{store: store, services: services}
	if wait, err := s.advance(t.Context(), &intent); !wait || err != nil || intent.Phase != releaseRollbackLocal {
		t.Fatalf("brief local outage fenced: phase=%s wait=%t err=%v", intent.Phase, wait, err)
	}
	store.now = func() time.Time { return intent.RollbackUntil.Add(time.Second) }
	if wait, err := s.advance(t.Context(), &intent); wait || err != nil || intent.Phase != releaseRecoveryBlocked {
		t.Fatalf("confirmed inactive service outlasted the deadline without a fence: phase=%s wait=%t err=%v", intent.Phase, wait, err)
	}
	checkReleaseSupervisorResult(t, store, releaseSelectorPrevious, "node.release.deferred", "node.release.recovery_blocked")
}
