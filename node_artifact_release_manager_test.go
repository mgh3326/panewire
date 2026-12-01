package panewire

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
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
	testReleaseServiceManager(t, releaseSystemd, "user")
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
	testReleaseServiceManager(t, releaseLaunchd, domain)
}

func testReleaseServiceManager(t *testing.T, manager releaseServiceManager, scope string) {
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
		watcher := filepath.Join(root, fmt.Sprintf("watcher-%d.pid", i))
		t.Cleanup(func() {
			if raw, err := os.ReadFile(watcher); err == nil {
				if pid, err := strconv.Atoi(string(raw)); err == nil && pid > 0 {
					_ = syscall.Kill(pid, syscall.SIGTERM)
				}
			}
		})
		startReleaseManagerFixture(t, target, selector, watcher)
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
	interrupted := errors.New("fixture interrupted after forward selector rename")
	controller := enrolledReleaseServices{store: store, runner: runReleaseManager}
	s := releaseSupervisor{store: store, services: controller, boundary: func(boundary string) error {
		if boundary == "forward_switch" {
			return interrupted
		}
		return nil
	}}
	if err := s.run(t.Context(), func(*releaseHostIntent) error { return nil }); !errors.Is(err, interrupted) {
		t.Fatalf("interrupted fixture attempt = %v", err)
	}
	recovered, err := openReleaseArtifactStore(root, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	controller.store = recovered
	s = releaseSupervisor{store: recovered, services: controller}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- s.run(ctx, nil) }()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(releaseObserveLimit):
		}
	})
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
		if err != nil || current.PID == baseline[i].PID || !releaseProcessMatches(t.Context(), service, current.PID, old) {
			t.Fatalf("fixture %s did not select a new healthy predecessor: %+v %v", target.Name, current, err)
		}
		raw, err := os.ReadFile(filepath.Join(root, fmt.Sprintf("watcher-%d.pid", i)))
		if err != nil {
			t.Fatal(err)
		}
		pid, err := strconv.Atoi(string(raw))
		if err != nil || pid <= 0 || syscall.Kill(pid, 0) != nil {
			t.Fatalf("watcher for %s did not survive unit restart: %q %v", target.Name, raw, err)
		}
	}
}

func buildReleaseManagerFixture(t *testing.T, path, version string) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), "go", "build", "-ldflags", "-X main.version="+version, "-o", path, "./testdata/release_service_fixture")
	cmd.Env = append(cmd.Environ(), "GOPROXY=off", "GOSUMDB=off", "GOTOOLCHAIN=local", "GOMAXPROCS=4")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build isolated fixture: %v %s", err, out)
	}
}

func startReleaseManagerFixture(t *testing.T, target releaseServiceTarget, selector, watcher string) {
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
