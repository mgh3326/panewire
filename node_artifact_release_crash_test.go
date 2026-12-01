package panewire

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/google/uuid"
)

const releaseCrashHelperEnv = "PANEWIRE_TEST_RELEASE_CRASH_MODE"

type releaseCrashEvidence struct {
	Trial, Previous releaseHealth
	Restarts        int
}

type releaseCrashServices struct {
	root  string
	fail  bool
	local bool
}

func (s releaseCrashServices) load() (releaseCrashEvidence, error) {
	root, err := os.OpenRoot(s.root)
	if err != nil {
		return releaseCrashEvidence{}, err
	}
	defer root.Close()
	evidence := releaseCrashEvidence{Trial: releaseHealthPending, Previous: releaseHealthConfirmed}
	_, err = readPrivateReleaseRecord(root, "fixture-manager.json", releaseConfigLimit, &evidence)
	return evidence, err
}

func (s releaseCrashServices) store(evidence releaseCrashEvidence) error {
	return writeArtifactRecord(filepath.Join(s.root, "fixture-manager.json"), evidence)
}

func (s releaseCrashServices) Observe(context.Context, releaseHostIntent) (releaseRecoveryObservation, error) {
	evidence, err := s.load()
	return releaseRecoveryObservation{Trial: evidence.Trial, Rollback: evidence.Previous}, err
}

func (s releaseCrashServices) Restart(_ context.Context, _ releaseHostIntent, trial bool) error {
	evidence, err := s.load()
	if err != nil {
		return err
	}
	evidence.Restarts++
	if trial {
		evidence.Previous = releaseHealthPending
		if s.fail {
			if err := s.store(evidence); err != nil {
				return err
			}
			return errors.New("fixture candidate exec failed")
		}
		evidence.Trial = releaseHealthConfirmed
	} else {
		evidence.Trial, evidence.Previous = releaseHealthPending, releaseHealthConfirmed
		if s.local {
			evidence.Previous = releaseHealthLocal
		}
	}
	return s.store(evidence)
}

func TestReleaseActivationDiesAtDurableBoundaries(t *testing.T) {
	for _, mode := range []string{"daemon", "supervisor"} {
		for _, boundary := range []string{
			"prepared", "armed", "forward_switch", "trial", "trial_restart_intent", "trial_restart",
			"rollback", "rollback_switch", "rollback_restart_intent", "rollback_restart", "rollback_local", "terminal",
		} {
			t.Run(mode+"/"+boundary, func(t *testing.T) {
				store, _ := prepareReleaseSupervisorFixture(t)
				child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseActivationCrashChild$")
				child.Env = append(child.Environ(), releaseCrashHelperEnv+"="+mode,
					"PANEWIRE_TEST_RELEASE_CRASH_ROOT="+store.root,
					"PANEWIRE_TEST_RELEASE_CRASH_BOUNDARY="+boundary)
				exited := false
				t.Cleanup(func() {
					if exited {
						return
					}
					raw, err := os.ReadFile(filepath.Join(store.root, "fixture-supervisor.pid"))
					if err == nil {
						if pid, err := strconv.Atoi(string(raw)); err == nil && pid > 0 {
							_ = syscall.Kill(pid, syscall.SIGKILL)
						}
					}
				})
				output, err := child.CombinedOutput()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
					t.Fatalf("%s crash was not SIGKILL: %v %s", mode, err, output)
				}

				fixture := releaseCrashServices{root: store.root, fail: strings.HasPrefix(boundary, "rollback"), local: boundary == "rollback_local"}
				if boundary == "rollback_local" {
					evidence, err := fixture.load()
					if err != nil {
						t.Fatal(err)
					}
					evidence.Previous = releaseHealthConfirmed
					if err := fixture.store(evidence); err != nil {
						t.Fatal(err)
					}
				}
				if mode == "supervisor" {
					intent, err := store.hostIntent()
					if err != nil || intent == nil {
						t.Fatalf("read restart intent: %+v %v", intent, err)
					}
					if boundary == "trial_restart_intent" {
						store.now = func() time.Time { return intent.TrialUntil.Add(time.Second) }
					}
					if boundary == "rollback_restart_intent" {
						store.now = func() time.Time { return intent.RollbackUntil.Add(time.Second) }
					}
					recovery := releaseSupervisor{store: store, services: fixture}
					if err := recovery.run(t.Context(), nil); err != nil {
						t.Fatal(err)
					}
				}
				eventually(t, 16*time.Second, "activation reached durable settlement after process death", func() bool {
					intent, err := store.hostIntent()
					return err == nil && intent != nil && (intent.Phase == releaseTerminal || intent.Phase == releaseRecoveryBlocked)
				})
				exited = true
				final, err := store.hostIntent()
				if err != nil || final == nil || len(final.Events) == 0 {
					t.Fatalf("missing final evidence: %+v %v", final, err)
				}
				event := final.Events[len(final.Events)-1].Kind
				selector := store.selectorState(*final)
				switch event {
				case "node.release.installed":
					if selector != releaseSelectorTarget {
						t.Fatalf("installed selector = %v", selector)
					}
				case "node.release.deferred", "node.release.rolled_back":
					if selector != releaseSelectorPrevious {
						t.Fatalf("old disposition selected %v", selector)
					}
				case "node.release.recovery_blocked":
					if final.Phase != releaseRecoveryBlocked {
						t.Fatalf("unfenced blocked result: %+v", final)
					}
				default:
					t.Fatalf("unexpected settlement event %q", event)
				}
				evidence, err := fixture.load()
				if err != nil || evidence.Restarts > 2 {
					t.Fatalf("ambiguous restart replayed: %+v %v", evidence, err)
				}
			})
		}
	}
}

func TestReleaseActivationCrashChild(t *testing.T) {
	mode := os.Getenv(releaseCrashHelperEnv)
	if mode == "" {
		t.Skip("activation crash hook runs in a child process")
	}
	root, boundary := os.Getenv("PANEWIRE_TEST_RELEASE_CRASH_ROOT"), os.Getenv("PANEWIRE_TEST_RELEASE_CRASH_BOUNDARY")
	if mode == "daemon" {
		child := exec.Command(os.Args[0], "-test.run=^TestReleaseActivationCrashChild$")
		child.Env = append(child.Environ(), releaseCrashHelperEnv+"=supervisor",
			"PANEWIRE_TEST_RELEASE_CRASH_DAEMON_PID="+strconv.Itoa(os.Getpid()))
		child.SysProcAttr = &syscall.SysProcAttr{Setsid: true}
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, "fixture-supervisor.pid"), []byte(strconv.Itoa(child.Process.Pid)), 0600); err != nil {
			_ = child.Process.Kill()
			_ = child.Wait()
			t.Fatal(err)
		}
		_ = child.Wait()
		t.Fatal("supervisor returned without killing its launching daemon")
	}
	target := os.Getpid()
	if raw := os.Getenv("PANEWIRE_TEST_RELEASE_CRASH_DAEMON_PID"); raw != "" {
		pid, err := strconv.Atoi(raw)
		if err != nil || pid != os.Getppid() {
			t.Fatal("child daemon PID binding failed")
		}
		target = pid
	}
	killAt := func(point string) error {
		if point == boundary {
			return syscall.Kill(target, syscall.SIGKILL)
		}
		return nil
	}
	if err := killAt("prepared"); err != nil {
		t.Fatal(err)
	}
	store := &releaseArtifactStore{root: root, now: func() time.Time {
		return time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	}, newAttempt: uuid.NewString}
	fixture := releaseCrashServices{root: root, fail: strings.HasPrefix(boundary, "rollback"), local: boundary == "rollback_local"}
	s := releaseSupervisor{store: store, services: fixture, boundary: killAt}
	if err := s.run(t.Context(), allowReleaseTestArm); err != nil {
		t.Fatal(err)
	}
}
