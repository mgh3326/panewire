package panewire

import (
	"database/sql"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"
)

func (w *releaseHandoffWorld) client() *HubClient {
	return &HubClient{machineID: w.intent.Grant.Order.Machine, version: w.intent.Grant.Incumbent,
		jobsInboxRoot: filepath.Join(w.root, "inbox"), spawnJournalDir: w.root}
}

func (w *releaseHandoffWorld) grant(t *testing.T) releaseCommandResult {
	t.Helper()
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	got, code := w.client().runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandGrant, Permit: w.intent.Grant})
	result, ok := got.(releaseCommandResult)
	if !ok || code != "" {
		t.Fatalf("GRANT = %+v (%s)", got, code)
	}
	return result
}

// The final guard rechecks every quiet gate under the exclusive spawn hold
// before anything is written. A guard that fails settles the attempt as
// deferred with the selector proven old, and no supervisor ever starts.
func TestReleaseGrantFinalGuardDefersWithoutArming(t *testing.T) {
	for name, spoil := range map[string]func(*testing.T, *releaseHandoffWorld){
		"spawn executing": func(t *testing.T, w *releaseHandoffWorld) {
			db, err := sql.Open("sqlite", filepath.Join(w.root, "spawn-inbox.sqlite3"))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			if _, err := db.ExecContext(t.Context(), `INSERT INTO spawn_inbox (request_id,fingerprint,status) VALUES ('raced','f','executing')`); err != nil {
				t.Fatal(err)
			}
		},
		"journal missing": func(t *testing.T, w *releaseHandoffWorld) {
			for _, suffix := range []string{"", "-wal", "-shm"} {
				if err := os.Remove(filepath.Join(w.root, "spawn-inbox.sqlite3"+suffix)); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
			}
		},
		"reviewer before the cap": func(t *testing.T, w *releaseHandoffWorld) {
			job := daemonReviewerJobPrefix + "raced"
			writeJobEvent(t, filepath.Join(w.root, "inbox"), job, 1, "job.claim", map[string]any{"role": "reviewer", "agent_label": job}, time.Now())
			writeJobEvent(t, filepath.Join(w.root, "inbox"), job, 2, "job.spawned", map[string]any{"pane_id": "review:pane", "label": job}, time.Now())
		},
		"close-ops proof withdrawn": func(t *testing.T, w *releaseHandoffWorld) {
			if err := os.Remove(filepath.Join(w.root, "close-proof")); err != nil {
				t.Fatal(err)
			}
		},
		"snapshot too fresh": func(t *testing.T, w *releaseHandoffWorld) {
			fresh := releaseSnapshotProof{Machine: w.intent.Grant.Order.Machine, At: time.Now().Add(-time.Minute)}
			if err := writeArtifactRecord(filepath.Join(w.root, "snapshot"), fresh); err != nil {
				t.Fatal(err)
			}
		},
		"acceptance switched off": func(t *testing.T, w *releaseHandoffWorld) {
			if err := writeArtifactRecord(w.profile, nodeReleaseEnrollment{Store: w.root}); err != nil {
				t.Fatal(err)
			}
		},
		"enrolled roster changed": func(t *testing.T, w *releaseHandoffWorld) {
			config, err := loadReleaseEnrollmentFile(w.profile)
			if err != nil {
				t.Fatal(err)
			}
			config.Services[0].Socket = filepath.Join(w.root, "other.sock")
			if err := writeArtifactRecord(w.profile, config); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			w := newReleaseHandoffWorld(t)
			spoil(t, w)
			result := w.grant(t)
			if !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
				t.Fatalf("GRANT = %+v, want sealed deferred", result)
			}
			checkReleaseSupervisorResult(t, w.store, releaseSelectorPrevious, "node.release.deferred")
			if _, err := os.Stat(filepath.Join(w.root, "supervisor.pid")); !os.IsNotExist(err) {
				t.Fatalf("a supervisor started after the guard failed: %v", err)
			}
			if !w.ownerGone() {
				t.Fatal("host lock still held")
			}
		})
	}
}

func loadReleaseEnrollmentFile(path string) (nodeReleaseEnrollment, error) {
	var config nodeReleaseEnrollment
	_, err := loadReleaseConfig(path, &config)
	return config, err
}

// With every gate passing the daemon arms through the supervisor binary. A
// reviewer still live at the cap is recorded as the row 8 exception.
func TestReleaseGrantPassesTheGuardAndHandsOff(t *testing.T) {
	for _, capped := range []bool{false, true} {
		w := newReleaseHandoffWorld(t)
		t.Setenv(nodeReleaseConfigEnv, w.profile)
		intent := w.intent
		if capped {
			job := daemonReviewerJobPrefix + "slow"
			writeJobEvent(t, filepath.Join(w.root, "inbox"), job, 1, "job.claim", map[string]any{"role": "reviewer", "agent_label": job}, time.Now())
			writeJobEvent(t, filepath.Join(w.root, "inbox"), job, 2, "job.spawned", map[string]any{"pane_id": "review:pane", "label": job}, time.Now())
			intent.ReviewWaitFrom = time.Now().Add(-releaseReviewWaitMax - time.Minute)
			if err := w.store.writeHostIntent(intent); err != nil {
				t.Fatal(err)
			}
		}
		// No supervisor binary: the attempt stops after it is prepared, which
		// proves the guard passed and the daemon tried to arm.
		if err := os.Remove(filepath.Join(w.root, "supervisor")); err != nil {
			t.Fatal(err)
		}
		var points []string
		result, handled := w.client().beginReleaseHandoff(t.Context(), w.store, intent, func(p string) { points = append(points, p) })
		if !handled || !slices.Equal(points, []string{"prepared"}) {
			t.Fatalf("capped=%t handled=%t boundaries=%v result=%+v", capped, handled, points, result)
		}
		checkReleaseSupervisorResult(t, w.store, releaseSelectorPrevious, "node.release.deferred")
	}
}

// A launch that holds the shared side of the spawn fence keeps the
// activation from taking the exclusive side; the daemon neither arms nor
// settles, and GRANT repeats once the launch ends.
func TestReleaseGrantWaitsForALaunchHoldingTheSpawnFence(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	launch, _ := w.client().nodeAdmission().tryAdmit("", 1)
	if launch == nil {
		t.Fatal("idle node refused a launch")
	}
	var points []string
	result, handled := w.client().beginReleaseHandoff(t.Context(), w.store, w.intent, func(p string) { points = append(points, p) })
	if !handled || result.Receipt.Sealed || len(points) != 0 {
		t.Fatalf("armed beside a launch: handled=%t result=%+v boundaries=%v", handled, result, points)
	}
	if saved, err := w.store.hostIntent(); err != nil || saved.Phase != releaseStaged {
		t.Fatalf("intent after a refused hold = %+v %v", saved, err)
	}
	launch()
	// Without a supervisor binary the attempt stops once it is prepared.
	if err := os.Remove(filepath.Join(w.root, "supervisor")); err != nil {
		t.Fatal(err)
	}
	result, handled = w.client().beginReleaseHandoff(t.Context(), w.store, w.intent, func(p string) { points = append(points, p) })
	if !handled || !slices.Equal(points, []string{"prepared"}) {
		t.Fatalf("GRANT after the launch ended: handled=%t result=%+v boundaries=%v", handled, result, points)
	}
}

// Once an attempt is prepared, armed, in trial, rolling back or fenced, no
// process on the host launches work; staged and settled attempts do not
// restrict it, and with no enrollment the hook is invisible.
func TestReleaseSpawnAdmissionFollowsTheDurablePhase(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	for _, phase := range releaseTestPhases {
		intent := w.intent
		intent.Phase = phase
		if err := w.store.writeHostIntent(intent); err != nil {
			t.Fatal(err)
		}
		release, _ := w.client().nodeAdmission().tryAdmit("", 1)
		open := phase == releaseStaged || phase == releaseTerminal
		if (release != nil) != open {
			t.Fatalf("phase %s: launch admitted=%t, want %t", phase, release != nil, open)
		}
		if release != nil {
			release()
		}
	}
	// A journal that cannot be read fences too.
	if err := os.WriteFile(filepath.Join(w.store.releaseDir(), releaseHostIntentFile), []byte("{"), 0600); err != nil {
		t.Fatal(err)
	}
	if release, _ := w.client().nodeAdmission().tryAdmit("", 1); release != nil {
		t.Fatal("a corrupt activation journal admitted a launch")
	}
}

func TestReleaseSpawnAdmissionIsInvisibleWithoutEnrollment(t *testing.T) {
	t.Setenv(nodeReleaseConfigEnv, "")
	release, retry := releaseSpawnAdmission()
	if release == nil || retry != 0 {
		t.Fatalf("default node refused a launch: %v", retry)
	}
	release()
}

// A second daemon process sees the hold, and the hold outlives the activation
// owner: it is the durable intent, not a lock a restart would drop.
func TestReleaseSpawnFenceAcrossDaemonProcesses(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	hold, err := lockReleaseSpawnFence(w.store.releaseDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	assertChildRefuses := func() {
		t.Helper()
		child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestReleaseSpawnFenceChild$")
		child.Env = append(child.Environ(), "PANEWIRE_TEST_RELEASE_FENCE_CHILD=1", nodeReleaseConfigEnv+"="+w.profile)
		if output, err := child.CombinedOutput(); err != nil {
			t.Fatalf("second daemon observed no fence: %v %s", err, output)
		}
	}
	assertChildRefuses()
	hold()
	intent := w.intent
	intent.Phase = releasePrepared
	intent.Until = time.Now().Add(time.Minute)
	if err := w.store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	// The activation owner is gone; the unsettled intent still fences.
	assertChildRefuses()
	intent.Phase = releaseTerminal
	if err := w.store.writeHostIntent(intent); err != nil {
		t.Fatal(err)
	}
	reopened, _ := w.client().nodeAdmission().tryAdmit("", 1)
	if reopened == nil {
		t.Fatal("settled intent still blocked spawn")
	}
	reopened()
}

func TestReleaseSpawnFenceChild(t *testing.T) {
	if os.Getenv("PANEWIRE_TEST_RELEASE_FENCE_CHILD") != "1" {
		t.Skip("spawn fence helper runs in a second test process")
	}
	if unlock, _ := (&HubClient{}).nodeAdmission().tryAdmit("", 1); unlock != nil {
		unlock()
		t.Fatal("spawn admitted while activation is fenced")
	}
}

// A launch racing the activation hold either lands first, and then the hold
// is refused, or finds the hold, and then the launch is refused. Never both.
func TestReleaseLaunchRacingTheHoldNeverOverlaps(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	var launched, held int
	for range 200 {
		var launch func()
		var hold func()
		var gate, done sync.WaitGroup
		gate.Add(1)
		done.Add(2)
		go func() {
			defer done.Done()
			gate.Wait()
			launch, _ = (&HubClient{}).nodeAdmission().tryAdmit("", 1)
		}()
		go func() {
			defer done.Done()
			gate.Wait()
			hold, _ = lockReleaseSpawnFence(w.store.releaseDir(), true)
		}()
		gate.Done()
		done.Wait()
		// Both outcomes are read while each winner still holds its side.
		if launch != nil && hold != nil {
			t.Fatal("a launch was admitted while the activation held the spawn fence")
		}
		if launch != nil {
			launched++
			launch()
		}
		if hold != nil {
			held++
			hold()
		}
	}
	if launched == 0 && held == 0 {
		t.Fatal("neither side ever won")
	}
}

func TestReleaseEnrolledNodeAdvertisesBothCapabilities(t *testing.T) {
	w := newReleaseHandoffWorld(t)
	t.Setenv(nodeReleaseConfigEnv, w.profile)
	caps := w.client().helloCapabilities([]string{"spawn_v2"})
	if !slices.Contains(caps, nodeReleaseCapability) || !slices.Contains(caps, nodeReleaseArmCapability) {
		t.Fatalf("enrolled node advertised %v", caps)
	}
	t.Setenv(nodeReleaseConfigEnv, "")
	if caps := w.client().helloCapabilities([]string{"spawn_v2"}); slices.Contains(caps, nodeReleaseArmCapability) {
		t.Fatalf("default node advertised the arm capability: %v", caps)
	}
}
