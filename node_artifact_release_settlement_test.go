package panewire

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	releaseImageFixtureReady   = "PANEWIRE_TEST_RELEASE_IMAGE_READY"
	releaseImageFixtureReplace = "PANEWIRE_TEST_RELEASE_IMAGE_REPLACE"
)

func TestReleaseStatusChecksRunningImageAfterReplacement(t *testing.T) {
	testReleaseStatusWithRunningImage(t, "incumbent", "incumbent", true)
}

func TestReleaseStatusSettlesRunningImageInNonASCIIPath(t *testing.T) {
	t.Run("unicode", func(t *testing.T) {
		path := filepath.Join("릴리스", "incumbent")
		testReleaseStatusWithRunningImage(t, path, path, false)
	})
	t.Run("literal_escape", func(t *testing.T) {
		path := filepath.Join("릴리스\\xeb\t", "incumbent")
		testReleaseStatusWithRunningImage(t, path, path, false)
	})
}

func TestReleaseStatusSettlesAPFSNormalizationAlias(t *testing.T) {
	stored := filepath.Join("caf\u00e9", "incumbent")
	selected := filepath.Join("cafe\u0301", "incumbent")
	testReleaseStatusWithRunningImage(t, stored, selected, false)
}

func testReleaseStatusWithRunningImage(t *testing.T, stored, selected string, replace bool) {
	t.Helper()
	store, _ := releaseArtifactTestStore(t)
	ready := filepath.Join(store.root, "started")
	incumbent := filepath.Join(store.root, stored)
	if err := os.MkdirAll(filepath.Dir(incumbent), 0700); err != nil {
		t.Fatal(err)
	}
	copyReleaseTestExecutable(t, incumbent)
	selector := filepath.Join(store.root, releaseHostSelector)
	if err := os.Symlink(selected, selector); err != nil {
		t.Fatal(err)
	}
	launch := incumbent
	if stored != selected {
		if _, err := os.Stat(selector); os.IsNotExist(err) {
			t.Skip("fixture volume does not resolve equivalent Unicode path spellings")
		} else if err != nil {
			t.Fatal(err)
		}
		launch = selector
	}
	cmd := exec.CommandContext(t.Context(), launch, "-test.run=^TestReleaseRunningImageFixtureChild$")
	cmd.Env = append(cmd.Environ(), releaseImageFixtureReady+"="+ready,
		releaseImageFixtureReplace+"="+strconv.FormatBool(replace), nodeReleaseConfigEnv+"="+writeReleaseDisabledConfig(t, store.root))
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	proceed, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
		}
	})
	eventually(t, 10*time.Second, "incumbent process started", func() bool {
		_, err := os.Stat(ready)
		return err == nil
	})
	if replace {
		replacement := filepath.Join(store.root, "replacement")
		if err := os.WriteFile(replacement, releaseArtifactTestScript(releaseArtifactTestTag), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, incumbent); err != nil {
			t.Fatal(err)
		}
	}
	if err := proceed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("running-image fixture: %v\n%s", err, output.Bytes())
	}
}

func copyReleaseTestExecutable(t *testing.T, incumbent string) {
	t.Helper()
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	// A hardlink shares the parent's vnode. Darwin may report the original
	// test binary's path for that mapping, even when the child used this path.
	if _, _, err := copyReleaseExecutable(t.Context(), self, incumbent); err != nil {
		t.Fatal(err)
	}
	sourceInfo, err := os.Stat(self)
	if err != nil {
		t.Fatal(err)
	}
	incumbentInfo, err := os.Stat(incumbent)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(sourceInfo, incumbentInfo) {
		t.Fatal("fixture executable shares the parent test binary's inode")
	}
}

func TestReleaseRunningImageFixtureChild(t *testing.T) {
	ready := os.Getenv(releaseImageFixtureReady)
	if ready == "" {
		t.Skip("running-image fixture runs in a child process")
	}
	if err := os.WriteFile(ready, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := io.Copy(io.Discard, os.Stdin); err != nil {
		t.Fatal(err)
	}
	grant := testReleaseActivationPermit("machine-a", "attempt-a")
	client := &HubClient{machineID: grant.Order.Machine, version: grant.Incumbent}
	got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: releaseCommandStatus, Permit: grant})
	wantSealed := os.Getenv(releaseImageFixtureReplace) != "true"
	event := "node.release.recovery_blocked"
	if wantSealed {
		event = "node.release.deferred"
	}
	if result := got.(releaseCommandResult); result.Receipt.Sealed != wantSealed || result.Receipt.Event != event {
		t.Fatalf("running-image STATUS = %+v, want %s sealed=%t", result, event, wantSealed)
	}
}

func TestReleaseReceiptReplayRequiresDurableDirectory(t *testing.T) {
	const fixture = "PANEWIRE_TEST_RELEASE_SYNC_FIXTURE"
	const faultDir = "PANEWIRE_TEST_RELEASE_SYNC_FAIL_DIR"
	if os.Getenv(fixture) == "" {
		runReleaseTestOverlay(t, "node_artifact_export.go", []string{fixture + "=1"}, func(code string) string {
			const entry = "func syncArtifactDirectory(dir string) error {\n"
			if strings.Count(code, entry) != 1 {
				t.Fatal("could not inject directory sync failure")
			}
			code = strings.Replace(code, "import (", "import (\n\t\"syscall\"", 1)
			return strings.Replace(code, entry, entry+"\tif os.Getenv(\""+faultDir+"\") == dir { return syscall.EIO }\n", 1)
		})
		return
	}
	for _, source := range []string{"staged intent", "outcome file"} {
		t.Run(source, func(t *testing.T) {
			store, intent := prepareReleaseStagedFixture(t)
			t.Setenv(nodeReleaseConfigEnv, writeReleaseDisabledConfig(t, store.root))
			client := &HubClient{machineID: intent.Grant.Order.Machine}
			var dir string
			if source == "staged intent" {
				intent.Phase = releaseTerminal
				intent.Events = []releaseActivationEvent{{Kind: "node.release.deferred", At: store.now()}}
				if err := store.writeHostIntent(intent); err != nil {
					t.Fatal(err)
				}
				dir = store.releaseDir()
			} else {
				if err := os.Remove(filepath.Join(store.releaseDir(), releaseHostIntentFile)); err != nil {
					t.Fatal(err)
				}
				if result := client.sealReleaseOutcome(store, intent.Grant, "node.release.deferred", ""); !result.Receipt.Sealed {
					t.Fatalf("outcome fixture publication = %+v", result)
				}
				dir = filepath.Dir(releaseAttemptRecordPath(store, intent.Grant.Order.Attempt))
			}
			run := func(action releaseCommandAction) releaseCommandResult {
				got, _ := client.runReleaseCommand(t.Context(), releaseCommandArgs{Action: action, Permit: intent.Grant})
				return got.(releaseCommandResult)
			}
			t.Run("sync fault", func(t *testing.T) {
				t.Setenv(faultDir, dir)
				for _, action := range []releaseCommandAction{releaseCommandPrepare, releaseCommandStatus, releaseCommandGrant} {
					if result := run(action); result.Receipt.Sealed {
						t.Errorf("%s sealed a receipt while directory sync failed: %+v", action, result)
					}
				}
			})
			t.Run("publication lock", func(t *testing.T) {
				_, unlock, err := tryArtifactStoreLock(filepath.Join(store.releaseDir(), releasePrepareLock))
				if err != nil {
					t.Fatal(err)
				}
				defer unlock()
				if result := run(releaseCommandStatus); result.Receipt.Sealed {
					t.Fatalf("STATUS bypassed the publication lock: %+v", result)
				}
			})
			if result := run(releaseCommandStatus); !result.Receipt.Sealed || result.Receipt.Event != "node.release.deferred" {
				t.Fatalf("STATUS after directory sync recovered = %+v", result)
			}
		})
	}
}
