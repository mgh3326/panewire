package panewire

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const releaseImageFixtureReady = "PANEWIRE_TEST_RELEASE_IMAGE_READY"

func TestReleaseStatusChecksRunningImageAfterReplacement(t *testing.T) {
	store, _, _ := currentReleaseDecisionFixture(t)
	ready := filepath.Join(store.root, "started")
	incumbent := filepath.Join(store.root, "incumbent")
	cmd := exec.CommandContext(t.Context(), incumbent, "-test.run=^TestReleaseRunningImageFixtureChild$")
	cmd.Env = append(cmd.Environ(), releaseImageFixtureReady+"="+ready, nodeReleaseConfigEnv+"="+writeReleaseDisabledConfig(t, store.root))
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
	replacement := filepath.Join(store.root, "replacement")
	if err := os.WriteFile(replacement, releaseArtifactTestScript(releaseArtifactTestTag), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacement, incumbent); err != nil {
		t.Fatal(err)
	}
	if err := proceed.Close(); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Wait(); err != nil {
		t.Fatalf("running-image fixture: %v\n%s", err, output.Bytes())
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
	if result := got.(releaseCommandResult); result.Receipt.Sealed || result.Receipt.Event != "node.release.recovery_blocked" {
		t.Fatalf("replaced executable settled STATUS: %+v", result)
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
