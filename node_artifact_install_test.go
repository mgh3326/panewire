package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/mgh3326/panewire/internal/fleet"
)

type artifactFixture struct {
	t                       *testing.T
	origin, clone, previous string
	client                  *HubClient
}

func newArtifactFixture(t *testing.T) *artifactFixture {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	// The fixture uses a physical config path even when TMPDIR is symlinked.
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(nodeResolvedPath(dir), "config"))
	f := &artifactFixture{t: t, origin: filepath.Join(dir, "origin"), clone: filepath.Join(dir, "clone"), client: &HubClient{now: time.Now}}
	if err := os.Mkdir(f.origin, 0700); err != nil {
		t.Fatal(err)
	}
	f.git(f.origin, "init", "-b", "main")
	f.git(f.origin, "config", "user.email", "artifact@example.invalid")
	f.git(f.origin, "config", "user.name", "Artifact Fixture")
	f.write(f.origin, "install.sh", "echo previous > installed\n")
	f.write(f.origin, "alpha/SKILL.md", "# Alpha\n\n## First section\nBefore.\n\n## Second section\nBefore.\n")
	f.previous = f.commit("initial")
	f.git(dir, "clone", f.origin, f.clone)
	f.git(f.clone, "config", "user.email", "artifact@example.invalid")
	f.git(f.clone, "config", "user.name", "Artifact Fixture")
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": {Dir: f.clone, Ref: "refs/heads/main", PostInstall: "sh install.sh", Timeout: 2 * time.Second}})
	return f
}

func (f *artifactFixture) git(dir string, args ...string) string {
	f.t.Helper()
	out, err := artifactGit(f.t.Context(), dir, args...)
	if err != nil {
		f.t.Fatalf("git %v: %v", args, err)
	}
	return out
}

func (f *artifactFixture) write(dir, file, contents string) {
	f.t.Helper()
	dst := filepath.Join(dir, file)
	if err := os.MkdirAll(filepath.Dir(dst), 0700); err != nil {
		f.t.Fatal(err)
	}
	if err := os.WriteFile(dst, []byte(contents), 0600); err != nil {
		f.t.Fatal(err)
	}
}

func (f *artifactFixture) commit(subject string) string {
	f.t.Helper()
	f.git(f.origin, "add", ".")
	f.git(f.origin, "commit", "-m", subject)
	return f.git(f.origin, "rev-parse", "HEAD")
}

func (f *artifactFixture) install(head string) artifactReport {
	f.t.Helper()
	args, _ := json.Marshal(artifactInstallArgs{Artifact: "rstack", Head: head})
	result, err := f.client.runNodeCommand(f.t.Context(), nodeCommandArtifactInstall, args)
	if err != "" {
		f.t.Fatal(err)
	}
	return result.(artifactReport)
}

func TestArtifactI1Undeclared(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.initArtifacts(nil)
	f.client.probeArtifacts(t.Context())
	if got := f.install(f.previous); got.State != "refused:undeclared" || len(f.client.artifactReports()) != 0 {
		t.Fatalf("undeclared artifact: %+v", got)
	}
	if _, err := os.Stat(filepath.Join(f.clone, "installed")); !os.IsNotExist(err) {
		t.Fatalf("install marker: %v", err)
	}
}

func TestArtifactI2RefusesLocalWork(t *testing.T) {
	for _, state := range []string{"dirty", "detached", "branch"} {
		t.Run(state, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "new", "next")
			head := f.commit("next")
			want := "refused:branch"
			switch state {
			case "dirty":
				f.write(f.clone, "untracked", "keep")
				want = "refused:dirty"
			case "detached":
				f.git(f.clone, "checkout", "--detach")
			case "branch":
				f.git(f.clone, "checkout", "-b", "other")
			}
			before := f.git(f.clone, "status", "--porcelain", "--branch")
			if got := f.install(head); got.State != want || f.git(f.clone, "rev-parse", "HEAD") != f.previous || f.git(f.clone, "status", "--porcelain", "--branch") != before {
				t.Fatalf("want %s with checkout unchanged, got %+v", want, got)
			}
		})
	}
}

func TestArtifactI3FastForward(t *testing.T) {
	t.Run("descendant", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "new", "next")
		head := f.commit("next")
		hooks := filepath.Join(f.clone, ".git", "hooks")
		f.git(f.clone, "config", "core.hooksPath", hooks)
		hook := filepath.Join(hooks, "post-merge")
		if err := os.WriteFile(hook, []byte("#!/bin/sh\ncp \"$XDG_STATE_HOME/panewire/artifact-intents/rstack.json\" \"$XDG_STATE_HOME/intent-at-merge\"\n"), 0700); err != nil {
			t.Fatal(err)
		}
		if got := f.install(head); got.State != "installed" || f.git(f.clone, "rev-parse", "HEAD") != head {
			t.Fatalf("install: %+v", got)
		}
		data, err := os.ReadFile(filepath.Join(os.Getenv("XDG_STATE_HOME"), "intent-at-merge"))
		var intent artifactInstallIntent
		if err != nil || json.Unmarshal(data, &intent) != nil || intent.Artifact != "rstack" || intent.Previous != f.previous || intent.Target != head {
			t.Fatalf("intent at merge: %s (%v)", data, err)
		}
		if _, err := os.Stat(artifactIntentPath(panewireStateDir(), "rstack")); !os.IsNotExist(err) {
			t.Fatalf("completed install intent: %v", err)
		}
	})
	t.Run("divergent", func(t *testing.T) {
		f := newArtifactFixture(t)
		f.write(f.origin, "remote", "remote")
		head := f.commit("remote")
		f.write(f.clone, "local", "local")
		f.git(f.clone, "add", ".")
		f.git(f.clone, "commit", "-m", "local")
		local := f.git(f.clone, "rev-parse", "HEAD")
		if got := f.install(head); got.State != "refused:not_fast_forward" || f.git(f.clone, "rev-parse", "HEAD") != local {
			t.Fatalf("divergent install: %+v", got)
		}
	})
}

func TestArtifactI4Rollback(t *testing.T) {
	for _, tc := range []struct {
		script string
		rc     int
	}{
		{"exit 7\n", 7},
		{"sleep 60\n", -1},
	} {
		t.Run(fmt.Sprint(tc.rc), func(t *testing.T) {
			f := newArtifactFixture(t)
			f.client.artifacts["rstack"].spec.Timeout = time.Second
			f.write(f.origin, "install.sh", tc.script)
			head := f.commit("broken")
			got := f.install(head)
			marker, err := os.ReadFile(filepath.Join(f.clone, "installed"))
			if got.State != "rolled_back" || got.InstallRC == nil || *got.InstallRC != tc.rc || got.RollbackRC == nil || *got.RollbackRC != 0 || got.InstalledHead != f.previous || f.git(f.clone, "rev-parse", "HEAD") != f.previous || err != nil || string(marker) != "previous\n" {
				t.Fatalf("rollback: %+v, marker %q (%v)", got, marker, err)
			}
		})
	}
}

func TestArtifactI8RolloutGolden(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "alpha/SKILL.md", "# Alpha\n\n## First section\nAfter.\n\n## Second section\nAfter.\n")
	head := f.commit("Update both sections")
	got := f.install(head)
	want := fmt.Sprintf("[rstack] ROLLOUT %.7s..%.7s | changed: alpha (SKILL.md: First section, Second section) | call Skill alpha again before its next use; the text you loaded is older | Update both sections", f.previous, head)
	if got.Notice != want {
		t.Fatalf("notice\n got: %s\nwant: %s", got.Notice, want)
	}
}

func TestArtifactI9KeepsCommandOutputOffWire(t *testing.T) {
	f := newArtifactFixture(t)
	const fakeSecret = "fake-private-sentinel"
	f.write(f.origin, "install.sh", "echo "+fakeSecret+"; echo "+fakeSecret+" >&2; exit 1\n")
	head := f.commit("broken")
	encoded, err := json.Marshal(f.install(head))
	if err != nil || bytes.Contains(encoded, []byte(fakeSecret)) || !bytes.Contains(encoded, []byte(`"install_rc":1`)) {
		t.Fatalf("report: %s (%v)", encoded, err)
	}
	f.write(f.origin, "install.sh", "exit 0\n")
	head = f.commit(strings.Repeat("한", 500))
	got := f.install(head)
	if len(got.Notice) > 1024 || !utf8.ValidString(got.Notice) {
		t.Fatalf("unbounded or invalid notice: %q", got.Notice)
	}
}

func TestArtifactStartupRecoversInstallIntent(t *testing.T) {
	for _, tc := range []struct {
		name, state, marker           string
		fastForward, fail, unexpected bool
		interruptedRollback           bool
		dirty, switched, busy         bool
		writesOutput                  bool
	}{
		{name: "after_fast_forward", state: "recovered", marker: "target\n", fastForward: true},
		{name: "failed_post_install", state: "rolled_back", marker: "previous\n", fastForward: true, fail: true},
		{name: "failed_installer_output", state: "rolled_back", marker: "previous\n", fastForward: true, fail: true, writesOutput: true},
		{name: "resume_rollback_with_output", state: "rolled_back", marker: "previous\n", fastForward: true, fail: true, writesOutput: true, interruptedRollback: true},
		{name: "before_fast_forward"},
		{name: "interrupted_rollback", state: "rolled_back", marker: "previous\n", interruptedRollback: true},
		{name: "unexpected_head", state: "refused:unexpected_head", unexpected: true},
		{name: "dirty_target", state: "refused:dirty", fastForward: true, dirty: true},
		{name: "different_branch", state: "refused:branch", fastForward: true, switched: true},
		{name: "busy_then_released", state: "recovered", marker: "target\n", fastForward: true, busy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newArtifactFixture(t)
			script := "echo target > installed\n"
			if tc.fail {
				script = "exit 7\n"
			}
			if tc.writesOutput {
				script = "echo diagnostic > build.log\n" + script
			}
			f.write(f.origin, "install.sh", script)
			target := f.commit("target")
			f.git(f.clone, "fetch", "origin", "main")
			intentFields := map[string]any{"artifact": "rstack", "previous": f.previous, "target": target,
				"ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone)}
			if tc.interruptedRollback {
				intentFields["install_rc"] = 7
			}
			raw, err := json.Marshal(intentFields)
			if err != nil {
				t.Fatal(err)
			}
			intent := string(raw)
			intentDir := filepath.Join(panewireStateDir(), "artifact-intents")
			f.write(intentDir, "rstack.json", intent)
			wantHead := f.previous
			if tc.fastForward {
				f.git(f.clone, "merge", "--ff-only", target)
				wantHead = target
				if tc.fail {
					wantHead = f.previous
				}
			}
			if tc.writesOutput && tc.interruptedRollback {
				f.write(f.clone, "build.log", "diagnostic\n")
			}
			if tc.unexpected {
				f.git(f.clone, "commit", "--allow-empty", "-m", "local")
				wantHead = f.git(f.clone, "rev-parse", "HEAD")
				f.write(f.clone, "local", "keep")
			}
			if tc.dirty {
				f.write(f.clone, "install.sh", "exit 7 # keep this local edit\n")
			}
			if tc.switched {
				f.git(f.clone, "checkout", "-b", "operator")
			}
			var unlock func()
			if tc.busy {
				path, err := nodeGitOpLockPath(f.clone)
				if err != nil {
					t.Fatal(err)
				}
				unlock, err = tryNodeGitOpLock(path)
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if unlock != nil {
						unlock()
					}
				}()
			}
			artifactHostsConfig(t, "")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reports []artifactReport
			dialed := false
			restarted, err := NewHubClient(HubClientConfig{
				URL: "ws://127.0.0.1:1", AllowInsecureForTests: true, MachineID: "machine-a", Token: "test-token",
				SpawnConfigPath: filepath.Join(t.TempDir(), "missing.json"),
				// Disable the unrelated spawn journal. Its asynchronous
				// startup can outlive Run and race TempDir cleanup.
				SpawnJournalDir: os.DevNull,
				Dial: func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
					dialed = true
					if unlock != nil {
						unlock()
						unlock = nil
						eventually(t, time.Second, "busy startup recovery", func() bool {
							f.client.probeArtifacts(ctx)
							reports := f.client.artifactReports()
							return len(reports) == 1 && reports[0].State == "recovered"
						})
					}
					reports = f.client.artifactReports()
					cancel()
					return nil, nil, context.Canceled
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			spec := f.client.artifacts["rstack"].spec
			f.client = restarted
			restarted.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
			restarted.Run(ctx)
			if !dialed {
				t.Fatal("startup did not reach the fake hub")
			}
			if tc.state != "" {
				if len(reports) != 1 || reports[0].State != tc.state || reports[0].InstalledHead != wantHead || !validArtifactReport(reports[0]) {
					t.Fatalf("startup reports %+v, want %s at %s", reports, tc.state, wantHead)
				}
			} else if len(reports) != 0 && (len(reports) != 1 || reports[0].State != "ready") {
				t.Fatalf("startup reported an install that did not start: %+v", reports)
			}
			if got := f.git(f.clone, "rev-parse", "HEAD"); got != wantHead {
				t.Fatalf("checkout HEAD %s, want %s", got, wantHead)
			}
			if marker, err := os.ReadFile(filepath.Join(f.clone, "installed")); tc.marker == "" && !os.IsNotExist(err) || tc.marker != "" && (err != nil || string(marker) != tc.marker) {
				t.Fatalf("install marker %q (%v), want %q", marker, err, tc.marker)
			}
			if tc.writesOutput {
				output, err := os.ReadFile(filepath.Join(f.clone, "build.log"))
				if err != nil || string(output) != "diagnostic\n" {
					t.Fatalf("rollback changed its noncolliding output: %q (%v)", output, err)
				}
			}
			contents, err := os.ReadFile(filepath.Join(intentDir, "rstack.json"))
			if tc.unexpected {
				local, localErr := os.ReadFile(filepath.Join(f.clone, "local"))
				if err != nil || string(contents) != intent || localErr != nil || string(local) != "keep" {
					t.Fatalf("unexpected HEAD changed intent or local work: %q (%v), %q (%v)", contents, err, local, localErr)
				}
			} else if tc.dirty || tc.switched {
				if err != nil || string(contents) != intent {
					t.Fatalf("refusal altered intent: %q (%v)", contents, err)
				}
				if tc.dirty && !strings.Contains(f.git(f.clone, "diff", "--", "install.sh"), "keep this local edit") {
					t.Fatal("recovery discarded a local edit")
				}
				if tc.switched && f.git(f.clone, "symbolic-ref", "HEAD") != "refs/heads/operator" {
					t.Fatal("recovery changed the operator branch")
				}
			} else if !os.IsNotExist(err) {
				t.Fatalf("intent was not cleared: %q (%v)", contents, err)
			}
		})
	}
}

func TestArtifactStartupReplaysCompletedReport(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo installed >> installed\n")
	target := f.commit("target")
	installed := f.install(target)
	if installed.State != "installed" {
		t.Fatalf("first installation: %+v", installed)
	}
	for _, active := range []bool{false, true} {
		if active {
			// Crash after the report is published and before intent cleanup.
			completedPath := artifactIntentPath(panewireStateDir(), "rstack") + ".report"
			saved, err := os.ReadFile(completedPath)
			if err != nil {
				t.Fatal(err)
			}
			var completed struct {
				Attempt string `json:"attempt"`
			}
			if err := json.Unmarshal(saved, &completed); err != nil {
				t.Fatal(err)
			}
			data, err := json.Marshal(map[string]string{"artifact": "rstack", "previous": f.previous,
				"target": target, "ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": completed.Attempt})
			if err != nil {
				t.Fatal(err)
			}
			f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
		}
		spec := f.client.artifacts["rstack"].spec
		f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
		f.client.recoverArtifactInstalls(t.Context())
		reports := f.client.artifactReports()
		if len(reports) != 1 || reports[0].State != installed.State || reports[0].Notice != installed.Notice || reports[0].InstalledHead != target {
			t.Fatalf("completed report was not replayed (active=%v): %+v", active, reports)
		}
		marker, err := os.ReadFile(filepath.Join(f.clone, "installed"))
		if err != nil || string(marker) != "installed\n" {
			t.Fatalf("completed installer ran again: %q (%v)", marker, err)
		}
	}
}

func TestArtifactStartupDoesNotReplayAnotherAttempt(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo run >> installed\n")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("first install: %+v", r)
	}
	if err := os.Remove(filepath.Join(f.clone, "installed")); err != nil {
		t.Fatal(err)
	}
	f.git(f.clone, "reset", "--hard", f.previous)
	data, err := json.Marshal(map[string]string{"artifact": "rstack", "previous": f.previous,
		"target": target, "ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": "second-attempt"})
	if err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
	f.git(f.clone, "merge", "--ff-only", target)
	spec := f.client.artifacts["rstack"].spec
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	f.client.recoverArtifactInstalls(t.Context())
	reports := f.client.artifactReports()
	marker, err := os.ReadFile(filepath.Join(f.clone, "installed"))
	if len(reports) != 1 || reports[0].State != "recovered" || err != nil || string(marker) != "run\n" {
		t.Fatalf("second attempt did not run: %+v, marker %q (%v)", reports, marker, err)
	}
}

func TestArtifactStartupDoesNotReplayAnotherCheckout(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("first install: %+v", r)
	}
	spec := f.client.artifacts["rstack"].spec
	spec.Dir = filepath.Join(t.TempDir(), "replacement")
	f.git(filepath.Dir(spec.Dir), "clone", f.origin, spec.Dir)
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	f.client.recoverArtifactInstalls(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 0 {
		t.Fatalf("old checkout result replayed onto replacement: %+v", reports)
	}
}

func TestArtifactPendingIntentRetriesAfterWorktreeClears(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo target > installed\n")
	target := f.commit("target")
	f.git(f.clone, "fetch", "origin", "main")
	f.git(f.clone, "merge", "--ff-only", target)
	data, err := json.Marshal(map[string]string{"artifact": "rstack", "previous": f.previous,
		"target": target, "ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": "active"})
	if err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
	f.write(f.clone, "local", "keep")
	f.client.recoverArtifactInstalls(t.Context())
	f.write(f.origin, "release", "next")
	next := f.commit("next")
	busy := f.install(next)
	if r := f.client.artifactReports()[0]; r.State != "refused:dirty" {
		t.Fatalf("new order replaced the recovery report: %+v", r)
	}
	if err := os.Remove(filepath.Join(f.clone, "local")); err != nil {
		t.Fatal(err)
	}
	f.client.probeArtifacts(t.Context())
	reports := f.client.artifactReports()
	if len(reports) != 1 || reports[0].State != "recovered" || reports[0].InstalledHead != target {
		t.Errorf("probe did not retry cleared recovery: %+v", reports)
	}
	if busy.State != "refused:busy" || busy.AttemptedHead != next {
		t.Errorf("new order was settled while intent remained: %+v", busy)
	}
}

func TestArtifactPendingWriteRetriesWithoutRepeatingInstaller(t *testing.T) {
	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprint(fail), func(t *testing.T) {
			f := newArtifactFixture(t)
			script := `journal="$XDG_STATE_HOME/panewire/artifact-intents"
mv "$journal" "$journal.saved"
touch "$journal"
echo run >> runs
`
			if fail {
				script += "exit 7\n"
			}
			f.write(f.origin, "install.sh", script)
			target := f.commit("target")
			got := f.install(target)
			if fail && (got.State != "rollback_failed" || f.git(f.clone, "rev-parse", "HEAD") != target) {
				t.Fatalf("reset before rollback phase was durable: %+v", got)
			}
			journal := filepath.Join(panewireStateDir(), "artifact-intents")
			if err := os.Remove(journal); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(journal+".saved", journal); err != nil {
				t.Fatal(err)
			}
			f.client.probeArtifacts(t.Context())
			if _, err := os.Stat(filepath.Join(journal, "rstack.json")); !os.IsNotExist(err) {
				t.Fatalf("retry left its intent pending: %v", err)
			}
			wantState := "installed"
			if fail {
				wantState = "rolled_back"
			}
			if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].State != wantState {
				t.Fatalf("write retry: %+v", reports)
			}
			if data, err := os.ReadFile(filepath.Join(f.clone, "runs")); err != nil || string(data) != "run\n" {
				t.Fatalf("installer repeated: %q (%v)", data, err)
			}
		})
	}
}

func TestArtifactCurrentDoesNotNeedIntentDirectory(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.artifacts["rstack"].intentPath = ""
	if report := f.install(f.previous); report.State != "current" {
		t.Fatalf("current head requires an intent directory: %+v", report)
	}
}

func TestArtifactStartupRecoveryStopsOnCancellation(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.artifacts["rstack"].spec.Timeout = 3 * time.Second
	f.write(f.origin, "install.sh", `output="${PANEWIRE_ARTIFACT_OUTPUT_DIR:-.}"
if test -f "$output/started"; then exit 0; fi
echo started > "$output/started"
exec sleep 30
`)
	target := f.commit("target")
	f.git(f.clone, "fetch", "origin", "main")
	f.git(f.clone, "merge", "--ff-only", target)
	data, err := json.Marshal(map[string]string{"artifact": "rstack", "previous": f.previous,
		"target": target, "ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": "active"})
	if err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		f.client.recoverArtifactInstalls(ctx)
		close(done)
	}()
	marker := filepath.Join(f.clone, ".git", "panewire-artifact-output", "active", "target", "started")
	started := waitUntil(time.Second, func() bool {
		if _, err := os.Stat(marker); err == nil {
			return true
		}
		// The reviewed head put the same marker in the checkout.
		_, err := os.Stat(filepath.Join(f.clone, "started"))
		return err == nil
	})
	cancel()
	prompt := waitUntil(time.Second, func() bool {
		select {
		case <-done:
			return true
		default:
			return false
		}
	})
	// The reviewed head can continue until its installer timeout. Let the
	// fixture exit cleanly before failing the prompt-cancellation assertion.
	<-done
	if !started || !prompt {
		t.Fatalf("startup recovery did not stop on cancellation (started=%v, prompt=%v)", started, prompt)
	}
	if f.git(f.clone, "rev-parse", "HEAD") != target {
		t.Fatal("canceled startup changed the checkout head")
	}
	if _, err := os.Stat(artifactIntentPath(panewireStateDir(), "rstack")); err != nil {
		t.Fatalf("canceled startup lost the intent: %v", err)
	}
	spec := f.client.artifacts["rstack"].spec
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	f.client.recoverArtifactInstalls(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].State != "recovered" {
		t.Fatalf("second startup did not recover the interrupted hook: %+v", reports)
	}
	if marker, err := os.ReadFile(marker); err != nil || string(marker) != "started\n" {
		t.Fatalf("attempt marker did not survive recovery: %q (%v)", marker, err)
	}

}

func TestArtifactRollbackPreservesStagedOnlyOperatorChange(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	f.git(f.clone, "fetch", "origin", "main")
	f.git(f.clone, "merge", "--ff-only", target)
	original, err := os.ReadFile(filepath.Join(f.clone, "install.sh"))
	if err != nil {
		t.Fatal(err)
	}
	f.write(f.clone, "install.sh", "echo staged-only\n")
	f.git(f.clone, "add", "--", "install.sh")
	f.write(f.clone, "install.sh", string(original))
	data, err := json.Marshal(map[string]any{"artifact": "rstack", "previous": f.previous, "target": target,
		"ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": "active",
		"phase": "target_recorded", "install_rc": 7})
	if err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
	f.client.recoverArtifactInstalls(t.Context())
	if head := f.git(f.clone, "rev-parse", "HEAD"); head != target || f.git(f.clone, "show", ":install.sh") != "echo staged-only" {
		t.Fatalf("rollback lost an operator's staged-only change (HEAD %s)", head)
	}
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].State != "held:tracked_changed" {
		t.Fatalf("rollback refusal: %+v", reports)
	}
}

func TestArtifactDoubleFailureFinalizesAndAllowsNewOrder(t *testing.T) {
	f := newArtifactFixture(t)
	spec := f.client.artifacts["rstack"].spec
	spec.PostInstall = "test -f good"
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	f.write(f.origin, "release", "bad")
	bad := f.commit("bad")
	if r := f.install(bad); r.State != "rolled_back" || r.InstallRC == nil || *r.InstallRC != 1 || r.RollbackRC == nil || *r.RollbackRC != 1 || r.InstalledHead != f.previous {
		t.Fatalf("failed installers did not record both results: %+v", r)
	}
	f.client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	f.client.recoverArtifactInstalls(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].State != "rolled_back" ||
		reports[0].InstallRC == nil || *reports[0].InstallRC != 1 || reports[0].RollbackRC == nil || *reports[0].RollbackRC != 1 {
		t.Fatalf("completed rollback did not replay both codes: %+v", reports)
	}
	f.write(f.origin, "good", "")
	good := f.commit("good")
	if r := f.install(good); r.State != "installed" || r.InstalledHead != good {
		t.Fatalf("prior rollback blocked a newer order: %+v", r)
	}
}

func TestArtifactRecordedTargetResultDoesNotRepeatHook(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo repeated > repeated\n")
	target := f.commit("target")
	f.git(f.clone, "fetch", "origin", "main")
	f.git(f.clone, "merge", "--ff-only", target)
	data, err := json.Marshal(map[string]any{"artifact": "rstack", "previous": f.previous, "target": target,
		"ref": "refs/heads/main", "checkout": nodeResolvedPath(f.clone), "attempt": "active",
		"phase": "target_recorded", "install_rc": 0})
	if err != nil {
		t.Fatal(err)
	}
	f.write(filepath.Join(panewireStateDir(), "artifact-intents"), "rstack.json", string(data))
	f.client.recoverArtifactInstalls(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].State != "recovered" || reports[0].Notice == "" {
		t.Fatalf("recorded result did not finish its notice: %+v", reports)
	}
	if _, err := os.Stat(filepath.Join(f.clone, "repeated")); !os.IsNotExist(err) {
		t.Fatalf("recorded successful hook ran again: %v", err)
	}
}

func TestArtifactOutputProvisioningPrecedesFastForward(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	outputParent := filepath.Join(f.clone, ".git", "panewire-artifact-output")
	if err := os.Mkdir(outputParent, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(outputParent, 0755); err != nil {
		t.Fatal(err)
	}
	report := f.install(target)
	head := f.git(f.clone, "rev-parse", "HEAD")
	_, intentErr := os.Stat(artifactIntentPath(panewireStateDir(), "rstack"))
	if report.State != "failed" || head != f.previous || !os.IsNotExist(intentErr) {
		t.Fatalf("unsafe output moved HEAD or left intent: head=%s report=%+v intent=%v", head, report, intentErr)
	}
}

func TestArtifactInstallRefusesUnsupportedConfig(t *testing.T) {
	for _, name := range []string{"in_tree_git_directory", "worktree_git_file", "configured_excludes", "empty_configured_excludes", "info_exclude_symlink", "case_variant_exclude_symlink", "info_exclude_via_tracked_symlink", "xdg_exclude_via_tracked_symlink", "xdg_directory_symlink", "local_config_include", "local_conditional_config_include", "other_home_alias", "worktree_config_enabled", "worktree_config", "global_config_include", "case_variant_global_config_include"} {
		t.Run(name, func(t *testing.T) {
			f := newArtifactFixture(t)
			gitDir := filepath.Join(f.clone, ".git")
			switch name {
			case "in_tree_git_directory":
				gitDir = filepath.Join(f.clone, "git-metadata")
				f.git(f.clone, "init", "--separate-git-dir", gitDir)
				f.write(gitDir, "info/exclude", "/git-metadata/\n")
			case "worktree_git_file":
				linked := filepath.Join(t.TempDir(), "linked")
				f.git(f.clone, "worktree", "add", "-b", "linked", linked)
				f.clone = linked
				f.client.artifacts["rstack"].spec.Dir = f.clone
				f.client.artifacts["rstack"].spec.Ref = "refs/heads/linked"
				gitDir = f.git(f.clone, "rev-parse", "--absolute-git-dir")
			case "configured_excludes", "empty_configured_excludes":
				var excludes string
				if name == "configured_excludes" {
					excludes = filepath.Join(t.TempDir(), "rules")
					f.write(filepath.Dir(excludes), filepath.Base(excludes), "# external rules\n")
				}
				f.git(f.clone, "config", "core.excludesFile", excludes)
			case "info_exclude_symlink", "case_variant_exclude_symlink":
				f.write(f.origin, "local-rules", "# tracked rules\n")
				f.previous = f.commit("tracked excludes")
				f.git(f.clone, "pull", "--ff-only")
				excludes := filepath.Join(f.clone, "local-rules")
				if name == "case_variant_exclude_symlink" {
					excludes = filepath.Join(filepath.Dir(f.clone), "CLONE", "local-rules")
					if _, err := os.Stat(excludes); os.IsNotExist(err) {
						t.Skip("checkout filesystem does not resolve case-variant path")
					} else if err != nil {
						t.Fatal(err)
					}
				}
				infoExclude := filepath.Join(gitDir, "info", "exclude")
				if err := os.Remove(infoExclude); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				if err := os.Symlink(excludes, infoExclude); err != nil {
					t.Fatal(err)
				}
			case "info_exclude_via_tracked_symlink":
				external := filepath.Join(t.TempDir(), "external-rules")
				f.write(filepath.Dir(external), filepath.Base(external), "# external rules\n")
				f.write(f.origin, "local-rules", "# tracked rules\n")
				link := filepath.Join(f.origin, "rules-link")
				if err := os.Symlink(external, link); err != nil {
					t.Fatal(err)
				}
				f.previous = f.commit("tracked link to external excludes")
				f.git(f.clone, "pull", "--ff-only")
				exclude := filepath.Join(gitDir, "info", "exclude")
				if err := os.Remove(exclude); err != nil && !os.IsNotExist(err) {
					t.Fatal(err)
				}
				if err := os.Symlink("../../rules-link", exclude); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(link); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("local-rules", link); err != nil {
					t.Fatal(err)
				}
			case "xdg_exclude_via_tracked_symlink", "xdg_directory_symlink":
				config := nodeResolvedPath(t.TempDir())
				t.Setenv("XDG_CONFIG_HOME", config)
				external := nodeResolvedPath(t.TempDir())
				f.write(external, "ignore", "# external rules\n")
				f.write(f.origin, "local-rules/ignore", "# tracked rules\n")
				link := filepath.Join(f.origin, "rules-link")
				if err := os.Symlink(external, link); err != nil {
					t.Fatal(err)
				}
				f.previous = f.commit("tracked link to external excludes")
				f.git(f.clone, "pull", "--ff-only")
				if name == "xdg_exclude_via_tracked_symlink" {
					if err := os.Mkdir(filepath.Join(config, "git"), 0700); err != nil {
						t.Fatal(err)
					}
					if err := os.Symlink(filepath.Join(f.clone, "rules-link", "ignore"), filepath.Join(config, "git", "ignore")); err != nil {
						t.Fatal(err)
					}
				} else if err := os.Symlink(filepath.Join(f.clone, "rules-link"), filepath.Join(config, "git")); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(link); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("local-rules", link); err != nil {
					t.Fatal(err)
				}
			case "local_config_include", "local_conditional_config_include":
				f.write(f.origin, "artifact.gitconfig", "# initially no excludes setting\n")
				f.previous = f.commit("tracked config include")
				f.git(f.clone, "pull", "--ff-only")
				key := "include.path"
				if name == "local_conditional_config_include" {
					key = "includeIf.onbranch:main.path"
				}
				f.git(f.clone, "config", "--local", key, "../artifact.gitconfig")
				f.write(f.origin, "artifact.gitconfig", "[core]\n excludesFile = rules\n")
			case "other_home_alias":
				home := nodeResolvedPath(t.TempDir())
				alias := filepath.Join(nodeResolvedPath(t.TempDir()), "home")
				if err := os.Symlink(home, alias); err != nil {
					t.Fatal(err)
				}
				t.Setenv("HOME", alias)
				t.Setenv("XDG_CONFIG_HOME", "")
			case "worktree_config_enabled":
				f.git(f.clone, "config", "--local", "extensions.worktreeConfig", "true")
			case "worktree_config", "global_config_include", "case_variant_global_config_include":
				f.write(f.origin, "artifact.gitconfig", "# initially no excludes setting\n")
				f.previous = f.commit("tracked config include")
				f.git(f.clone, "pull", "--ff-only")
				if name == "worktree_config" {
					f.git(f.clone, "config", "--local", "extensions.worktreeConfig", "true")
					f.git(f.clone, "config", "--worktree", "include.path", "../artifact.gitconfig")
				} else {
					home := nodeResolvedPath(t.TempDir())
					t.Setenv("HOME", home)
					includeDir := nodeResolvedPath(f.clone)
					if name == "case_variant_global_config_include" {
						includeDir = filepath.Join(filepath.Dir(includeDir), "CLONE")
						if _, err := os.Stat(includeDir); os.IsNotExist(err) {
							t.Skip("checkout filesystem does not resolve case-variant path")
						} else if err != nil {
							t.Fatal(err)
						}
					}
					includePath, err := filepath.Rel(home, filepath.Join(includeDir, "artifact.gitconfig"))
					if err != nil {
						t.Fatal(err)
					}
					f.write(home, ".gitconfig", fmt.Sprintf("[includeIf \"gitdir:%s/\"]\n path = %s\n", nodeResolvedPath(f.clone), includePath))
				}
				f.write(f.origin, "artifact.gitconfig", "[core]\n excludesFile = rules\n")
			}
			f.write(f.origin, "release", "target")
			target := f.commit("target")
			if name == "worktree_git_file" {
				f.git(f.origin, "update-ref", "refs/heads/linked", target)
			}
			beforeFetch, beforeFetchErr := os.ReadFile(filepath.Join(gitDir, "FETCH_HEAD"))

			report := f.install(target)
			head := f.git(f.clone, "rev-parse", "HEAD")
			_, intentErr := os.Stat(artifactIntentPath(panewireStateDir(), "rstack"))
			_, hookErr := os.Stat(filepath.Join(f.clone, "installed"))
			_, outputErr := os.Stat(filepath.Join(gitDir, "panewire-artifact-output"))
			afterFetch, afterFetchErr := os.ReadFile(filepath.Join(gitDir, "FETCH_HEAD"))
			if report.State != "refused:unsupported_config" || !validArtifactReport(report) ||
				head != f.previous || !os.IsNotExist(intentErr) || !os.IsNotExist(hookErr) || !os.IsNotExist(outputErr) ||
				os.IsNotExist(beforeFetchErr) != os.IsNotExist(afterFetchErr) || !bytes.Equal(beforeFetch, afterFetch) {
				t.Fatalf("unsupported config changed install state: head=%s want=%s report=%+v intent=%v hook=%v output=%v fetch=%q → %q",
					head, f.previous, report, intentErr, hookErr, outputErr, beforeFetch, afterFetch)
			}
		})
	}
}

func TestArtifactInstallAllowsOrdinaryXDGExcludes(t *testing.T) {
	f := newArtifactFixture(t)
	config := nodeResolvedPath(t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", config)
	f.write(config, "git/ignore", "/ignored.log\n")
	f.write(f.clone, "ignored.log", "keep\n")
	f.write(f.origin, "release", "target")
	target := f.commit("target")

	report := f.install(target)
	data, err := os.ReadFile(filepath.Join(f.clone, "ignored.log"))
	if report.State != "installed" || report.InstalledHead != target || err != nil || string(data) != "keep\n" {
		t.Fatalf("ordinary XDG excludes affected install: report=%+v ignored=%q (%v)", report, data, err)
	}
}

func TestArtifactInstallAllowsGlobalConditionalConfigInclude(t *testing.T) {
	f := newArtifactFixture(t)
	home := nodeResolvedPath(t.TempDir())
	t.Setenv("HOME", home)
	f.write(home, ".gitconfig", fmt.Sprintf("[includeIf \"gitdir:%s/\"]\n path = identity.gitconfig\n", nodeResolvedPath(f.clone)))
	f.write(home, "identity.gitconfig", "[user]\n signingKey = fixture\n")
	if value := f.git(f.clone, "config", "--get", "user.signingKey"); value != "fixture" {
		t.Fatalf("conditional Git include did not match the fixture: %q", value)
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if report := f.install(target); report.State != "installed" || report.InstalledHead != target {
		t.Fatalf("global Git config include prevented install: %+v", report)
	}
}

func TestArtifactInstallAllowsMacOSSystemVarAlias(t *testing.T) {
	if runtime.GOOS != "darwin" {
		t.Skip("macOS system /var alias")
	}
	link, err := os.Readlink("/var")
	if err != nil || (link != "private/var" && link != "/private/var") {
		t.Skip("host lacks the standard macOS /var alias")
	}
	if path := artifactSystemExcludesPath("/var/root/.config/git/ignore"); path != "/private/var/root/.config/git/ignore" {
		t.Fatalf("stock root excludes path: %q", path)
	}
	// Use the real system alias with an isolated HOME and no optional excludes.
	// The test never reads the real root user's Git configuration.
	home, ok := strings.CutPrefix(nodeResolvedPath(t.TempDir()), "/private/var/")
	if !ok {
		t.Skip("temporary directory is outside the macOS system /var alias")
	}
	f := newArtifactFixture(t)
	t.Setenv("HOME", "/var/"+home)
	t.Setenv("XDG_CONFIG_HOME", "")
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if report := f.install(target); report.State != "installed" || report.InstalledHead != target {
		t.Fatalf("macOS system /var alias prevented install: %+v", report)
	}
}

func TestArtifactStartupRefusesUnsupportedConfigWithoutChangingIntent(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	f.git(f.clone, "pull", "--ff-only")
	f.git(f.clone, "config", "core.excludesFile", "")
	a := f.client.artifacts["rstack"]
	intent := artifactInstallIntent{
		Phase: artifactPrepared, Artifact: "rstack", Attempt: "test-attempt",
		Previous: f.previous, Target: target, Ref: a.spec.Ref, Checkout: nodeResolvedPath(f.clone),
	}
	if err := writeArtifactRecord(a.intentPath, intent); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(a.intentPath)
	if err != nil {
		t.Fatal(err)
	}

	f.client.recoverArtifactInstalls(t.Context())
	reports := f.client.artifactReports()
	after, err := os.ReadFile(a.intentPath)
	head := f.git(f.clone, "rev-parse", "HEAD")
	_, hookErr := os.Stat(filepath.Join(f.clone, "installed"))
	if len(reports) != 1 || reports[0].State != "refused:unsupported_config" || !validArtifactReport(reports[0]) ||
		err != nil || !bytes.Equal(before, after) || head != target || !os.IsNotExist(hookErr) {
		t.Fatalf("unsupported recovery changed install state: head=%s reports=%+v intent=%v hook=%v", head, reports, err, hookErr)
	}
}

func TestArtifactRollbackIgnoresTargetOutputMarker(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.artifacts["rstack"].spec.PostInstall = `if test -f "$PANEWIRE_ARTIFACT_OUTPUT_DIR/deployed"; then exit 0; fi
touch "$PANEWIRE_ARTIFACT_OUTPUT_DIR/deployed"
sh install.sh`
	f.write(f.origin, "install.sh", "exit 7\n")
	target := f.commit("target")
	report := f.install(target)
	marker, err := os.ReadFile(filepath.Join(f.clone, "installed"))
	if report.State != "rolled_back" || report.RollbackRC == nil || *report.RollbackRC != 0 || err != nil || string(marker) != "previous\n" {
		t.Fatalf("rollback skipped previous hook after seeing target marker: report=%+v marker=%q (%v)", report, marker, err)
	}
}

func TestArtifactHookCanWriteAttemptOutput(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo done > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/result\"\n")
	target := f.commit("output only")
	report := f.install(target)
	if status := f.git(f.clone, "status", "--porcelain", "--untracked-files=all"); report.State != "installed" || status != "" {
		t.Fatalf("attempt-owned output prevented installation: report=%+v status=%q", report, status)
	}
	matches, err := filepath.Glob(filepath.Join(f.clone, ".git", "panewire-artifact-output", "*", "target", "result"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("attempt output: %v (%v)", matches, err)
	}
}

func TestArtifactRollbackHookTrackedChangeHoldsRecordedResult(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.artifacts["rstack"].spec.PostInstall = `if test -f target-only; then exit 7; fi
echo restored > alpha/SKILL.md
exit 5`
	f.write(f.origin, "target-only", "target")
	target := f.commit("target")
	report := f.install(target)
	if report.State != "held:tracked_changed" || report.InstalledHead != f.previous ||
		strings.Join(artifactTestChangedPaths(t, report), ",") != "alpha/SKILL.md" || report.RollbackRC == nil || *report.RollbackRC != 5 {
		t.Fatalf("rollback output did not hold the attempt: %+v", report)
	}
	f.git(f.clone, "restore", "--", "alpha/SKILL.md")
	f.client.probeArtifacts(t.Context())
	reports := f.client.artifactReports()
	if len(reports) != 1 || reports[0].State != "rolled_back" || reports[0].RollbackRC == nil || *reports[0].RollbackRC != 5 {
		t.Fatalf("cleared hold did not finalize the recorded rollback: %+v", reports)
	}
	if status := f.git(f.clone, "status", "--porcelain"); status != "" {
		t.Fatalf("clearing hold reran the rollback hook: %s", status)
	}
}
