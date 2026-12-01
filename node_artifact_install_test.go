package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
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
	}{
		{name: "after_fast_forward", state: "recovered", marker: "target\n", fastForward: true},
		{name: "failed_post_install", state: "rolled_back", marker: "previous\n", fastForward: true, fail: true},
		{name: "before_fast_forward"},
		{name: "interrupted_rollback", state: "rolled_back", marker: "previous\n", interruptedRollback: true},
		{name: "unexpected_head", state: "refused:unexpected_head", unexpected: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newArtifactFixture(t)
			script := "echo target > installed\n"
			if tc.fail {
				script = "exit 7\n"
			}
			f.write(f.origin, "install.sh", script)
			target := f.commit("target")
			f.git(f.clone, "fetch", "origin", "main")
			intent := fmt.Sprintf(`{"artifact":"rstack","previous":"%s","target":"%s"}`, f.previous, target)
			if tc.interruptedRollback {
				intent = fmt.Sprintf(`{"artifact":"rstack","previous":"%s","target":"%s","install_rc":7}`, f.previous, target)
			}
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
			if tc.unexpected {
				f.git(f.clone, "commit", "--allow-empty", "-m", "local")
				wantHead = f.git(f.clone, "rev-parse", "HEAD")
				f.write(f.clone, "local", "keep")
			}
			artifactHostsConfig(t, "")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reports []artifactReport
			dialed := false
			restarted, err := NewHubClient(HubClientConfig{
				URL: "ws://127.0.0.1:1", AllowInsecureForTests: true, MachineID: "machine-a", Token: "test-token",
				SpawnConfigPath: filepath.Join(t.TempDir(), "missing.json"),
				Dial: func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
					dialed = true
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
			contents, err := os.ReadFile(filepath.Join(intentDir, "rstack.json"))
			if tc.unexpected {
				local, localErr := os.ReadFile(filepath.Join(f.clone, "local"))
				if err != nil || string(contents) != intent || localErr != nil || string(local) != "keep" {
					t.Fatalf("unexpected HEAD changed intent or local work: %q (%v), %q (%v)", contents, err, local, localErr)
				}
			} else if !os.IsNotExist(err) {
				t.Fatalf("intent was not cleared: %q (%v)", contents, err)
			}
		})
	}
}
