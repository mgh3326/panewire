package panewire

import (
	"archive/tar"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/coder/websocket"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/teststate"
)

type artifactFixture struct {
	t                       *testing.T
	origin, clone, previous string
	client                  *HubClient
}

func newArtifactFixture(t *testing.T) *artifactFixture {
	t.Helper()
	dir := artifactTestStateDir(t)
	f := &artifactFixture{t: t, origin: filepath.Join(dir, "origin"), clone: filepath.Join(dir, "clone"), client: &HubClient{now: time.Now}}
	if err := os.Mkdir(f.origin, 0700); err != nil {
		t.Fatal(err)
	}
	f.git(f.origin, "init", "-b", "main")
	f.git(f.origin, "config", "user.email", "artifact@example.invalid")
	f.git(f.origin, "config", "user.name", "Artifact Fixture")
	f.write(f.origin, "install.sh", "echo previous > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/installed\"\n")
	f.write(f.origin, "skills/desk/SKILL.md", "# Desk\n")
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

func artifactTestStateDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("XDG_STATE_HOME", dir)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(dir, "config"))
	t.Cleanup(func() {
		if err := teststate.RemoveAll(filepath.Join(dir, "panewire", "artifacts")); err != nil {
			t.Error(err)
		}
	})
	return dir
}

func (f *artifactFixture) artifact() *nodeArtifact {
	return f.client.artifacts["rstack"]
}

// prepareVersions simulates the durable state immediately before a switch.
func (f *artifactFixture) prepareVersions(target string) artifactInstallIntent {
	f.t.Helper()
	a := f.artifact()
	ctx := f.t.Context()
	if err := makePrivateArtifactDir(a.store); err != nil {
		f.t.Fatal(err)
	}
	if err := a.prepareStore(ctx, f.origin, f.previous); err != nil {
		f.t.Fatal(err)
	}
	if _, err := a.storeGit(ctx, "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
		f.t.Fatal(err)
	}
	intent := artifactInstallIntent{Artifact: "rstack", Attempt: "test-attempt", Previous: f.previous, Target: target, Checkout: a.directory(), Ref: a.spec.Ref, Phase: artifactPrepared}
	for _, head := range []string{intent.Previous, intent.Target} {
		if err := a.exportArtifactVersion(ctx, head, intent.Attempt); err != nil {
			f.t.Fatal(err)
		}
	}
	return intent
}

func (f *artifactFixture) prepareSwitch(target string) artifactInstallIntent {
	f.t.Helper()
	intent := f.prepareVersions(target)
	if !f.artifact().adoptArtifact(f.t.Context(), intent) {
		f.t.Fatal("adoption fixture failed")
	}
	// Model a different transaction from first adoption.
	intent.Attempt = "test-update"
	return intent
}

func (f *artifactFixture) saveIntent(intent artifactInstallIntent) {
	f.t.Helper()
	if err := writeArtifactRecord(f.artifact().intentPath, intent); err != nil {
		f.t.Fatal(err)
	}
}

func (f *artifactFixture) restarted() *HubClient {
	f.t.Helper()
	c := &HubClient{now: time.Now}
	c.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": f.artifact().spec})
	return c
}

func artifactSnapshot(t *testing.T, root string) string {
	t.Helper()
	hash := sha256.New()
	err := filepath.WalkDir(root, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(root, name)
		if err != nil {
			return err
		}
		fmt.Fprintf(hash, "%q %v\n", rel, info.Mode())
		switch {
		case info.Mode().IsRegular():
			data, err := os.ReadFile(name)
			if err != nil {
				return err
			}
			fmt.Fprintf(hash, "%x\n", sha256.Sum256(data))
		case info.Mode()&os.ModeSymlink != 0:
			link, err := os.Readlink(name)
			if err != nil {
				return err
			}
			fmt.Fprintf(hash, "%q\n", link)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return fmt.Sprintf("%x", hash.Sum(nil))
}

func artifactLegacyPath(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Dir(dir))
	if err != nil {
		t.Fatal(err)
	}
	var saved []string
	for _, entry := range entries {
		if strings.HasPrefix(entry.Name(), filepath.Base(dir)+".legacy-") && entry.IsDir() {
			saved = append(saved, entry.Name())
		}
		if strings.HasPrefix(entry.Name(), filepath.Base(dir)+".panewire-") {
			t.Fatalf("temporary switch link remains: %s", entry.Name())
		}
	}
	if len(saved) != 1 {
		t.Fatalf("legacy copies: %v", saved)
	}
	return filepath.Join(filepath.Dir(dir), saved[0])
}

func TestArtifactWriteConfinement(t *testing.T) {
	for _, name := range []string{"clean", "tracked", "staged", "untracked", "ignored", "excludes", "include", "worktree_config", "assume_unchanged"} {
		t.Run(name, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "release", "target")
			target := f.commit("target")
			switch name {
			case "tracked":
				f.write(f.clone, "install.sh", "# keep unstaged\n")
			case "staged":
				f.write(f.clone, "install.sh", "# keep staged\n")
				f.git(f.clone, "add", "install.sh")
			case "untracked":
				f.write(f.clone, "operator.txt", "keep\n")
			case "ignored":
				f.write(f.clone, ".git/info/exclude", "/operator.txt\n")
				f.write(f.clone, "operator.txt", "keep\n")
			case "excludes":
				f.git(f.clone, "config", "core.excludesFile", "alpha/SKILL.md")
			case "include":
				f.write(f.origin, "identity.gitconfig", "# fixture\n")
				f.previous = f.commit("tracked config")
				f.git(f.clone, "pull", "--ff-only")
				f.git(f.clone, "config", "include.path", "../identity.gitconfig")
				f.write(f.origin, "release", "new\n")
				target = f.commit("target")
			case "worktree_config":
				f.git(f.clone, "config", "extensions.worktreeConfig", "true")
				f.git(f.clone, "config", "--worktree", "user.name", "Operator")
			case "assume_unchanged":
				f.git(f.clone, "update-index", "--assume-unchanged", "install.sh")
				f.write(f.clone, "install.sh", "# keep hidden edit\n")
			}
			before := artifactSnapshot(t, f.clone)
			parent, err := os.ReadDir(filepath.Dir(f.clone))
			if err != nil {
				t.Fatal(err)
			}
			baseline := make(map[string]bool)
			for _, entry := range parent {
				baseline[entry.Name()] = true
			}
			r := f.install(target)
			f.restarted().recoverArtifactInstalls(t.Context())
			legacy := f.clone
			if r.State == "installed" {
				legacy = artifactLegacyPath(t, f.clone)
			}
			after, err := os.ReadDir(filepath.Dir(f.clone))
			if err != nil {
				t.Fatal(err)
			}
			for _, entry := range after {
				if !baseline[entry.Name()] && entry.Name() != "panewire" && entry.Name() != filepath.Base(legacy) {
					t.Fatalf("unexpected path outside state: %s", entry.Name())
				}
			}
			if current := artifactSnapshot(t, legacy); current != before {
				t.Fatalf("legacy tree changed: %s != %s", current, before)
			}
			if name == "clean" && r.State != "installed" {
				t.Fatalf("clean legacy clone did not adopt: %+v", r)
			}
		})
	}
}

func TestArtifactLayoutRefusals(t *testing.T) {
	for _, name := range []string{"absent", "file", "foreign_link", "git_file"} {
		t.Run(name, func(t *testing.T) {
			f := newArtifactFixture(t)
			if err := os.Rename(f.clone, f.clone+"-fixture"); err != nil {
				t.Fatal(err)
			}
			switch name {
			case "file":
				f.write(filepath.Dir(f.clone), filepath.Base(f.clone), "operator file")
			case "foreign_link":
				if err := os.Symlink(f.clone+"-fixture", f.clone); err != nil {
					t.Fatal(err)
				}
			case "git_file":
				f.write(f.clone, ".git", "gitdir: ../clone-fixture/.git\n")
			}
			f.write(f.origin, "release", "release")
			target := f.commit("target")
			root := filepath.Dir(f.clone)
			before := artifactSnapshot(t, root)
			if r := f.install(target); r.State != "refused:unsupported_config" || artifactSnapshot(t, root) != before {
				t.Fatalf("invalid layout changed: %+v", r)
			}
		})
	}
}

func TestArtifactAdoptsLegacyClone(t *testing.T) {
	f := newArtifactFixture(t)
	link := filepath.Join(t.TempDir(), "desk")
	if err := os.Symlink(filepath.Join(f.clone, "skills", "desk"), link); err != nil {
		t.Fatal(err)
	}
	before := artifactSnapshot(t, f.clone)
	f.write(f.origin, "release", "target")
	head := f.commit("target")
	r := f.install(head)
	if r.State != "installed" || f.artifact().installedHead() != head {
		t.Fatalf("install: %+v", r)
	}
	legacy := artifactLegacyPath(t, f.clone)
	if artifactSnapshot(t, legacy) != before {
		t.Fatal("legacy bytes changed")
	}
	if data, err := os.ReadFile(filepath.Join(link, "SKILL.md")); err != nil || string(data) != "# Desk\n" {
		t.Fatalf("existing stable link: %q %v", data, err)
	}
}

func TestArtifactAdoptionRefusesDivergentCommit(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "remote", "new")
	target := f.commit("target")
	f.write(f.clone, "local", "keep")
	f.git(f.clone, "add", ".")
	f.git(f.clone, "commit", "-m", "local work")
	before := artifactSnapshot(t, f.clone)
	if r := f.install(target); r.State != "refused:not_fast_forward" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("divergence: %+v", r)
	}
}

func TestArtifactAdoptionRespectsExistingCheckoutLock(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	lock, err := nodeGitOpLockPath(f.clone)
	if err != nil {
		t.Fatal(err)
	}
	release, err := tryNodeGitOpLock(lock)
	if err != nil {
		t.Fatal(err)
	}
	before := artifactSnapshot(t, f.clone)
	report := f.install(target)
	release()
	if report.State != "refused:busy" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("adoption ignored legacy lock: %+v", report)
	}
	if report := f.install(target); report.State != "installed" {
		t.Fatalf("adoption after lock release: %+v", report)
	}
}

func TestArtifactAdoptionRecoversBetweenRenames(t *testing.T) {
	for _, stage := range []string{"before_rename", "between_renames", "after_link"} {
		t.Run(stage, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "release", "target")
			intent := f.prepareVersions(f.commit("target"))
			a := f.artifact()
			before := artifactSnapshot(t, f.clone)
			intent.Phase = artifactAdopting
			intent.Legacy = f.clone + ".legacy-" + intent.Attempt
			f.saveIntent(intent)
			saved := f.clone
			if stage != "before_rename" {
				if err := os.Rename(f.clone, intent.Legacy); err != nil {
					t.Fatal(err)
				}
				saved = intent.Legacy
			}
			if stage == "after_link" {
				if err := a.switchArtifactVersion(intent, "", intent.Previous); err != nil {
					t.Fatal(err)
				}
			}
			client := f.restarted()
			client.recoverArtifactInstalls(t.Context())
			if a.hasArtifactIntent() || artifactSnapshot(t, saved) != before || len(client.artifactReports()) != 0 {
				t.Fatalf("adoption recovery: pending=%v reports=%+v", a.hasArtifactIntent(), client.artifactReports())
			}
			if stage != "before_rename" && a.installedHead() != intent.Previous {
				t.Fatal("missing installed link after adoption recovery")
			}
		})
	}
}

func TestArtifactStartupRecoversInstallIntent(t *testing.T) {
	ok, failed := 0, 7
	for _, tc := range []struct {
		name, want, hook string
		phase            artifactInstallPhase
		target, busy     bool
		install, roll    *int
	}{
		{name: "before_switch", phase: artifactPrepared},
		{name: "after_switch", phase: artifactPrepared, target: true, want: "recovered", hook: "target"},
		{name: "during_hook", phase: artifactTargetStarted, target: true, want: "recovered", hook: "target"},
		{name: "after_hook_recorded", phase: artifactTargetRecorded, target: true, install: &ok, want: "recovered"},
		{name: "failed_hook_recorded", phase: artifactTargetRecorded, target: true, install: &failed, want: "rolled_back", hook: "previous"},
		{name: "during_rollback_switch", phase: artifactRollbackStarted, target: true, install: &failed, want: "rolled_back", hook: "previous"},
		{name: "after_rollback_switch", phase: artifactRollbackStarted, install: &failed, want: "rolled_back", hook: "previous"},
		{name: "after_rollback_hook", phase: artifactRollbackRecorded, install: &failed, roll: &ok, want: "rolled_back"},
		{name: "unexpected_head", phase: artifactPrepared, want: "refused:unexpected_head"},
		{name: "busy_then_released", phase: artifactPrepared, target: true, busy: true, want: "recovered", hook: "target"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "install.sh", "echo target > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/installed\"\n")
			target := f.commit("target")
			legacyBefore := artifactSnapshot(t, f.clone)
			intent := f.prepareSwitch(target)
			a := f.artifact()
			intent.Phase, intent.InstallRC, intent.RollbackRC = tc.phase, tc.install, tc.roll
			f.saveIntent(intent)
			if tc.target {
				if err := a.switchArtifactVersion(intent, intent.Previous, intent.Target); err != nil {
					t.Fatal(err)
				}
			}
			if tc.name == "during_rollback_switch" {
				if err := os.Symlink(a.version(intent.Previous), f.clone+".panewire-"+intent.Attempt); err != nil {
					t.Fatal(err)
				}
			}
			if tc.name == "unexpected_head" {
				if err := os.Remove(f.clone); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(f.origin, f.clone); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var unlock func()
			if tc.busy {
				var err error
				unlock, err = a.artifactLock()
				if err != nil {
					t.Fatal(err)
				}
				defer func() {
					if unlock != nil {
						unlock()
					}
				}()
			}
			var reports []artifactReport
			dialed := false
			restarted, err := NewHubClient(HubClientConfig{
				URL: "ws://127.0.0.1:1", AllowInsecureForTests: true, MachineID: "machine-a", Token: "test-token",
				SpawnConfigPath: filepath.Join(t.TempDir(), "missing.json"),
				// The artifact fixture has no spawn journal to recover.
				SpawnJournalDir: os.DevNull,
				Dial: func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error) {
					dialed = true
					if unlock != nil {
						unlock()
						unlock = nil
						eventually(t, time.Second, "busy install recovered", func() bool {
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
			restarted.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": a.spec})
			f.client = restarted
			restarted.Run(ctx)
			if !dialed {
				t.Fatal("startup did not reach fake hub")
			}
			if tc.want != "" && (len(reports) != 1 || reports[0].State != tc.want || !validArtifactReport(reports[0])) {
				t.Fatalf("startup reports %+v, want %s", reports, tc.want)
			}
			if tc.want == "" && len(reports) != 0 && (len(reports) != 1 || reports[0].State != "ready") {
				t.Fatalf("pre-switch interruption reported an install: %+v", reports)
			}
			wantHead := intent.Previous
			if tc.want == "recovered" {
				wantHead = intent.Target
			}
			if tc.name == "unexpected_head" {
				wantHead = ""
				if path, err := os.Readlink(f.clone); err != nil || path != f.origin {
					t.Fatalf("unexpected link changed: %q %v", path, err)
				}
			}
			if a.installedHead() != wantHead || a.hasArtifactIntent() != (tc.name == "unexpected_head") {
				t.Fatalf("head=%s want=%s pending=%v", a.installedHead(), wantHead, a.hasArtifactIntent())
			}
			for _, phase := range []string{"target", "rollback"} {
				want := ""
				if phase == "target" && tc.hook == "target" || phase == "rollback" && tc.hook == "previous" {
					want = tc.hook + "\n"
				}
				output := filepath.Join(a.store, "attempts", intent.Attempt, phase, "installed")
				data, err := os.ReadFile(output)
				if string(data) != want || want == "" && !os.IsNotExist(err) || want != "" && err != nil {
					t.Fatalf("%s hook output: %q (%v), want %q", phase, data, err, want)
				}
			}
			if artifactSnapshot(t, artifactLegacyPath(t, f.clone)) != legacyBefore {
				t.Fatal("recovery changed the saved legacy clone")
			}
			if _, err := os.Lstat(f.clone + ".panewire-" + intent.Attempt); !os.IsNotExist(err) {
				t.Fatalf("abandoned switch link: %v", err)
			}
		})
	}
}

func TestArtifactRecoveryUsesJournalAndLink(t *testing.T) {
	for _, scenario := range []string{"nested_include", "tracked_symlink_hop"} {
		t.Run(scenario, func(t *testing.T) {
			f := newArtifactFixture(t)
			home := nodeResolvedPath(t.TempDir())
			t.Setenv("HOME", home)
			f.write(f.origin, "rules/identity.gitconfig", "# initially no excludes setting\n")
			if scenario == "nested_include" {
				f.write(home, ".gitconfig", "[include]\n path = identity.gitconfig\n")
				f.write(home, "identity.gitconfig", fmt.Sprintf("[include]\n path = %s\n", filepath.Join(f.clone, "rules", "identity.gitconfig")))
			} else {
				external := nodeResolvedPath(t.TempDir())
				f.write(external, "identity.gitconfig", "# outside excludes\n")
				if err := os.Symlink(external, filepath.Join(f.origin, "rules-link")); err != nil {
					t.Fatal(err)
				}
				f.write(home, ".gitconfig", fmt.Sprintf("[include]\n path = %s\n", filepath.Join(f.clone, "rules-link", "identity.gitconfig")))
			}
			f.previous = f.commit("initial include")
			f.git(f.clone, "pull", "--ff-only")
			f.write(f.origin, "rules/identity.gitconfig", "[core]\n excludesFile = rules\n")
			if scenario == "tracked_symlink_hop" {
				link := filepath.Join(f.origin, "rules-link")
				if err := os.Remove(link); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("rules", link); err != nil {
					t.Fatal(err)
				}
			}
			intent := f.prepareSwitch(f.commit("change include dependency"))
			a := f.artifact()
			f.saveIntent(intent)
			if err := a.switchArtifactVersion(intent, intent.Previous, intent.Target); err != nil {
				t.Fatal(err)
			}
			if value, err := a.storeGit(t.Context(), "config", "--get", "core.excludesFile"); err != nil || value != "rules" {
				t.Fatalf("fixture did not change Git configuration: %q (%v)", value, err)
			}
			legacy := artifactLegacyPath(t, f.clone)
			before := artifactSnapshot(t, legacy)
			client := f.restarted()
			client.recoverArtifactInstalls(t.Context())
			reports := client.artifactReports()
			if len(reports) != 1 || reports[0].State != "recovered" || reports[0].InstalledHead != intent.Target || a.hasArtifactIntent() ||
				artifactSnapshot(t, legacy) != before {
				t.Fatalf("recovery depended on Git configuration: %+v pending=%v", reports, a.hasArtifactIntent())
			}
		})
	}
}

func TestArtifactSwitchAtomic(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	intent := f.prepareSwitch(f.commit("target"))
	a := f.artifact()
	stop := make(chan struct{})
	started := make(chan struct{}, 3)
	failures := make(chan error, 3)
	var readers sync.WaitGroup
	for range cap(started) {
		readers.Go(func() {
			started <- struct{}{}
			for {
				select {
				case <-stop:
					return
				default:
					if _, err := os.Stat(filepath.Join(f.clone, "install.sh")); err != nil {
						failures <- err
						return
					}
				}
			}
		})
	}
	defer func() {
		close(stop)
		readers.Wait()
	}()
	for range cap(started) {
		<-started
	}
	from, to := intent.Previous, intent.Target
	for range 100 {
		if err := a.switchArtifactVersion(intent, from, to); err != nil {
			t.Fatal(err)
		}
		from, to = to, from
		select {
		case err := <-failures:
			t.Fatalf("reader lost installed version: %v", err)
		default:
		}
	}
}

func TestArtifactExportMatchesGitTree(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, ".gitattributes", "skipped export-ignore\nsubst export-subst\n")
	f.write(f.origin, "skipped", "must be exported\n")
	f.write(f.origin, "subst", "$Format:%H$\n")
	f.write(f.origin, "bin/tool", "#!/bin/sh\n")
	if err := os.Chmod(filepath.Join(f.origin, "bin/tool"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../bin/tool", filepath.Join(f.origin, "alpha", "tool")); err != nil {
		t.Fatal(err)
	}
	target := f.commit("tree with modes")
	f.prepareVersions(target)
	want := make(map[string]string)
	for row := range strings.SplitSeq(f.git(f.origin, "ls-tree", "-r", "-z", target), "\x00") {
		meta, name, ok := strings.Cut(row, "\t")
		if ok {
			mode, _, _ := strings.Cut(meta, " ")
			want[name] = mode
		}
	}
	version := f.artifact().version(target)
	if err := filepath.WalkDir(version, func(name string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(version, name)
		if err != nil {
			return err
		}
		if entry.IsDir() {
			if info.Mode().Perm() != 0555 || entry.Name() == ".git" {
				return fmt.Errorf("export directory %s mode %v", rel, info.Mode())
			}
			return nil
		}
		mode := want[rel]
		delete(want, rel)
		switch mode {
		case "100644", "100755":
			perm := os.FileMode(0444)
			if mode == "100755" {
				perm = 0555
			}
			if !info.Mode().IsRegular() || info.Mode().Perm() != perm {
				return fmt.Errorf("export file %s mode %v, want %o", rel, info.Mode(), perm)
			}
		case "120000":
			link, err := os.Readlink(name)
			if err != nil || link != f.git(f.origin, "show", target+":"+rel) {
				return fmt.Errorf("export symlink %s = %q (%v)", rel, link, err)
			}
		default:
			return fmt.Errorf("unexpected export entry %s", rel)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if len(want) != 0 {
		t.Fatalf("missing archive entries: %v", want)
	}
	if data, err := os.ReadFile(filepath.Join(version, "subst")); err != nil || string(data) != "$Format:%H$\n" {
		t.Fatalf("archive substituted contents: %q (%v)", data, err)
	}
}

func TestArtifactCanceledExportDoesNotPublishVersion(t *testing.T) {
	f := newArtifactFixture(t)
	a := f.artifact()
	if err := makePrivateArtifactDir(a.store); err != nil {
		t.Fatal(err)
	}
	var fragment bytes.Buffer
	writer := tar.NewWriter(&fragment)
	if err := writer.WriteHeader(&tar.Header{Name: "install.sh", Mode: 0644, Size: 1}); err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Write([]byte("x")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	f.write(a.store, "archive-fragment", fragment.String())
	f.write(a.store, "git", "#!/bin/sh\ncat archive-fragment\nexec sleep 30\n")
	if err := os.Chmod(filepath.Join(a.store, "git"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", a.store+string(os.PathListSeparator)+os.Getenv("PATH"))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.exportArtifactVersion(ctx, f.previous, "interrupted") }()
	started := waitUntil(time.Second, func() bool {
		_, err := os.Stat(filepath.Join(a.store, "tmp", "interrupted", "install.sh"))
		return err == nil
	})
	cancel()
	err := <-done
	if !started || err == nil {
		t.Fatalf("export interruption: started=%v error=%v", started, err)
	}
	entries, err := os.ReadDir(filepath.Join(a.store, "versions"))
	if err != nil || len(entries) != 0 {
		t.Fatalf("incomplete archive published: %v (%v)", entries, err)
	}
}

func TestArtifactHookEnvironment(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", `test -L "$PANEWIRE_ARTIFACT_DIR" || exit 2
printf '%s\n' "$(pwd -P)" "$PANEWIRE_ARTIFACT_DIR" "$PANEWIRE_ARTIFACT_OUTPUT_DIR" > "$PANEWIRE_ARTIFACT_OUTPUT_DIR/result"
`)
	target := f.commit("hook paths")
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("install: %+v", r)
	}
	a := f.artifact()
	matches, err := filepath.Glob(filepath.Join(a.store, "attempts", "*", "target", "result"))
	if err != nil || len(matches) != 1 {
		t.Fatalf("hook output: %v (%v)", matches, err)
	}
	data, err := os.ReadFile(matches[0])
	want := []string{nodeResolvedPath(a.version(target)), f.clone, filepath.Dir(matches[0]), ""}
	if err != nil || !slices.Equal(strings.Split(string(data), "\n"), want) {
		t.Fatalf("hook environment: %q (%v), want %v", data, err, want)
	}
}

func TestArtifactRetainsCurrentPreviousAndTwoOlder(t *testing.T) {
	f := newArtifactFixture(t)
	heads := []string{f.previous}
	for i := 1; i <= 6; i++ {
		f.write(f.origin, "release", fmt.Sprint(i))
		head := f.commit(fmt.Sprintf("release %d", i))
		if r := f.install(head); r.State != "installed" || r.Previous != heads[len(heads)-1] {
			t.Fatalf("release %d: %+v", i, r)
		}
		heads = append(heads, head)
	}
	a := f.artifact()
	versions, err := os.ReadDir(filepath.Join(a.store, "versions"))
	if err != nil || len(versions) != 4 {
		t.Fatalf("retained %d versions: %v", len(versions), err)
	}
	for i, head := range heads {
		_, err := os.Lstat(a.version(head))
		if i < len(heads)-4 && !os.IsNotExist(err) || i >= len(heads)-4 && err != nil {
			t.Fatalf("retention for release %d: %v", i, err)
		}
	}
}

func TestArtifactDoubleFailureFinalizesAndAllowsNewOrder(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "exit 5\n")
	f.previous = f.commit("failed rollback hook")
	f.git(f.clone, "pull", "--ff-only")
	f.write(f.origin, "install.sh", "exit 7\n")
	target := f.commit("failed target hook")
	got := f.install(target)
	if got.State != "rolled_back" || got.InstallRC == nil || *got.InstallRC != 7 || got.RollbackRC == nil || *got.RollbackRC != 5 || f.artifact().installedHead() != f.previous {
		t.Fatalf("rollback outcome: %+v", got)
	}
	f.client = f.restarted()
	f.client.recoverArtifactInstalls(t.Context())
	reports := f.client.artifactReports()
	if len(reports) != 1 || reports[0].State != "rolled_back" || reports[0].RollbackRC == nil || *reports[0].RollbackRC != 5 {
		t.Fatalf("replayed outcome: %+v", reports)
	}
	f.write(f.origin, "install.sh", "exit 0\n")
	if r := f.install(f.commit("fixed hook")); r.State != "installed" {
		t.Fatalf("new order: %+v", r)
	}
}

func TestArtifactI4RollbackOnDeadline(t *testing.T) {
	f := newArtifactFixture(t)
	f.artifact().spec.Timeout = time.Second
	f.write(f.origin, "install.sh", "exec sleep 60\n")
	head := f.commit("slow hook")
	r := f.install(head)
	if r.State != "rolled_back" || r.InstallRC == nil || *r.InstallRC != -1 || r.RollbackRC == nil || *r.RollbackRC != 0 || f.artifact().installedHead() != f.previous {
		t.Fatalf("deadline rollback: %+v", r)
	}
}

func TestArtifactStartupRecoveryStopsOnCancellation(t *testing.T) {
	f := newArtifactFixture(t)
	f.artifact().spec.Timeout = 3 * time.Second
	f.write(f.origin, "install.sh", `output="$PANEWIRE_ARTIFACT_OUTPUT_DIR"
if test -f "$output/started"; then exit 0; fi
echo started > "$output/started"
exec sleep 30
`)
	intent := f.prepareSwitch(f.commit("slow target"))
	a := f.artifact()
	if err := a.switchArtifactVersion(intent, intent.Previous, intent.Target); err != nil {
		t.Fatal(err)
	}
	f.saveIntent(intent)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		f.client.recoverArtifactInstalls(ctx)
	}()
	marker := filepath.Join(a.store, "attempts", intent.Attempt, "target", "started")
	started := waitUntil(time.Second, func() bool {
		_, err := os.Stat(marker)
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
	<-done
	if !started || !prompt || !a.hasArtifactIntent() || a.installedHead() != intent.Target {
		t.Fatalf("canceled recovery: started=%v prompt=%v pending=%v head=%s", started, prompt, a.hasArtifactIntent(), a.installedHead())
	}
	restarted := f.restarted()
	restarted.recoverArtifactInstalls(t.Context())
	if reports := restarted.artifactReports(); len(reports) != 1 || reports[0].State != "recovered" || a.hasArtifactIntent() {
		t.Fatalf("second recovery: %+v", reports)
	}
}

func TestArtifactPendingWriteRetriesWithoutRepeatingInstaller(t *testing.T) {
	f := newArtifactFixture(t)
	a := f.artifact()
	f.write(f.origin, "install.sh", "echo called >> \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/calls\"\n")
	target := f.commit("target")
	if err := os.MkdirAll(a.intentPath+".report", 0700); err != nil {
		t.Fatal(err)
	}
	r := f.install(target)
	if r.State != "installed" || !a.hasArtifactIntent() {
		t.Fatalf("report failure lost intent: %+v", r)
	}
	if err := os.Remove(a.intentPath + ".report"); err != nil {
		t.Fatal(err)
	}
	client := f.restarted()
	client.recoverArtifactInstalls(t.Context())
	reports := client.artifactReports()
	if len(reports) != 1 || reports[0].State != "installed" || a.hasArtifactIntent() {
		t.Fatalf("report retry: %+v", reports)
	}
	paths, err := filepath.Glob(filepath.Join(a.store, "attempts", "*", "target", "calls"))
	if err != nil || len(paths) != 1 {
		t.Fatalf("installer calls: %v (%v)", paths, err)
	}
	if data, err := os.ReadFile(paths[0]); err != nil || string(data) != "called\n" {
		t.Fatalf("installer repeated: %q (%v)", data, err)
	}
}

func TestArtifactStartupDoesNotReplayAnotherAttempt(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "echo called > \"$PANEWIRE_ARTIFACT_OUTPUT_DIR/calls\"\n")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("initial install: %+v", r)
	}
	a := f.artifact()
	intent := artifactInstallIntent{Artifact: "rstack", Attempt: "second", Previous: f.previous, Target: target, Checkout: a.directory(), Ref: a.spec.Ref, Phase: artifactPrepared}
	f.saveIntent(intent)
	f.restarted().recoverArtifactInstalls(t.Context())
	if calls, err := os.ReadFile(filepath.Join(a.store, "attempts", intent.Attempt, "target", "calls")); err != nil || string(calls) != "called\n" {
		t.Fatalf("different attempt did not run: %q (%v)", calls, err)
	}
}

func TestArtifactStartupDoesNotReplayAnotherCheckout(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	head := f.commit("target")
	if r := f.install(head); r.State != "installed" {
		t.Fatalf("initial install: %+v", r)
	}
	a := f.artifact()
	spec := a.spec
	spec.Dir = filepath.Join(t.TempDir(), "another")
	if err := os.Symlink(a.version(head), spec.Dir); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{now: time.Now}
	client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
	client.recoverArtifactInstalls(t.Context())
	if reports := client.artifactReports(); len(reports) != 0 {
		t.Fatalf("replayed another checkout's report: %+v", reports)
	}
}

func TestArtifactCurrentDoesNotNeedIntentDirectory(t *testing.T) {
	f := newArtifactFixture(t)
	f.artifact().intentPath = ""
	if report := f.install(f.previous); report.State != "current" {
		t.Fatalf("current head requires an intent directory: %+v", report)
	}
}
