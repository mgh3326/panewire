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
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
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

func (f *artifactFixture) advanceRolloutClock() {
	a := f.artifact()
	next := a.now().Add(time.Minute)
	a.now = func() time.Time { return next }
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
	f.advanceRolloutClock()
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
				if runtime.GOOS == "darwin" || runtime.GOOS == "linux" {
					sibling := f.clone + ".prev"
					if link, err := os.Readlink(sibling); err != nil || link != f.artifact().version(r.Previous) {
						t.Fatalf("displaced link = %q, %v", link, err)
					}
					baseline[filepath.Base(sibling)] = true
				}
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
			if name == "assume_unchanged" && (r.State != "refused:dirty" || !f.artifact().legacyLayout()) {
				t.Fatalf("adoption hid an assume-unchanged edit: %+v", r)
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
			home := fleet.ResolvedPath(t.TempDir())
			t.Setenv("HOME", home)
			f.write(f.origin, "rules/identity.gitconfig", "# initially no excludes setting\n")
			if scenario == "nested_include" {
				f.write(home, ".gitconfig", "[include]\n path = identity.gitconfig\n")
				f.write(home, "identity.gitconfig", fmt.Sprintf("[include]\n path = %s\n", filepath.Join(f.clone, "rules", "identity.gitconfig")))
			} else {
				external := fleet.ResolvedPath(t.TempDir())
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
	want := []string{fleet.ResolvedPath(a.version(target)), f.clone, filepath.Dir(matches[0]), ""}
	if err != nil || !slices.Equal(strings.Split(string(data), "\n"), want) {
		t.Fatalf("hook environment: %q (%v), want %v", data, err, want)
	}
}

func TestArtifactRetainsCurrentPreviousAndTwoOlder(t *testing.T) {
	f := newArtifactFixture(t)
	heads := []string{f.previous}
	for i := 1; i <= 6; i++ {
		f.advanceRolloutClock()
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
	f.advanceRolloutClock()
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

func TestArtifactRefusesAliasedStateInsideLegacyClone(t *testing.T) {
	for _, name := range []string{"exact_checkout", "missing_subtree"} {
		t.Run(name, func(t *testing.T) {
			f := newArtifactFixture(t)
			t.Cleanup(func() {
				if err := teststate.RemoveAll(filepath.Dir(f.clone)); err != nil {
					t.Error(err)
				}
			})
			f.write(f.origin, "release", "target")
			target := f.commit("target")
			destination := f.clone
			if name == "missing_subtree" {
				destination = filepath.Join(f.clone, "ignored-state")
				if err := os.Mkdir(destination, 0700); err != nil {
					t.Fatal(err)
				}
				f.write(f.clone, ".git/info/exclude", "/ignored-state/\n")
			}
			alias := filepath.Join(t.TempDir(), "state")
			if err := os.Symlink(destination, alias); err != nil {
				t.Fatal(err)
			}
			if name == "missing_subtree" {
				alias = filepath.Join(alias, "missing")
			}
			t.Setenv("XDG_STATE_HOME", alias)
			f.client = f.restarted()
			before := artifactSnapshot(t, f.clone)
			r := f.install(target)
			if r.State != "refused:unsupported_config" || artifactSnapshot(t, f.clone) != before {
				t.Fatalf("aliased state entered preserved clone: %+v", r)
			}
		})
	}
}

func TestArtifactAdoptionDoesNotRunLegacyCleanFilters(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, ".gitattributes", "install.sh filter=artifactfixture\n")
	f.write(f.origin, "install.sh", "# unchanged fixture script\n")
	f.previous = f.commit("configured filter")
	f.git(f.clone, "pull", "--ff-only")
	f.git(f.clone, "config", "filter.artifactfixture.clean", "sh -c 'echo invoked > .git/filter-witness; cat'")
	// Keep the byte count unchanged so status must compare file contents.
	f.write(f.clone, "install.sh", "# modified! fixture script\n")
	older := time.Unix(234, 0)
	if err := os.Chtimes(filepath.Join(f.clone, "install.sh"), older, older); err != nil {
		t.Fatal(err)
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	before := artifactSnapshot(t, f.clone)
	r := f.install(target)
	if r.State != "refused:dirty" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("legacy clean filter wrote during adoption: %+v", r)
	}
}

func TestArtifactAdoptionAndCheckoutPullShareFirstWriterLock(t *testing.T) {
	for _, writer := range []string{"checkout_pull", "adoption"} {
		t.Run(writer, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "release", "target")
			target := f.commit("target")
			// Seed the shared lock before a sibling git-op lock has ever existed.
			lockDir := filepath.Join(panewireStateDir(), "checkout-locks")
			if err := os.MkdirAll(lockDir, 0700); err != nil {
				t.Fatal(err)
			}
			lock := filepath.Join(lockDir, fmt.Sprintf("%x.lock", sha256.Sum256([]byte(fleet.ResolvedPath(f.clone)))))
			release, err := tryNodeGitOpLock(lock)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			before := artifactSnapshot(t, f.clone)
			if writer == "checkout_pull" {
				f.client.nodeGitLockWait = time.Millisecond
				r := f.client.nodeCheckoutPullRun(t.Context(), "fixture", f.clone, target)
				if r.Reason != nodeCheckoutReasonBusy {
					t.Fatalf("checkout pulled under first-writer lock: %+v", r)
				}
			} else if r := f.install(target); r.State != "refused:busy" {
				t.Fatalf("adoption proceeded under first-writer lock: %+v", r)
			}
			if artifactSnapshot(t, f.clone) != before {
				t.Fatal("legacy tree changed under shared lock")
			}
		})
	}
}

func TestArtifactStartupReclaimsUnpublishedExportsWithoutIntent(t *testing.T) {
	f := newArtifactFixture(t)
	a := f.artifact()
	for _, stage := range []string{"tmp/interrupted", "versions/.export-interrupted"} {
		f.write(a.store, stage+"/install.sh", "unfinished")
	}
	f.write(a.store, filepath.Join("versions", f.previous, "install.sh"), "complete")
	if a.hasArtifactIntent() {
		t.Fatal("export fixture has an intent")
	}
	f.restarted().recoverArtifactInstalls(t.Context())
	for _, stage := range []string{"tmp/interrupted", "versions/.export-interrupted"} {
		if _, err := os.Lstat(filepath.Join(a.store, stage)); !os.IsNotExist(err) {
			t.Fatalf("unpublished export remains: %s (%v)", stage, err)
		}
	}
	if _, err := os.Stat(filepath.Join(a.version(f.previous), "install.sh")); err != nil {
		t.Fatalf("published version was removed: %v", err)
	}
}

func TestArtifactRollbackRetainsLastSuccessfulPredecessor(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "installed")
	current := f.commit("install")
	if r := f.install(current); r.State != "installed" {
		t.Fatalf("initial install: %+v", r)
	}
	for i := 1; i <= 4; i++ {
		f.advanceRolloutClock()
		f.write(f.origin, "install.sh", fmt.Sprintf("exit %d\n", i))
		failed := f.commit("fail hook")
		if r := f.install(failed); r.State != "rolled_back" || r.InstalledHead != current {
			t.Fatalf("rollback %d: %+v", i, r)
		}
		rolloutClock := f.artifact().now
		f.client = f.restarted()
		f.artifact().now = rolloutClock
		f.client.recoverArtifactInstalls(t.Context())
		if _, err := os.Stat(f.artifact().version(f.previous)); err != nil {
			t.Fatalf("rollback %d pruned the last successful predecessor: %v", i, err)
		}
	}
}

func TestArtifactStartupPrunesAfterCompletedReportWrite(t *testing.T) {
	f := newArtifactFixture(t)
	heads := []string{f.previous}
	for i := 1; i <= 3; i++ {
		f.advanceRolloutClock()
		f.write(f.origin, "release", fmt.Sprint(i))
		target := f.commit("install")
		if r := f.install(target); r.State != "installed" {
			t.Fatalf("install %d: %+v", i, r)
		}
		heads = append(heads, target)
	}
	f.write(f.origin, "release", "fourth")
	f.advanceRolloutClock()
	target := f.commit("install")
	a := f.artifact()
	if _, err := a.storeGit(t.Context(), "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
		t.Fatal(err)
	}
	previous := heads[len(heads)-1]
	intent := artifactInstallIntent{
		Artifact: "rstack", Attempt: "before-prune", Previous: previous, Target: target,
		Checkout: a.directory(), Ref: a.spec.Ref, Phase: artifactCompleted,
	}
	if err := a.exportArtifactVersion(t.Context(), target, intent.Attempt); err != nil {
		t.Fatal(err)
	}
	if err := a.switchArtifactVersion(intent, previous, target); err != nil {
		t.Fatal(err)
	}
	report := artifactReport{Artifact: "rstack", InstalledHead: target, Previous: previous, AttemptedHead: target, State: "installed", At: time.Now(), Notice: "completed"}
	intent.Outcome = &report
	f.saveIntent(intent)
	if err := writeArtifactRecord(a.intentPath+".report", completedArtifactInstall{Attempt: intent.Attempt, Checkout: intent.Checkout, Ref: intent.Ref, artifactReport: report}); err != nil {
		t.Fatal(err)
	}
	client := f.restarted()
	client.recoverArtifactInstalls(t.Context())
	reports := client.artifactReports()
	if _, err := os.Stat(a.version(heads[0])); !os.IsNotExist(err) || a.hasArtifactIntent() || len(reports) != 1 || reports[0].InstalledHead != target {
		t.Fatalf("restart skipped pruning after report write: oldest=%v intent=%v reports=%+v", err, a.hasArtifactIntent(), reports)
	}
}

func TestArtifactHookRecoveryWaitsForCrashedNodesHook(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("hook lifetime relies on inherited flock")
	}
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", `printf '%s\n' "$$" >> "$PANEWIRE_ARTIFACT_OUTPUT_DIR/invocations"
while ! test -f "$PANEWIRE_ARTIFACT_OUTPUT_DIR/release"; do sleep 0.02; done
`)
	intent := f.prepareSwitch(f.commit("hook with a deliberate pause"))
	a := f.artifact()
	output, hookFinished := startArtifactHookAndCrashNode(t, f, intent, 15*time.Second)
	marker := filepath.Join(output, "invocations")

	restarted := f.restarted()
	ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
	defer cancel()
	restarted.recoverArtifactInstalls(ctx)
	if data, err := os.ReadFile(marker); err != nil || strings.Count(string(data), "\n") != 1 {
		t.Fatalf("recovery overlapped a live hook: %q (%v)", data, err)
	}
	f.write(output, "release", "")
	eventually(t, 3*time.Second, "recovery after surviving hook exited", func() bool {
		restarted.recoverArtifactInstalls(t.Context())
		reports := restarted.artifactReports()
		return len(reports) == 1 && reports[0].State == "recovered" && !a.hasArtifactIntent()
	})
	hookFinished()
}

func startArtifactHookAndCrashNode(t *testing.T, f *artifactFixture, intent artifactInstallIntent, timeout time.Duration) (string, func()) {
	t.Helper()
	a := f.artifact()
	if err := a.switchArtifactVersion(intent, intent.Previous, intent.Target); err != nil {
		t.Fatal(err)
	}
	f.saveIntent(intent)
	bin, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	child := exec.Command(bin, "-test.run=^TestArtifactHookRecoveryCrashChild$")
	child.Env = append(os.Environ(), "PANEWIRE_TEST_CRASH_ARTIFACT="+f.clone, "PANEWIRE_TEST_CRASH_STATE="+os.Getenv("XDG_STATE_HOME"), "PANEWIRE_TEST_CRASH_TIMEOUT="+timeout.String())
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	waited := false
	t.Cleanup(func() {
		if !waited {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	})
	output := filepath.Join(a.store, "attempts", intent.Attempt, "target")
	marker := filepath.Join(output, "invocations")
	eventually(t, 5*time.Second, "first hook reached its pause", func() bool {
		data, _ := os.ReadFile(marker)
		return strings.HasSuffix(string(data), "\n")
	})
	data, err := os.ReadFile(marker)
	pid, pidErr := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pidErr != nil {
		t.Fatalf("hook identity: %q (%v, %v)", data, err, pidErr)
	}
	hook, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	finished := false
	t.Cleanup(func() {
		if !finished {
			_ = hook.Kill()
		}
	})
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	_ = child.Wait()
	waited = true

	return output, func() { finished = true }
}

func TestArtifactHookDeadlineSurvivesNodeCrash(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("hook lifetime relies on inherited flock")
	}
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", `if test -f "$PANEWIRE_ARTIFACT_OUTPUT_DIR/invocations"; then exit 0; fi
printf '%s
' "$$" > "$PANEWIRE_ARTIFACT_OUTPUT_DIR/invocations"
exec sleep 30
`)
	intent := f.prepareSwitch(f.commit("hang the first hook"))
	_, hookFinished := startArtifactHookAndCrashNode(t, f, intent, 700*time.Millisecond)
	client := f.restarted()
	eventually(t, 3*time.Second, "supervisor deadline releases recovery", func() bool {
		client.recoverArtifactInstalls(t.Context())
		reports := client.artifactReports()
		return len(reports) == 1 && reports[0].State == "recovered" && !f.artifact().hasArtifactIntent()
	})
	hookFinished()
}

func TestArtifactHookRecoveryCrashChild(t *testing.T) {
	dir := os.Getenv("PANEWIRE_TEST_CRASH_ARTIFACT")
	if dir == "" {
		t.Skip("subprocess fixture")
	}
	t.Setenv("XDG_STATE_HOME", os.Getenv("PANEWIRE_TEST_CRASH_STATE"))
	timeout, err := time.ParseDuration(os.Getenv("PANEWIRE_TEST_CRASH_TIMEOUT"))
	if err != nil {
		t.Fatal(err)
	}
	client := &HubClient{now: time.Now}
	client.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": {Dir: dir, Ref: "refs/heads/main", PostInstall: "sh install.sh", Timeout: timeout}})
	client.recoverArtifactInstalls(t.Context())
}

func TestArtifactRefusesStatePathThroughLegacyClone(t *testing.T) {
	f := newArtifactFixture(t)
	external := t.TempDir()
	if err := os.Symlink(external, filepath.Join(f.clone, "state-link")); err != nil {
		t.Fatal(err)
	}
	f.write(f.clone, ".git/info/exclude", "/state-link\n")
	t.Setenv("XDG_STATE_HOME", filepath.Join(f.clone, "state-link"))
	f.client = f.restarted()
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	before := artifactSnapshot(t, f.clone)
	// After the broken adoption the externally owned fixture may contain
	// read-only exports. Remove only the test's temporary state.
	t.Cleanup(func() {
		if err := teststate.RemoveAll(external); err != nil {
			t.Error(err)
		}
	})
	if r := f.install(target); r.State != "refused:unsupported_config" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("state path depended on displaced checkout: %+v", r)
	}
}

func TestArtifactAdoptionPreservesLinkedWorktree(t *testing.T) {
	f := newArtifactFixture(t)
	linked := filepath.Join(t.TempDir(), "linked")
	f.git(f.clone, "worktree", "add", "--detach", linked)
	f.write(linked, "install.sh", "operator edit\n")
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	before := artifactSnapshot(t, f.clone)
	r := f.install(target)
	if r.State != "refused:unsupported_config" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("adoption displaced linked worktree metadata: %+v", r)
	}
	if head := f.git(linked, "rev-parse", "HEAD"); head != f.previous {
		t.Fatalf("linked HEAD = %s, want %s", head, f.previous)
	}
	if data, err := os.ReadFile(filepath.Join(linked, "install.sh")); err != nil || string(data) != "operator edit\n" {
		t.Fatalf("linked operator edit changed: %q (%v)", data, err)
	}
}

func TestArtifactHookServiceDoesNotRetainStoreLock(t *testing.T) {
	if runtime.GOOS != "linux" && runtime.GOOS != "darwin" {
		t.Skip("fixture requires inherited flock and POSIX subprocesses")
	}
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", `sleep 30 </dev/null >/dev/null 2>&1 &
echo "$!" > "$PANEWIRE_ARTIFACT_OUTPUT_DIR/service-pid"
`)
	first := f.commit("start background service")
	if r := f.install(first); r.State != "installed" {
		t.Fatalf("initial install: %+v", r)
	}
	markers, err := filepath.Glob(filepath.Join(f.artifact().store, "attempts", "*", "target", "service-pid"))
	if err != nil || len(markers) != 1 {
		t.Fatalf("service markers: %v (%v)", markers, err)
	}
	data, err := os.ReadFile(markers[0])
	pid, pidErr := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pidErr != nil {
		t.Fatalf("service PID: %q (%v, %v)", data, err, pidErr)
	}
	service, err := os.FindProcess(pid)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = service.Kill() })
	f.client = f.restarted()
	f.client.recoverArtifactInstalls(t.Context())
	f.write(f.origin, "install.sh", "exit 0\n")
	f.advanceRolloutClock()
	if r := f.install(f.commit("next release")); r.State != "installed" {
		t.Fatalf("background service retained install lock: %+v", r)
	}
}

func TestArtifactStartupPrunesUnswitchedExports(t *testing.T) {
	for _, name := range []string{"before_intent", "prepared"} {
		t.Run(name, func(t *testing.T) {
			f := newArtifactFixture(t)
			heads := []string{f.previous}
			for i := 1; i <= 3; i++ {
				f.advanceRolloutClock()
				f.write(f.origin, "release", fmt.Sprint(i))
				target := f.commit("install")
				if r := f.install(target); r.State != "installed" {
					t.Fatalf("install %d: %+v", i, r)
				}
				heads = append(heads, target)
			}
			current := heads[len(heads)-1]
			f.write(f.origin, "release", "unswitched")
			target := f.commit("unswitched")
			a := f.artifact()
			if _, err := a.storeGit(t.Context(), "fetch", "--no-tags", "origin", a.spec.Ref); err != nil {
				t.Fatal(err)
			}
			intent := artifactInstallIntent{
				Artifact: "rstack", Attempt: "unswitched", Previous: current, Target: target,
				Checkout: a.directory(), Ref: a.spec.Ref, Phase: artifactPrepared,
			}
			if err := a.exportArtifactVersion(t.Context(), target, intent.Attempt); err != nil {
				t.Fatal(err)
			}
			if name == "prepared" {
				f.saveIntent(intent)
			}
			f.restarted().recoverArtifactInstalls(t.Context())
			entries, err := os.ReadDir(filepath.Join(a.store, "versions"))
			if err != nil || len(entries) != 4 || a.hasArtifactIntent() || a.installedHead() != current {
				t.Fatalf("startup left excess unswitched exports: count=%d intent=%v current=%s (%v)", len(entries), a.hasArtifactIntent(), a.installedHead(), err)
			}
			for _, head := range heads[2:] {
				if _, err := os.Stat(a.version(head)); err != nil {
					t.Fatalf("protected export %s was pruned: %v", head, err)
				}
			}
		})
	}
}

func TestArtifactAdoptionAllowsCleanCRLFConversion(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, ".gitattributes", "lines.txt text eol=crlf\n")
	f.write(f.origin, "lines.txt", "fixture\n")
	f.previous = f.commit("normalized text")
	f.git(f.clone, "pull", "--ff-only")
	if data, err := os.ReadFile(filepath.Join(f.clone, "lines.txt")); err != nil || string(data) != "fixture\r\n" {
		t.Fatalf("fixture lacks CRLF checkout: %q (%v)", data, err)
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" {
		t.Fatalf("clean converted checkout was refused: %+v", r)
	}
}

func TestArtifactLegacyCleanWithLargeIndex(t *testing.T) {
	f := newArtifactFixture(t)
	// Long ordinary names exceed the old 1 MiB cap without a 16,000-file fixture.
	for i := range 4200 {
		f.write(f.origin, fmt.Sprintf("large/%04d-%s", i, strings.Repeat("a", 205)), "fixture\n")
	}
	f.previous = f.commit("large index")
	f.git(f.clone, "pull", "--ff-only")
	listing, err := newArtifactGitCommand(t.Context(), f.clone, "ls-files", "--stage", "-z").Output()
	if err != nil || len(listing) <= 1<<20 {
		t.Fatalf("fixture stage listing is %d bytes: %v", len(listing), err)
	}
	t.Logf("Git stage listing is %d bytes", len(listing))
	clean, err := artifactLegacyClean(t.Context(), f.clone, f.previous, filepath.Join(f.artifact().store, "tmp"))
	if err != nil || !clean {
		t.Fatalf("clean large index was refused: clean=%v error=%v", clean, err)
	}
}

func TestArtifactWorktreeRegistrationUsesAdoptionLock(t *testing.T) {
	artifactTestStateDir(t)
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	lock, err := nodeCheckoutWriterLockPath(panewireStateDir(), fixture.clone)
	if err != nil {
		t.Fatal(err)
	}
	release, err := tryNodeGitOpLock(lock)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	client := fixture.client()
	client.nodeGitLockWait = time.Millisecond
	args := fixture.prepareArgs("detached", "", fixture.feat, "pull/1/head", "repo.job")
	result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodeOutcomeBusy {
		t.Fatalf("worktree registered under adoption lock: %v code=%q", result, code)
	}
}

func TestArtifactAdoptsCleanSplitIndex(t *testing.T) {
	f := newArtifactFixture(t)
	f.git(f.clone, "update-index", "--split-index")
	if index := f.git(f.clone, "rev-parse", "--shared-index-path"); index == "" {
		t.Fatal("fixture did not enable split index")
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	before := artifactSnapshot(t, f.clone)
	r := f.install(target)
	if r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("split index blocked adoption: %+v", r)
	}
	if artifactSnapshot(t, artifactLegacyPath(t, f.clone)) != before {
		t.Fatal("adoption changed the legacy split index")
	}
}

func TestArtifactAdoptionRetriesAfterMergeConflict(t *testing.T) {
	f := newArtifactFixture(t)
	f.git(f.clone, "switch", "-c", "conflicting")
	f.write(f.clone, "skills/desk/SKILL.md", "local branch\n")
	f.git(f.clone, "commit", "-am", "local branch edit")
	f.git(f.clone, "switch", "main")
	f.write(f.origin, "skills/desk/SKILL.md", "main branch\n")
	previous := f.commit("main branch edit")
	f.git(f.clone, "pull", "--ff-only")
	if _, err := artifactGit(t.Context(), f.clone, "merge", "conflicting"); err == nil || f.git(f.clone, "ls-files", "--unmerged") == "" {
		t.Fatal("fixture did not create unmerged index entries")
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	before := artifactSnapshot(t, f.clone)
	if r := f.install(target); r.State != "refused:dirty" || r.InstalledHead != previous {
		t.Fatalf("merge conflict was not a retryable dirty checkout: %+v", r)
	}
	if artifactSnapshot(t, f.clone) != before {
		t.Fatal("the refusal changed the conflicted clone")
	}
	f.git(f.clone, "merge", "--abort")
	f.client.probeArtifacts(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].AttemptedHead != "" || reports[0].RemoteHead != target {
		t.Fatalf("checkout probe did not reopen the refused release: %+v", reports)
	}
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("same release did not install after aborting merge: %+v", r)
	}
}

func TestArtifactAdoptionCompletesInterruptedStoreInit(t *testing.T) {
	f := newArtifactFixture(t)
	repo := filepath.Join(f.artifact().store, "repo.git")
	if err := os.MkdirAll(filepath.Join(repo, "objects"), 0700); err != nil {
		t.Fatal(err)
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("partial bare repository blocked adoption: %+v", r)
	}
}

func TestArtifactAdoptionRefusesLargeUnmergedIndex(t *testing.T) {
	f := newArtifactFixture(t)
	blob := f.git(f.clone, "rev-parse", "HEAD:install.sh")
	var index bytes.Buffer
	for i := range 1450 {
		name := fmt.Sprintf("conflicts/%04d-%s", i, strings.Repeat("a", 205))
		for stage := 1; stage <= 3; stage++ {
			fmt.Fprintf(&index, "100644 %s %d\t%s\x00", blob, stage, name)
		}
	}
	cmd := newArtifactGitCommand(t.Context(), f.clone, "update-index", "-z", "--index-info")
	cmd.Stdin = &index
	if err := cmd.Run(); err != nil {
		t.Fatal(err)
	}
	listing, err := newArtifactGitCommand(t.Context(), f.clone, "ls-files", "--unmerged", "-z").Output()
	if err != nil || len(listing) <= 1<<20 {
		t.Fatalf("fixture unmerged listing is %d bytes: %v", len(listing), err)
	}
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if r := f.install(target); r.State != "refused:dirty" || r.InstalledHead != f.previous {
		t.Fatalf("large unmerged index was not a retryable dirty checkout: %+v", r)
	}
}

func TestArtifactAdoptionUsesIncludedOrigin(t *testing.T) {
	f := newArtifactFixture(t)
	f.git(f.clone, "config", "--local", "--unset", "remote.origin.url")
	config := filepath.Join(f.clone, ".git", "origin-config")
	f.git(f.clone, "config", "--file", config, "remote.origin.url", f.origin)
	f.git(f.clone, "config", "--local", "include.path", "origin-config")
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("included origin blocked adoption: %+v", r)
	}
}

func TestArtifactAdoptionUsesFirstOriginURL(t *testing.T) {
	f := newArtifactFixture(t)
	config := filepath.Join(f.clone, ".git", "origin-config")
	f.git(f.clone, "config", "--file", config, "remote.origin.url", filepath.Join(t.TempDir(), "missing"))
	f.git(f.clone, "config", "--local", "include.path", "origin-config")
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	f.client.probeArtifacts(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].RemoteHead != target {
		t.Fatalf("first origin did not advertise the release: %+v", reports)
	}
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("adoption did not use the same first origin: %+v", r)
	}
}

func TestArtifactOriginSelectionUsesPrivateConfig(t *testing.T) {
	f := newArtifactFixture(t)
	first := f.origin + " # \"quoted\"\\path\tvalue\nnext"
	f.git(f.clone, "config", "--local", "--replace-all", "remote.origin.url", first)
	f.git(f.clone, "config", "--local", "--add", "remote.origin.url", "https://unused-origin.invalid/repo")
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Fatal(err)
	}
	bin := t.TempDir()
	f.write(bin, "git", "#!/bin/sh\n"+`
for arg do
    case "$arg" in
        *unused-origin.invalid*) exit 44 ;;
        panewire-origin)
            test -n "$(find "$GIT_CONFIG_GLOBAL" -type f -perm 0600 -print)" || exit 45
            ;;
    esac
done
`+"exec "+shellQuote(realGit)+" \"$@\"\n")
	if err := os.Chmod(filepath.Join(bin, "git"), 0700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	a := f.artifact()
	if err := makePrivateArtifactDir(a.store); err != nil {
		t.Fatal(err)
	}
	if got, err := a.rawLegacyOrigin(t.Context()); err != nil || got != first {
		t.Fatalf("private origin selection returned %q: %v", got, err)
	}
	if entries, err := os.ReadDir(filepath.Join(a.store, "tmp")); err != nil || len(entries) != 0 {
		t.Fatalf("origin selection left temporary state: %v (%v)", entries, err)
	}
}

func TestArtifactAdoptionHonorsOriginURLReset(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	first := filepath.Join(t.TempDir(), "first")
	f.git(f.origin, "clone", "--bare", f.origin, first)
	f.git(f.clone, "config", "--local", "--replace-all", "remote.origin.url", first)
	f.git(f.clone, "config", "--local", "--add", "remote.origin.url", "")
	f.git(f.clone, "config", "--local", "--add", "remote.origin.url", f.origin)
	// Both endpoints serve the head. Some Git versions honor the reset and
	// some retain the first URL, so compare against the installed Git.
	want := f.git(f.clone, "ls-remote", "--get-url", "origin")
	if want != first && want != f.origin {
		t.Fatalf("Git resolved an unexpected origin: %q", want)
	}
	assertArtifactAdoptionOfTarget(t, f, target)
	if got := f.git(f.artifact().store, "--git-dir=repo.git", "config", "--local", "--get", "remote.origin.url"); got != want {
		t.Fatalf("store origin %q, want the URL selected by Git %q", got, want)
	}
}

func TestArtifactAdoptionUsesCheckoutScopedOriginRewrite(t *testing.T) {
	f := newArtifactFixture(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	alias := filepath.Join(home, "origin-alias")
	config := filepath.Join(home, "artifact-config")
	f.git(f.clone, "config", "--file", config, "remote.origin.url", alias)
	f.git(f.clone, "config", "--file", config, "url."+f.origin+".insteadOf", alias)
	f.git(f.clone, "config", "--global", "includeIf.gitdir:"+filepath.Join(f.clone, ".git")+".path", config)
	assertArtifactAdoptionUsesProbedOrigin(t, f)
}

func TestArtifactAdoptionUsesGlobalOnlyOrigin(t *testing.T) {
	f := newArtifactFixture(t)
	t.Setenv("HOME", t.TempDir())
	f.git(f.clone, "config", "--local", "--remove-section", "remote.origin")
	f.git(f.clone, "config", "--global", "remote.origin.url", f.origin)
	assertArtifactAdoptionUsesProbedOrigin(t, f)
}

func TestArtifactAdoptionPreservesSingleOriginRewrite(t *testing.T) {
	f := newArtifactFixture(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	alias := filepath.Join(home, "alias")
	f.git(f.clone, "remote", "set-url", "origin", alias)
	f.git(f.clone, "config", "--global", "url."+f.origin+".insteadOf", alias)
	f.git(f.clone, "config", "--global", "url."+filepath.Join(home, "unreachable")+".insteadOf", f.origin)
	assertArtifactAdoptionUsesProbedOrigin(t, f)
	if raw := f.git(f.artifact().store, "--git-dir=repo.git", "config", "--local", "--get", "remote.origin.url"); raw != alias {
		t.Fatalf("store origin lost the raw alias: %q", raw)
	}
}

func TestArtifactAdoptionPreservesOriginConditionalTransport(t *testing.T) {
	f := newArtifactFixture(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	helper := artifactFixtureSSH(t, f)
	alias := "ssh://alias.invalid/repo"
	origin := "ssh://endpoint.invalid/repo"
	config := filepath.Join(home, "transport-config")
	f.git(f.clone, "remote", "set-url", "origin", alias)
	f.git(f.clone, "config", "--file", config, "url."+origin+".insteadOf", alias)
	f.git(f.clone, "config", "--file", config, "core.sshCommand", helper)
	f.git(f.clone, "config", "--global", "includeIf.hasconfig:remote.*.url:"+alias+".path", config)
	assertArtifactAdoptionUsesProbedOrigin(t, f)
}

func assertArtifactAdoptionUsesProbedOrigin(t *testing.T, f *artifactFixture) {
	t.Helper()
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	assertArtifactAdoptionOfTarget(t, f, target)
}

func assertArtifactAdoptionOfTarget(t *testing.T, f *artifactFixture, target string) {
	t.Helper()
	f.client.probeArtifacts(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].RemoteHead != target {
		t.Fatalf("legacy origin did not advertise the release: %+v", reports)
	}
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("adoption did not use the probed origin: %+v", r)
	}
}

func TestArtifactLocalTransportRefusalIsRetryable(t *testing.T) {
	f := newArtifactFixture(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	helper := artifactFixtureSSH(t, f)
	f.git(f.clone, "remote", "set-url", "origin", "ssh://fixture.invalid/repo")
	f.git(f.clone, "config", "--local", "core.sshCommand", helper)
	f.write(f.origin, "release", "target")
	target := f.commit("target")
	f.client.probeArtifacts(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].RemoteHead != target {
		t.Fatalf("legacy transport could not advertise target: %+v", reports)
	}
	before := artifactSnapshot(t, f.clone)
	r := f.install(target)
	if r.State != "refused:unsupported_config" || artifactSnapshot(t, f.clone) != before {
		t.Fatalf("local transport was not a retryable refusal: %+v", r)
	}
	f.git(f.clone, "config", "--local", "--unset", "core.sshCommand")
	f.git(f.clone, "config", "--global", "core.sshCommand", helper)
	if r := f.install(target); r.State != "installed" || r.InstalledHead != target {
		t.Fatalf("same release did not retry with global transport: %+v", r)
	}
}

func artifactFixtureSSH(t *testing.T, f *artifactFixture) string {
	t.Helper()
	bin := t.TempDir()
	helper := filepath.Join(bin, "legacy-ssh")
	// These helpers provide a real local Git object exchange without
	// dialing any hostname.
	f.write(bin, "legacy-ssh", "#!/bin/sh\nexec git-upload-pack '"+strings.ReplaceAll(f.origin, "'", "'\"'\"'")+"'\n")
	f.write(bin, "ssh", "#!/bin/sh\nexit 27\n")
	for _, name := range []string{helper, filepath.Join(bin, "ssh")} {
		if err := os.Chmod(name, 0700); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	f.git(f.clone, "config", "--global", "ssh.variant", "simple")
	return helper
}
