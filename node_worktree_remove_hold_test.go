package panewire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

func TestNodeWorktreeRemoveHoldCancellation(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "cancel-after-rename")
	client := fixture.client()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var sawRemove bool
	client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
		err := unix.Renameat(from, name, to, target)
		if err == nil && strings.HasSuffix(target, ".checking") {
			cancel()
		}
		return err
	}
	client.nodeGit = func(runCtx context.Context, args ...string) ([]byte, error) {
		if len(args) == 5 && slices.Equal(args[:4], []string{"-C", fixture.clone, "worktree", "remove"}) {
			sawRemove = true
			if _, err := os.Stat(dir); err == nil {
				// Model git unlinking one file before its process is killed.
				if err := os.Remove(filepath.Join(dir, "tracked")); err != nil {
					t.Fatal(err)
				}
				cancel()
			}
			if runCtx.Err() != nil {
				t.Fatalf("registration removal has caller context: %v", runCtx.Err())
			}
		}
		return exec.CommandContext(runCtx, "git", args...).Output()
	}
	result, code := client.nodeWorktreeRemove(ctx, nodeWorktreeRemoveArgs{Cwd: dir, ExpectHead: head, Base: "main"})
	removal := result.(nodeWorktreeRemoveResult)
	if removal.hold != nil {
		defer removal.hold.finish(t.Context())
	}
	if code != "" || removal.Outcome != nodeRemoveRemoved || !sawRemove {
		t.Fatalf("outcome=%s code=%q saw git remove=%v", removal.Outcome, code, sawRemove)
	}
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		t.Fatalf("original path still exists: %v", err)
	}
	if strings.Contains(worktreeListing(t, fixture), dir) {
		t.Fatal("git registration survived")
	}
}

func seedNodeWorktreeHoldFiles(t *testing.T, fixture *nodeWorktreeFixture) {
	t.Helper()
	writeNodeWorktreeHoldFile(t, filepath.Join(fixture.clone, "tracked"), "tracked")
	writeNodeWorktreeHoldFile(t, filepath.Join(fixture.clone, ".gitignore"), "*.ignored\n")
	nodeGit(t, fixture.clone, "add", "tracked", ".gitignore")
	nodeGit(t, fixture.clone, "commit", "-qm", "tracked file and ignore rule")
	nodeGit(t, fixture.clone, "push", "-q", "origin", "main")
}

func writeNodeWorktreeHoldFile(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestNodeWorktreeRemoveHoldRechecks(t *testing.T) {
	for _, tc := range []struct {
		name string
		file string
		want string
	}{
		{"tracked", "tracked", nodeOutcomeDirty},
		{"untracked", "untracked", nodeOutcomeDirty},
		{"ignored", "late.ignored", nodeRemoveIgnoredFiles},
		{"unreadable status", "", nodeRemoveStatusCheckFailed},
		{"restore fails", "tracked", nodeOutcomeGitFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			seedNodeWorktreeHoldFiles(t, fixture)
			dir, head := fixture.addWorktree(t, "late")
			nodeGit(t, fixture.clone, "config", "status.showUntrackedFiles", "no")
			client := fixture.client()
			if tc.file == "" {
				client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
					if len(args) > 4 && strings.HasSuffix(args[3], ".checking") && args[4] == "status" {
						return nil, errors.New("held status unavailable")
					}
					return exec.CommandContext(ctx, "git", args...).Output()
				}
			}
			client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
				if name == filepath.Base(dir) && tc.file != "" {
					writeNodeWorktreeHoldFile(t, filepath.Join(dir, tc.file), "late file contents")
				}
				if target == filepath.Base(dir) && tc.name == "restore fails" {
					return unix.EACCES
				}
				return unix.Renameat(from, name, to, target)
			}
			result, code := nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
			if code != "" || result["outcome"] != tc.want {
				t.Fatalf("result=%v code=%q, want %s", result, code, tc.want)
			}
			if tc.want == nodeRemoveIgnoredFiles {
				if files, ok := result["files"].([]any); !ok || len(files) != 1 || files[0] != tc.file {
					t.Fatalf("ignored files=%v", result["files"])
				}
			}
			if !strings.Contains(worktreeListing(t, fixture), dir) {
				t.Fatal("registration removed after failed recheck")
			}
			held := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
			client.sweepNodeWorktreeHolds(t.Context())
			names, err := os.ReadDir(held)
			if err != nil {
				t.Fatal(err)
			}
			restored := dir
			names = slices.DeleteFunc(names, func(entry os.DirEntry) bool { return entry.Name() == nodeWorktreeHoldOwner })
			if tc.name == "restore fails" {
				if len(names) != 1 || !strings.HasSuffix(names[0].Name(), ".keep") {
					t.Fatalf("wrong preserved entries: %v", names)
				}
				restored = filepath.Join(held, names[0].Name())
			} else if len(names) != 0 {
				t.Fatalf("holding directory still contains entries: %v", names)
			}
			if tc.file != "" {
				body, err := os.ReadFile(filepath.Join(restored, tc.file))
				if err != nil || string(body) != "late file contents" {
					t.Fatalf("late file contents=%q err=%v", body, err)
				}
			} else if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
				t.Fatalf("checkout was not restored: %v", err)
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldPreexistingMissingFile(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "already-partial")
	if err := os.Remove(filepath.Join(dir, "tracked")); err != nil {
		t.Fatal(err)
	}
	result, code := nodeRun(t, fixture.client(), nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
	if code != "" || result["outcome"] != nodeOutcomeDirty {
		t.Fatalf("result=%v code=%q", result, code)
	}
	if _, err := os.Stat(filepath.Join(dir, ".gitignore")); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)); !os.IsNotExist(err) {
		t.Fatalf("holding directory should not be created: %v", err)
	}
}

func TestNodeWorktreeRemoveHoldSweepRestart(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "sweep-restart")
	client := fixture.client()
	outside := filepath.Join(fixture.root, "outside")
	writeNodeWorktreeHoldFile(t, outside, "outside")
	if err := os.Symlink(outside, filepath.Join(dir, "disposable")); err != nil {
		t.Fatal(err)
	}
	readOnly := filepath.Join(dir, "readonly.ignored")
	if err := os.Mkdir(readOnly, 0700); err != nil {
		t.Fatal(err)
	}
	writeNodeWorktreeHoldFile(t, filepath.Join(readOnly, "data"), "regenerable")
	result, code := client.nodeWorktreeRemove(t.Context(), nodeWorktreeRemoveArgs{
		Cwd: dir, ExpectHead: head, Base: "main", Disposable: []string{"disposable"}, Regenerable: []string{"readonly.ignored/"},
	})
	removed := result.(nodeWorktreeRemoveResult)
	if code != "" || removed.Outcome != nodeRemoveRemoved || removed.hold == nil ||
		!slices.Equal(removed.Disposable, []string{"disposable"}) {
		t.Fatalf("result=%+v code=%q", removed, code)
	}
	// An independent sweep must skip the held checkout before its reply.
	client.sweepNodeWorktreeHolds(t.Context())
	heldPath := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir, removed.hold.name)
	if target, err := os.Readlink(filepath.Join(heldPath, "disposable")); err != nil || target != outside {
		t.Fatalf("held disposable target=%q err=%v", target, err)
	}
	// Simulate finishing the reply with a sweep interrupted mid-deletion.
	nodeWorktreePendingMu.Lock()
	delete(nodeWorktreePending, removed.hold.name)
	nodeWorktreePendingMu.Unlock()
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	nodeWorktreeSweepHolds(ctx, fixture.workRoot, func(root *os.Root, name string) error {
		if name != removed.hold.name {
			t.Fatalf("unexpected entry %q", name)
		}
		if err := root.Remove(filepath.Join(name, ".git")); err != nil {
			t.Fatal(err)
		}
		if err := root.Chmod(filepath.Join(name, "readonly.ignored"), 0); err != nil {
			t.Fatal(err)
		}
		stop()
		return context.Canceled
	})
	if _, err := os.Lstat(filepath.Join(heldPath, ".git")); !os.IsNotExist(err) {
		t.Fatalf("interrupted deletion did not reach fault seam: %v", err)
	}
	if _, err := os.Lstat(dir); !os.IsNotExist(err) {
		t.Fatalf("original path reappeared during interrupted deletion: %v", err)
	}
	fixture.client().sweepNodeWorktreeHolds(t.Context())
	entries, err := os.ReadDir(filepath.Dir(heldPath))
	if err != nil || len(entries) != 1 || entries[0].Name() != nodeWorktreeHoldOwner {
		t.Fatalf("restart left entries %v, err=%v", entries, err)
	}
	body, err := os.ReadFile(outside)
	if err != nil || string(body) != "outside" {
		t.Fatalf("symlink target changed: %q, %v", body, err)
	}
}

func TestNodeWorktreeRemoveHoldSweepPreservesMarkedEntries(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	dir := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
	root, err := os.OpenRoot(fixture.workRoot)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	hold, fd, err := openNodeWorktreeHolds(root, true)
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	defer fd.Close()
	var logs bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logs, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })
	marked := []string{"retained.keep", "retained.checking"}
	for _, name := range marked {
		path := filepath.Join(dir, name)
		if err := os.Mkdir(path, 0700); err != nil {
			t.Fatal(err)
		}
		writeNodeWorktreeHoldFile(t, filepath.Join(path, "data"), name)
	}
	readOnly := filepath.Join(dir, "read-only")
	if err := os.Mkdir(readOnly, 0700); err != nil {
		t.Fatal(err)
	}
	writeNodeWorktreeHoldFile(t, filepath.Join(readOnly, "data"), "safe")
	if err := os.Chmod(readOnly, 0500); err != nil {
		t.Fatal(err)
	}
	if err := approveNodeWorktreeHold(hold, fd, "read-only", "read-only"); err != nil {
		t.Fatal(err)
	}
	unknown := filepath.Join(dir, "unknown")
	if err := os.Mkdir(unknown, 0700); err != nil {
		t.Fatal(err)
	}
	writeNodeWorktreeHoldFile(t, filepath.Join(unknown, "data"), "foreign")
	if err := approveNodeWorktreeHold(hold, fd, "read-only", "unknown"); err != nil {
		t.Fatal(err)
	}
	fixture.client().sweepNodeWorktreeHolds(t.Context())
	for _, name := range marked {
		body, err := os.ReadFile(filepath.Join(dir, name, "data"))
		if err != nil || string(body) != name || !strings.Contains(logs.String(), name) {
			t.Fatalf("marked entry %q was changed or not logged: %q, %v, logs=%s", name, body, err, &logs)
		}
	}
	if _, err := os.Stat(filepath.Join(unknown, "data")); err != nil {
		t.Fatalf("unapproved data was removed: %v", err)
	}
	if _, err := os.Lstat(readOnly); !os.IsNotExist(err) {
		t.Fatalf("read-only entry survived sweep: %v", err)
	}
}

func TestNodeWorktreeRemoveHoldRejectsSymlinkDirectory(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	dir, head := fixture.addWorktree(t, "symlink-hold")
	for _, tc := range []struct{ name, target string }{
		{"outside", filepath.Join(fixture.root, "outside")},
		{"inside", "inside"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			target := tc.target
			dirTarget := target
			if !filepath.IsAbs(dirTarget) {
				dirTarget = filepath.Join(fixture.workRoot, target)
			}
			if err := os.Mkdir(dirTarget, 0700); err != nil {
				t.Fatal(err)
			}
			writeNodeWorktreeHoldFile(t, filepath.Join(dirTarget, "sentinel"), "outside")
			hold := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
			if err := os.Symlink(target, hold); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Remove(hold); err != nil {
					t.Error(err)
				}
			})
			client := fixture.client()
			result, code := nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
			if code != "" || result["outcome"] != nodeOutcomeGitFailed {
				t.Fatalf("result=%v code=%q", result, code)
			}
			client.sweepNodeWorktreeHolds(t.Context())
			entries, err := os.ReadDir(dirTarget)
			if err != nil || len(entries) != 1 || entries[0].Name() != "sentinel" {
				t.Fatalf("symlink target changed: %v, %v", entries, err)
			}
			if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
				t.Fatalf("checkout changed: %v", err)
			}
			if !strings.Contains(worktreeListing(t, fixture), dir) {
				t.Fatal("registration removed despite symlink")
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldFallback(t *testing.T) {
	for _, kind := range []string{"submodule", "gitlink-only", "modules-directory", "cross-device"} {
		t.Run(kind, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			if kind == "submodule" || kind == "gitlink-only" {
				nodeGit(t, fixture.clone, "-c", "protocol.file.allow=always", "submodule", "add", fixture.origin, "sub")
				nodeGit(t, fixture.clone, "commit", "-qm", "add submodule")
				nodeGit(t, fixture.clone, "push", "-q", "origin", "main")
			}
			dir, head := fixture.addWorktree(t, "fallback")
			want := nodeRemoveRemoved
			if kind == "submodule" {
				nodeGit(t, dir, "-c", "protocol.file.allow=always", "submodule", "update", "--init")
				// Git refuses initialized submodules without --force.
				want = nodeOutcomeGitFailed
			}
			if kind == "modules-directory" {
				modules := nodeGit(t, dir, "rev-parse", "--path-format=absolute", "--git-path", "modules")
				if err := os.MkdirAll(filepath.Join(modules, "old-submodule"), 0700); err != nil {
					t.Fatal(err)
				}
				want = nodeOutcomeGitFailed
			}
			client := fixture.client()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var renameCalled, removeCalled bool
			client.nodeWorktreeHoldRename = func(int, string, int, string) error {
				renameCalled = true
				return unix.EXDEV
			}
			client.nodeGit = func(runCtx context.Context, args ...string) ([]byte, error) {
				if slices.Equal(args, []string{"-C", fixture.clone, "worktree", "remove", dir}) {
					removeCalled = true
					if _, err := os.Stat(dir); err != nil {
						t.Fatalf("fallback ran after move: %v", err)
					}
					cancel()
					if runCtx.Err() != nil {
						t.Fatalf("fallback has caller context: %v", runCtx.Err())
					}
				}
				return exec.CommandContext(runCtx, "git", args...).Output()
			}
			result, code := client.nodeWorktreeRemove(ctx, nodeWorktreeRemoveArgs{Cwd: dir, ExpectHead: head, Base: "main"})
			if code != "" || result.(nodeWorktreeRemoveResult).Outcome != want ||
				renameCalled != (kind == "cross-device") || !removeCalled {
				t.Fatalf("result=%+v code=%q rename=%v remove=%v", result, code, renameCalled, removeCalled)
			}
			if _, err := os.Stat(dir); (want == nodeRemoveRemoved && !os.IsNotExist(err)) || (want != nodeRemoveRemoved && err != nil) {
				t.Fatalf("original checkout state after %s: %v", want, err)
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldRegistrationFailure(t *testing.T) {
	for _, restore := range []string{"restored", "restore fails"} {
		t.Run(restore, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			seedNodeWorktreeHoldFiles(t, fixture)
			dir, head := fixture.addWorktree(t, "registration-failure")
			held := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
			client := fixture.client()
			var approved []string
			client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) == 5 && slices.Equal(args[:4], []string{"-C", fixture.clone, "worktree", "remove"}) {
					var err error
					if approved, err = filepath.Glob(filepath.Join(held, nodeWorktreeApprovalPrefix+"*")); err != nil {
						t.Fatal(err)
					}
					return nil, errors.New("registration removal unavailable")
				}
				return exec.CommandContext(ctx, "git", args...).Output()
			}
			client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
				if target == filepath.Base(dir) && restore == "restore fails" {
					return unix.EACCES
				}
				return unix.Renameat(from, name, to, target)
			}
			requireNodeWorktreeRemoval(t, fixture, client, dir, head, nodeOutcomeGitFailed)
			if len(approved) != 1 {
				t.Fatalf("approval records at the registration drop: %v", approved)
			}
			client.sweepNodeWorktreeHolds(t.Context())
			names := nodeWorktreeHoldNames(t, held)
			if restore == "restored" {
				if !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
					t.Fatalf("holding directory has %v", names)
				}
				requireNodeWorktreeKept(t, fixture, dir)
				requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, nodeRemoveRemoved)
				return
			}
			if len(names) != 2 || names[0] != nodeWorktreeHoldOwner || !strings.HasSuffix(names[1], nodeWorktreeHoldKeep) {
				t.Fatalf("holding directory has %v", names)
			}
			if body, err := os.ReadFile(filepath.Join(held, names[1], "tracked")); err != nil || string(body) != "tracked" {
				t.Fatalf("kept checkout file=%q err=%v", body, err)
			}
			if !strings.Contains(worktreeListing(t, fixture), dir) {
				t.Fatal("registration lost")
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldForeignDirectory(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	foreign := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
	nodeGit(t, fixture.workRoot, "clone", "-q", fixture.origin, foreign)
	fixture.client().sweepNodeWorktreeHolds(t.Context())
	if _, err := os.Stat(filepath.Join(foreign, ".git", "HEAD")); err != nil {
		t.Fatalf("foreign clone lost metadata: %v", err)
	}
}

func TestNodeWorktreeRemoveHoldReservesDirectory(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	for _, tc := range []struct{ repo, name string }{
		{nodeWorktreeHoldDir, "checkout"},
		{"repo", nodeWorktreeHoldDir},
	} {
		origin := filepath.Join(filepath.Dir(fixture.origin), tc.repo)
		args := fixture.prepareArgs("detached", "", fixture.feat, "pull/1/head", tc.name)
		args["origin"] = origin
		if _, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrepare, args); code != "invalid_args" {
			t.Fatalf("repo=%q dir=%q code=%q", tc.repo, tc.name, code)
		}
	}
	if _, err := os.Stat(filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)); !os.IsNotExist(err) {
		t.Fatalf("prepare wrote into the reserved holding directory: %v", err)
	}
}

func TestNodeWorktreeRemoveHoldReplacement(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "replacement")
	client := fixture.client()
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if len(args) == 5 && slices.Equal(args[:4], []string{"-C", fixture.clone, "worktree", "remove"}) {
			nodeGit(t, fixture.clone, "worktree", "add", "--force", "-qb", "replacement", dir, "main")
			writeNodeWorktreeHoldFile(t, filepath.Join(dir, "new.ignored"), "replacement")
		}
		return exec.CommandContext(ctx, "git", args...).Output()
	}
	nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
	body, err := os.ReadFile(filepath.Join(dir, "new.ignored"))
	if err != nil || string(body) != "replacement" {
		t.Fatalf("replacement checkout lost its ignored file: %q, %v", body, err)
	}
	if !strings.Contains(worktreeListing(t, fixture), dir) {
		t.Fatal("replacement registration was removed")
	}
}

func TestNodeWorktreeRemoveHoldLateLock(t *testing.T) {
	for _, release := range []string{"locked", "unlocked-after-refusal"} {
		t.Run(release, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			dir, head := fixture.addWorktree(t, "late-lock")
			client := fixture.client()
			client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
				if len(args) != 5 || !slices.Equal(args[:4], []string{"-C", fixture.clone, "worktree", "remove"}) {
					return exec.CommandContext(ctx, "git", args...).Output()
				}
				nodeGit(t, fixture.clone, "worktree", "lock", args[4])
				out, err := nodeGitCommand(ctx, args...).Output()
				if release == "unlocked-after-refusal" {
					nodeGit(t, fixture.clone, "worktree", "unlock", args[4])
				}
				return out, err
			}
			result, code := nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
			if code != "" || result["outcome"] != nodeOutcomeGitFailed {
				t.Fatalf("result=%v code=%q", result, code)
			}
			if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
				t.Fatalf("locked worktree was not restored: %v", err)
			}
			listing := worktreeListing(t, fixture)
			if !strings.Contains(listing, dir) || strings.Contains(listing, "\nlocked") != (release == "locked") {
				t.Fatalf("unexpected registration after restore: %s", listing)
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldRelativeLinks(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	help, _ := exec.CommandContext(t.Context(), "git", "-C", fixture.clone, "worktree", "add", "-h").CombinedOutput()
	if !bytes.Contains(help, []byte("relative-paths")) {
		t.Skip("installed Git does not support relative worktree paths")
	}
	for _, snapshot := range []bool{false, true} {
		name := fmt.Sprintf("relative-%t", snapshot)
		t.Run(name, func(t *testing.T) {
			dir := filepath.Join(fixture.workRoot, name)
			nodeGit(t, fixture.clone, "worktree", "add", "--relative-paths", "-qb", name, dir, "main")
			head := nodeGit(t, dir, "rev-parse", "HEAD")
			args := fixture.removeArgs(dir, head, nil)
			client := fixture.client()
			if snapshot {
				client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) { return false, true }
				writeWorktreeFile(t, dir, "saved", "staged")
				nodeGit(t, dir, "add", "saved")
				saved, err := handoverSnapshotPush(t.Context(), dir, t.TempDir(), "sample", nil)
				if err != nil {
					t.Fatal(err)
				}
				args["snapshot"] = nodeRemoveSnapshot{saved.Commit, saved.Ref, "sample", 1}
			}
			result, code := nodeRun(t, client, nodeCommandWorktreeRemove, args)
			if code != "" || result["outcome"] != nodeRemoveRemoved {
				t.Fatalf("result=%v code=%q", result, code)
			}
			if strings.Contains(worktreeListing(t, fixture), dir) {
				t.Fatal("relative worktree registration survived")
			}
		})
	}
}

func TestNodeWorktreeRemoveHoldUnreadable(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "unreadable")
	protected := filepath.Join(dir, "protected")
	t.Cleanup(func() {
		if err := os.Chmod(protected, 0700); err != nil && !os.IsNotExist(err) {
			t.Error(err)
		}
	})
	client := fixture.client()
	client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
		if strings.HasSuffix(target, ".checking") {
			if err := os.Mkdir(protected, 0700); err != nil {
				t.Fatal(err)
			}
			writeNodeWorktreeHoldFile(t, filepath.Join(protected, "hidden.ignored"), "hidden")
			if err := os.Chmod(protected, 0300); err != nil {
				t.Fatal(err)
			}
		}
		return unix.Renameat(from, name, to, target)
	}
	result, code := nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, []string{"*.ignored"}))
	if code != "" || result["outcome"] != nodeRemoveStatusCheckFailed {
		t.Fatalf("result=%v code=%q", result, code)
	}
	if body, err := os.ReadFile(filepath.Join(protected, "hidden.ignored")); err != nil || string(body) != "hidden" {
		t.Fatalf("hidden data was lost: %q, %v", body, err)
	}
}
