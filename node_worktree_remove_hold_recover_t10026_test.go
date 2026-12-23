package panewire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"golang.org/x/sys/unix"
)

// nodeWorktreeHoldNames lists the holding directory, sorted.
func nodeWorktreeHoldNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := []string{}
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func requireNodeWorktreeRemoval(t *testing.T, fixture *nodeWorktreeFixture, client *HubClient, dir, head, want string) {
	t.Helper()
	result, code := nodeRun(t, client, nodeCommandWorktreeRemove, fixture.removeArgs(dir, head, nil))
	if code != "" || result["outcome"] != want {
		t.Fatalf("result=%v code=%q, want %s", result, code, want)
	}
}

func requireNodeWorktreeKept(t *testing.T, fixture *nodeWorktreeFixture, dir string) {
	t.Helper()
	if body, err := os.ReadFile(filepath.Join(dir, "tracked")); err != nil || string(body) != "tracked" {
		t.Fatalf("checkout file=%q err=%v", body, err)
	}
	if !strings.Contains(worktreeListing(t, fixture), "worktree "+dir+"\n") {
		t.Fatal("registration lost")
	}
}

func TestNodeWorktreeRemoveHoldLongName(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	dir := filepath.Join(fixture.workRoot, strings.Repeat("n", 255))
	nodeGit(t, fixture.clone, "worktree", "add", "-q", "-b", "job/long", dir, "main")
	head := nodeGit(t, dir, "rev-parse", "HEAD")
	// nodeRun finishes the hold, which sweeps.
	requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, nodeRemoveRemoved)
	if names := nodeWorktreeHoldNames(t, filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)); !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
		t.Fatalf("sweep left %v", names)
	}
}

func TestNodeWorktreeRemoveHoldApprovalWriteFailure(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	seedNodeWorktreeHoldFiles(t, fixture)
	dir, head := fixture.addWorktree(t, "approval-failure")
	held := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
	client := fixture.client()
	client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
		if final, ok := strings.CutSuffix(target, nodeWorktreeHoldChecking); ok {
			// A directory where the record goes makes publishing it fail.
			if err := os.Mkdir(filepath.Join(held, nodeWorktreeApprovalPrefix+final), 0700); err != nil {
				t.Fatal(err)
			}
		}
		return unix.Renameat(from, name, to, target)
	}
	var dropped bool
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		dropped = dropped || slices.Contains(args, "remove")
		return exec.CommandContext(ctx, "git", args...).Output()
	}
	requireNodeWorktreeRemoval(t, fixture, client, dir, head, nodeOutcomeGitFailed)
	if dropped {
		t.Fatal("git worktree remove ran without an approval record")
	}
	requireNodeWorktreeKept(t, fixture, dir)
	if names := nodeWorktreeHoldNames(t, held); !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
		t.Fatalf("holding directory has %v", names)
	}
	requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, nodeRemoveRemoved)
}

func TestNodeWorktreeRemoveHoldAdoptsUnownedDirectory(t *testing.T) {
	const leftover = "..owner-0123456789abcdef"
	write := func(names ...string) func(*testing.T, string) {
		return func(t *testing.T, hold string) {
			for _, name := range names {
				writeNodeWorktreeHoldFile(t, filepath.Join(hold, name), "kept")
			}
		}
	}
	for _, tc := range []struct {
		name  string
		mode  os.FileMode
		seed  func(*testing.T, string)
		adopt bool
	}{
		{"empty", 0700, write(), true},
		{"owner leftover", 0700, write(leftover), true},
		{"two owner leftovers", 0700, write(leftover, "..owner-fedcba9876543210"), true},
		{"other entry", 0700, write(leftover, "data"), false},
		{"short suffix", 0700, write("..owner-0123"), false},
		{"non-hex suffix", 0700, write("..owner-0123456789abcdeg"), false},
		{"approval leftover", 0700, write("..approved-x-0123456789abcdef"), false},
		{"directory leftover", 0700, func(t *testing.T, hold string) {
			if err := os.Mkdir(filepath.Join(hold, leftover), 0700); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"symlink leftover", 0700, func(t *testing.T, hold string) {
			if err := os.Symlink("elsewhere", filepath.Join(hold, leftover)); err != nil {
				t.Fatal(err)
			}
		}, false},
		{"wrong owner record", 0700, write(nodeWorktreeHoldOwner), false},
		{"group readable", 0750, write(), false},
		{"owner read-only", 0500, write(), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			seedNodeWorktreeHoldFiles(t, fixture)
			dir, head := fixture.addWorktree(t, "adopt")
			hold := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
			if err := os.Mkdir(hold, 0700); err != nil {
				t.Fatal(err)
			}
			tc.seed(t, hold)
			if err := os.Chmod(hold, tc.mode); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Chmod(hold, 0700); err != nil {
					t.Error(err)
				}
			})
			before := nodeWorktreeHoldNames(t, hold)
			want := nodeOutcomeGitFailed
			if tc.adopt {
				want = nodeRemoveRemoved
			}
			requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, want)
			if tc.adopt {
				if names := nodeWorktreeHoldNames(t, hold); !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
					t.Fatalf("adopted directory has %v", names)
				}
				if body, err := os.ReadFile(filepath.Join(hold, nodeWorktreeHoldOwner)); err != nil || string(body) != nodeWorktreeHoldVersion {
					t.Fatalf("owner record=%q err=%v", body, err)
				}
				return
			}
			requireNodeWorktreeKept(t, fixture, dir)
			info, err := os.Lstat(hold)
			if err != nil || info.Mode().Perm() != tc.mode {
				t.Fatalf("refused directory mode=%v err=%v", info.Mode(), err)
			}
			if after := nodeWorktreeHoldNames(t, hold); !slices.Equal(after, before) {
				t.Fatalf("refused directory changed: %v, was %v", after, before)
			}
			for _, name := range before {
				path := filepath.Join(hold, name)
				if info, err := os.Lstat(path); err != nil || !info.Mode().IsRegular() {
					continue
				}
				if body, err := os.ReadFile(path); err != nil || string(body) != "kept" {
					t.Fatalf("%s=%q err=%v", name, body, err)
				}
			}
		})
	}
	t.Run("symlink", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		seedNodeWorktreeHoldFiles(t, fixture)
		dir, head := fixture.addWorktree(t, "adopt-symlink")
		target := filepath.Join(fixture.workRoot, "target")
		if err := os.Mkdir(target, 0700); err != nil {
			t.Fatal(err)
		}
		hold := filepath.Join(fixture.workRoot, nodeWorktreeHoldDir)
		if err := os.Symlink("target", hold); err != nil {
			t.Fatal(err)
		}
		requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, nodeOutcomeGitFailed)
		requireNodeWorktreeKept(t, fixture, dir)
		if link, err := os.Readlink(hold); err != nil || link != "target" {
			t.Fatalf("link=%q err=%v", link, err)
		}
		if names := nodeWorktreeHoldNames(t, target); len(names) != 0 {
			t.Fatalf("symlink target gained %v", names)
		}
	})
}

func openNodeWorktreeHoldsForTest(t *testing.T, fixture *nodeWorktreeFixture) (string, *os.Root, *os.File) {
	t.Helper()
	root, err := os.OpenRoot(fixture.workRoot)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	hold, dir, err := openNodeWorktreeHolds(root, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { hold.Close(); dir.Close() })
	return filepath.Join(fixture.workRoot, nodeWorktreeHoldDir), hold, dir
}

func makeNodeWorktreeHeldEntry(t *testing.T, held, name string) unix.Stat_t {
	t.Helper()
	path := filepath.Join(held, name)
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	writeNodeWorktreeHoldFile(t, filepath.Join(path, "data"), name)
	var info unix.Stat_t
	if err := unix.Lstat(path, &info); err != nil {
		t.Fatal(err)
	}
	return info
}

func TestNodeWorktreeRemoveHoldSweepIdentity(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	held, hold, dir := openNodeWorktreeHoldsForTest(t, fixture)
	for _, tc := range []struct {
		name   string
		record func(dev, ino uint64) string
		gone   bool
	}{
		{"inode", func(_, ino uint64) string { return fmt.Sprintf("%d\n", ino) }, true},
		{"older-form", func(dev, ino uint64) string { return fmt.Sprintf("%d:%d\n", dev, ino) }, true},
		{"older-other-device", func(dev, ino uint64) string { return fmt.Sprintf("%d:%d\n", dev+1, ino) }, true},
		{"other-inode", func(_, ino uint64) string { return fmt.Sprintf("%d\n", ino+1) }, false},
		{"older-other-inode", func(dev, ino uint64) string { return fmt.Sprintf("%d:%d\n", dev, ino+1) }, false},
	} {
		info := makeNodeWorktreeHeldEntry(t, held, tc.name)
		writeNodeWorktreeHoldFile(t, filepath.Join(held, nodeWorktreeApprovalPrefix+tc.name), tc.record(uint64(info.Dev), uint64(info.Ino)))
		fixture.client().sweepNodeWorktreeHolds(t.Context())
		if _, err := os.Lstat(filepath.Join(held, tc.name)); errors.Is(err, os.ErrNotExist) != tc.gone {
			t.Errorf("%s: entry lstat=%v, want gone=%v", tc.name, err, tc.gone)
		}
	}
	info := makeNodeWorktreeHeldEntry(t, held, "written")
	if err := approveNodeWorktreeHold(hold, dir, "written", "written"); err != nil {
		t.Fatal(err)
	}
	record, err := os.ReadFile(filepath.Join(held, nodeWorktreeApprovalPrefix+"written"))
	if err != nil || string(record) != strconv.FormatUint(uint64(info.Ino), 10)+"\n" {
		t.Fatalf("record=%q err=%v, want the inode only", record, err)
	}
}

// The sweep compares the entry's device with the holding directory's. /dev is
// a mount of its own, so it stands in for an entry on another device.
func TestNodeWorktreeRemoveHoldIdentityOtherDevice(t *testing.T) {
	var root, dev unix.Stat_t
	if err := unix.Lstat("/", &root); err != nil {
		t.Fatal(err)
	}
	if err := unix.Lstat("/dev", &dev); err != nil || dev.Dev == root.Dev || dev.Mode&unix.S_IFMT != unix.S_IFDIR {
		t.Skip("/dev is not a directory on a device of its own here")
	}
	dir, err := os.Open("/")
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if identity, err := nodeWorktreeHoldIdentity(dir, "dev"); err == nil {
		t.Fatalf("identity=%q for an entry on another device", identity)
	}
}

func TestNodeWorktreeRemoveHoldSweepKeepsUnfinishedEntries(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	held, hold, dir := openNodeWorktreeHoldsForTest(t, fixture)
	entries := []string{"bare.checking", "bare.keep", "approved.checking", "approved.keep"}
	for _, name := range entries {
		makeNodeWorktreeHeldEntry(t, held, name)
		if final, ok := strings.CutPrefix(name, "approved."); ok {
			// Records under the final name and under the entry's own name.
			for _, key := range []string{"approved-" + final, name} {
				if err := approveNodeWorktreeHold(hold, dir, name, key); err != nil {
					t.Fatal(err)
				}
			}
		}
	}
	fixture.client().sweepNodeWorktreeHolds(t.Context())
	for _, name := range entries {
		if body, err := os.ReadFile(filepath.Join(held, name, "data")); err != nil || string(body) != name {
			t.Errorf("%s: data=%q err=%v", name, body, err)
		}
	}
}

// A git that exits 0 while a helper of its own still holds a pipe.
func TestNodeWorktreeRemoveHoldStatusHelperKeepsPipe(t *testing.T) {
	for _, tc := range []struct{ name, warn, want string }{
		{"quiet", "", nodeRemoveRemoved},
		{"diagnostics", "warning: from the helper", nodeRemoveStatusCheckFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			seedNodeWorktreeHoldFiles(t, fixture)
			dir, head := fixture.addWorktree(t, "helper")
			realGit, err := exec.LookPath("git")
			if err != nil {
				t.Fatal(err)
			}
			bin := t.TempDir()
			pids := filepath.Join(bin, "pids")
			// Only the held status passes --work-tree. The sleep keeps stdout.
			script := `#!/bin/sh
for arg; do
  case $arg in --work-tree=*)
    sleep 30 2>/dev/null &
    echo $! >>"$PW_TEST_PIDS"
    if [ -n "$PW_TEST_WARN" ]; then echo "$PW_TEST_WARN" >&2; fi
  esac
done
exec "$PW_TEST_GIT" "$@"
`
			if err := os.WriteFile(filepath.Join(bin, "git"), []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				body, err := os.ReadFile(pids)
				if err != nil {
					t.Error(err)
				}
				for _, field := range strings.Fields(string(body)) {
					pid, err := strconv.Atoi(field)
					if err != nil {
						t.Error(err)
					} else if err := syscall.Kill(pid, syscall.SIGKILL); err != nil && !errors.Is(err, syscall.ESRCH) {
						t.Error(err)
					}
				}
			})
			t.Setenv("PW_TEST_GIT", realGit)
			t.Setenv("PW_TEST_PIDS", pids)
			t.Setenv("PW_TEST_WARN", tc.warn)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			requireNodeWorktreeRemoval(t, fixture, fixture.client(), dir, head, tc.want)
			if body, err := os.ReadFile(pids); err != nil || len(body) == 0 {
				t.Fatalf("the helper never ran: %v", err)
			}
			if tc.want != nodeRemoveRemoved {
				requireNodeWorktreeKept(t, fixture, dir)
			}
		})
	}
}
