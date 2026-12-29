package panewire

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

const untouchedTwoWeeks = 1209600

// untouchedFixture is a clean detached worktree and a client whose clock reads
// a chosen age past the worktree's touched_at, and whose process scan is a fake.
type untouchedFixture struct {
	*nodeWorktreeFixture
	client  *HubClient
	dir     string
	touched int64
	scans   int
}

func newUntouchedFixture(t *testing.T, name string) *untouchedFixture {
	t.Helper()
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	writeWorktreeFile(t, fixture.clone, "tracked", "tracked")
	writeWorktreeFile(t, fixture.clone, ".gitignore", "*.ignored\n")
	nodeGit(t, fixture.clone, "add", "tracked", ".gitignore")
	nodeGit(t, fixture.clone, "commit", "-qm", "tracked file and ignore rule")
	fixture.main = nodeGit(t, fixture.clone, "rev-parse", "HEAD")
	f := &untouchedFixture{nodeWorktreeFixture: fixture, client: fixture.client(), dir: filepath.Join(fixture.workRoot, name)}
	if err := os.MkdirAll(filepath.Dir(f.dir), 0700); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, fixture.clone, "worktree", "add", "-q", "--detach", f.dir, "main")
	touched, ok := nodeEvidenceTouchedAt(t.Context(), defaultNodeCommandRunner(), f.dir)
	if !ok {
		t.Fatal("fixture touched_at is unreadable")
	}
	f.touched = touched
	f.age(15 * 24 * time.Hour)
	f.scanner(false, true)
	forbidForcedGit(t, f.client)
	return f
}

func (f *untouchedFixture) age(age time.Duration) {
	now := time.Unix(f.touched, 0).Add(age)
	f.client.now = func() time.Time { return now }
}

func (f *untouchedFixture) scanner(inUse, complete bool) {
	f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) {
		f.scans++
		return inUse, complete
	}
}

// processStartsLater is a scan that sees a process from its second run on.
func (f *untouchedFixture) processStartsLater() {
	f.client.nodeWorktreeProcessScan = func(context.Context, string) (bool, bool) {
		f.scans++
		return f.scans > 1, true
	}
}

func (f *untouchedFixture) remove(t *testing.T) map[string]any {
	t.Helper()
	args := f.removeArgs(f.dir, f.main, nil)
	args["detached"], args["untouched_s"] = true, untouchedTwoWeeks
	result, code := nodeRun(t, f.client, nodeCommandWorktreeRemove, args)
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	return result
}

func (f *untouchedFixture) requireRefused(t *testing.T, outcome string) {
	t.Helper()
	want := map[string]any{"outcome": outcome, "worktree": nil}
	if result := f.remove(t); !reflect.DeepEqual(result, want) {
		t.Fatalf("result=%v, want %v", result, want)
	}
	if body, err := os.ReadFile(filepath.Join(f.dir, "tracked")); err != nil || string(body) != "tracked" {
		t.Fatalf("checkout file=%q err=%v", body, err)
	}
	if !strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
		t.Fatal("registration lost")
	}
}

func (f *untouchedFixture) requireRemoved(t *testing.T) {
	t.Helper()
	result := f.remove(t)
	if result["outcome"] != nodeRemoveRemoved || result["changed"] != nil || result["changed_total"] != nil {
		t.Fatalf("result=%v", result)
	}
	if _, err := os.Lstat(f.dir); !os.IsNotExist(err) {
		t.Fatalf("original path still exists: %v", err)
	}
	if strings.Contains(worktreeListing(t, f.nodeWorktreeFixture), f.dir) {
		t.Fatal("git registration survived")
	}
}

func TestNodeWorktreeRemoveUntouched(t *testing.T) {
	for _, tc := range []struct {
		name string
		age  time.Duration
	}{
		{"15 days", 15 * 24 * time.Hour},
		{"exactly the bound", untouchedTwoWeeks * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newUntouchedFixture(t, "x-old")
			f.age(tc.age)
			f.requireRemoved(t)
			if f.scans != 2 {
				t.Fatalf("process scans=%d, want one before and one right before the move", f.scans)
			}
		})
	}
}

func TestNodeWorktreeRemoveUntouchedRefusals(t *testing.T) {
	t.Run("grandchild of the work root", func(t *testing.T) {
		f := newUntouchedFixture(t, "nested/x-old")
		f.requireRefused(t, nodeRemoveOutsideWorkRoot)
	})
	t.Run("13 days", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		f.age(13 * 24 * time.Hour)
		// The age is judged first, so no process scan runs.
		f.scanner(true, true)
		f.requireRefused(t, nodeRemoveTooRecent)
		if f.scans != 0 {
			t.Fatalf("process scans=%d", f.scans)
		}
	})
	t.Run("a reviewer name is judged by age too", func(t *testing.T) {
		f := newUntouchedFixture(t, "mwr-new")
		f.age(13 * 24 * time.Hour)
		f.requireRefused(t, nodeRemoveTooRecent)
	})
	t.Run("unreadable time", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		gitDir := nodeGit(t, f.dir, "rev-parse", "--absolute-git-dir")
		if err := os.Remove(filepath.Join(gitDir, "logs", "HEAD")); err != nil {
			t.Fatal(err)
		}
		f.requireRefused(t, nodeRemoveTouchedUnknown)
	})
	t.Run("process with its cwd inside", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		child := exec.Command("/bin/cat")
		child.Dir = f.dir
		startNodeProcessFixture(t, child)
		f.client.nodeWorktreeProcessScan = nodeWorktreeChildScanner(child.Process.Pid)
		f.requireRefused(t, nodeRemoveProcessInUse)
	})
	t.Run("incomplete scan", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		f.scanner(false, false)
		f.requireRefused(t, nodeRemoveProcessScanIncomplete)
	})
	t.Run("process starts between scan and move", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		f.processStartsLater()
		f.client.nodeWorktreeHoldRename = func(int, string, int, string) error {
			t.Error("the checkout was moved")
			return unix.EPERM
		}
		f.requireRefused(t, nodeRemoveProcessInUse)
		if f.scans != 2 {
			t.Fatalf("process scans=%d", f.scans)
		}
		names := nodeWorktreeHoldNames(t, filepath.Join(f.workRoot, nodeWorktreeHoldDir))
		if !slices.Equal(names, []string{nodeWorktreeHoldOwner}) {
			t.Fatalf("holding directory has %v", names)
		}
		// The refusal left the age as it was.
		f.client.nodeWorktreeHoldRename = nil
		f.scanner(false, true)
		f.requireRemoved(t)
	})
	// A worktree with a submodule is removed in place; the second scan runs
	// before that too.
	t.Run("process starts before the in-place removal", func(t *testing.T) {
		f := newUntouchedFixture(t, "x-old")
		nodeGit(t, f.clone, "-c", "protocol.file.allow=always", "submodule", "add", "-q", f.origin, "sub")
		nodeGit(t, f.clone, "commit", "-qm", "add submodule")
		f.main = nodeGit(t, f.clone, "rev-parse", "HEAD")
		nodeGit(t, f.dir, "checkout", "-q", "--detach", f.main)
		touched, ok := nodeEvidenceTouchedAt(t.Context(), defaultNodeCommandRunner(), f.dir)
		if !ok {
			t.Fatal("fixture touched_at is unreadable")
		}
		f.touched = touched
		f.age(15 * 24 * time.Hour)
		f.processStartsLater()
		f.requireRefused(t, nodeRemoveProcessInUse)
		f.scanner(false, true)
		f.requireRemoved(t)
	})
}

// A refused call runs git status, which would rewrite a stale index and so
// make the worktree newer than the age the next call judges. Both looks take no
// optional lock. The client runs production git.
func TestNodeWorktreeRemoveUntouchedKeepsIndexTime(t *testing.T) {
	for _, look := range []string{"first", "held"} {
		t.Run(look, func(t *testing.T) {
			f := newUntouchedFixture(t, "x-old")
			f.client.nodeGit = nil
			index := filepath.Join(nodeGit(t, f.dir, "rev-parse", "--absolute-git-dir"), "index")
			old := time.Unix(f.touched-3600, 0)
			if err := os.Chtimes(index, old, old); err != nil {
				t.Fatal(err)
			}
			// A tracked file whose stat data the index no longer holds.
			stale := func() {
				if err := os.Chtimes(filepath.Join(f.dir, "tracked"), old, old); err != nil {
					t.Fatal(err)
				}
			}
			want := nodeRemovePaneInUse
			if look == "first" {
				stale()
				f.herdr.panes = `{"result":{"panes":[{"pane_id":"w1:p9","cwd":"` + f.dir + `","agent_status":"idle"}]}}`
			} else {
				want = nodeRemoveIgnoredFiles
				f.client.nodeWorktreeHoldRename = func(from int, name string, to int, target string) error {
					if strings.HasSuffix(target, nodeWorktreeHoldChecking) {
						stale()
						writeWorktreeFile(t, f.dir, "late.ignored", "late")
					}
					return unix.Renameat(from, name, to, target)
				}
			}
			if result := f.remove(t); result["outcome"] != want {
				t.Fatalf("result=%v, want %s", result, want)
			}
			info, err := os.Stat(index)
			if err != nil {
				t.Fatal(err)
			}
			if !info.ModTime().Equal(old) {
				t.Fatalf("index time moved from %v to %v", old, info.ModTime())
			}
		})
	}
}
