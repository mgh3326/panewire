package panewire

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A same-node successor (hk 5870): the predecessor's worktree still holds the
// branch the successor continues. When that worktree is a clean checkout at
// the pushed tip, the node removes it and the successor checks the branch out
// here; a holder with anything unsaved is refused as before, and nothing is
// forced.

// holdBranch registers a linked worktree of the clone on branch, the way a
// finished predecessor leaves one behind, and returns its path.
func (fixture *nodeWorktreeFixture) holdBranch(t *testing.T, name, branch string) string {
	t.Helper()
	fixture.cloneRepo(t)
	held := filepath.Join(fixture.workRoot, name)
	nodeGit(t, fixture.clone, "worktree", "add", "-q", held, branch)
	return held
}

// registeredWorktrees lists the worktree paths git knows for the clone.
func (fixture *nodeWorktreeFixture) registeredWorktrees(t *testing.T) string {
	t.Helper()
	return nodeGit(t, fixture.clone, "worktree", "list", "--porcelain")
}

func TestNodePrepareSuccessorReleasesCleanPushedHolder5870(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	client := fixture.client()
	held := fixture.holdBranch(t, "repo.parent", "feat")
	dir := filepath.Join(fixture.workRoot, "repo.job")
	args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", fixture.feat, "", "repo.job")

	result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodePreparePrepared {
		t.Fatalf("prepare outcome=%v code=%q reason=%v, want prepared", result["outcome"], code, result["reason"])
	}
	worktree, _ := result["worktree"].(map[string]any)
	if worktree["path"] != dir || worktree["branch"] != "feat" || worktree["head"] != fixture.feat {
		t.Fatalf("worktree=%v, want feat at %s in %s", worktree, fixture.feat, dir)
	}
	if _, err := os.Stat(held); !os.IsNotExist(err) {
		t.Fatalf("the clean predecessor worktree %s survived (err=%v)", held, err)
	}
	if out := fixture.registeredWorktrees(t); strings.Contains(out, held) {
		t.Fatalf("the predecessor worktree is still registered: %s", out)
	}
	if got := nodeGit(t, dir, "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"); got != "origin/feat" {
		t.Fatalf("upstream=%q, want origin/feat", got)
	}
	nodeGit(t, dir, "commit", "-q", "--allow-empty", "-m", "successor")
	pushed := nodeGit(t, dir, "rev-parse", "HEAD")
	nodeGit(t, dir, "push", "-q")
	if got := nodeGit(t, fixture.origin, "rev-parse", "feat"); got != pushed {
		t.Fatalf("origin/feat=%s, want the successor's %s", got, pushed)
	}
}

// The snapshot hand-over case: the holder is the clean predecessor at the
// pushed tip, and the successor starts at the snapshot commit above it.
func TestNodePrepareSuccessorReleasesHolderAtSnapshot5870(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	client := fixture.client()
	held := fixture.holdBranch(t, "repo.parent", "feat")
	snap, ref := fixture.pushSnapshotRef(t, "job-a")
	dir := filepath.Join(fixture.workRoot, "repo.job")
	args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", snap, ref, "repo.job")

	result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodePreparePrepared {
		t.Fatalf("prepare outcome=%v code=%q reason=%v, want prepared", result["outcome"], code, result["reason"])
	}
	worktree, _ := result["worktree"].(map[string]any)
	if worktree["path"] != dir || worktree["branch"] != "feat" || worktree["head"] != snap {
		t.Fatalf("worktree=%v, want feat at the snapshot %s", worktree, snap)
	}
	if _, err := os.Stat(held); !os.IsNotExist(err) {
		t.Fatalf("the clean predecessor worktree %s survived (err=%v)", held, err)
	}
}

// A clean pushed holder that a live pane still works in is refused: the pane's
// cwd would vanish mid-job. A pane read that fails keeps the holder too, since
// the node cannot prove the holder is idle.
func TestNodePrepareSuccessorKeepsHolderWithLivePane5870(t *testing.T) {
	cases := []struct {
		name  string
		setup func(fixture *nodeWorktreeFixture, held string)
	}{
		{
			name: "a live pane inside the holder",
			setup: func(fixture *nodeWorktreeFixture, held string) {
				panes, err := json.Marshal(map[string]any{"result": map[string]any{"panes": []map[string]any{
					{"pane_id": "p-live", "agent_status": "working", "cwd": filepath.Join(held, "sub")},
				}}})
				if err != nil {
					t.Fatal(err)
				}
				fixture.herdr.panes = string(panes)
			},
		},
		{
			name: "an unreadable pane list",
			setup: func(fixture *nodeWorktreeFixture, held string) {
				fixture.herdr.panesErr = errors.New("herdr unavailable")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			client := fixture.client()
			held := fixture.holdBranch(t, "repo.parent", "feat")
			tc.setup(fixture, held)
			dir := filepath.Join(fixture.workRoot, "repo.job")
			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", fixture.feat, "", "repo.job")

			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if code != "" || result["outcome"] != nodePrepareBranchInUse {
				t.Fatalf("prepare outcome=%v code=%q, want %q", result["outcome"], code, nodePrepareBranchInUse)
			}
			if _, err := os.Stat(held); err != nil {
				t.Fatalf("the holder %s with a live pane was removed: %v", held, err)
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("a refused prepare created %s (err=%v)", dir, err)
			}
		})
	}
}

// A holder that would lose something is refused exactly as before, and it is
// left on disk with its branch: the node never forces a removal.
func TestNodePrepareSuccessorKeepsHolderWithUnsavedWork5870(t *testing.T) {
	cases := []struct {
		name  string
		setup func(t *testing.T, fixture *nodeWorktreeFixture, held string)
		file  string
	}{
		{
			name: "an ignored file",
			setup: func(t *testing.T, fixture *nodeWorktreeFixture, held string) {
				exclude := filepath.Join(fixture.clone, ".git", "info", "exclude")
				f, err := os.OpenFile(exclude, os.O_APPEND|os.O_WRONLY, 0600)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.WriteString("scratch.log\n"); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(held, "scratch.log"), []byte("kept\n"), 0600); err != nil {
					t.Fatal(err)
				}
			},
			file: "scratch.log",
		},
		{
			name: "an unpushed commit",
			setup: func(t *testing.T, fixture *nodeWorktreeFixture, held string) {
				nodeGit(t, held, "commit", "-q", "--allow-empty", "-m", "local only")
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			client := fixture.client()
			held := fixture.holdBranch(t, "repo.parent", "feat")
			tc.setup(t, fixture, held)
			dir := filepath.Join(fixture.workRoot, "repo.job")
			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", fixture.feat, "", "repo.job")

			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if code != "" || result["outcome"] != nodePrepareBranchInUse {
				t.Fatalf("prepare outcome=%v code=%q, want %q", result["outcome"], code, nodePrepareBranchInUse)
			}
			if reason, _ := result["reason"].(string); reason != "worktree="+held {
				t.Fatalf("reason=%q, want worktree=%s", reason, held)
			}
			if _, err := os.Stat(held); err != nil {
				t.Fatalf("the holder %s was removed: %v", held, err)
			}
			if tc.file != "" {
				if _, err := os.Stat(filepath.Join(held, tc.file)); err != nil {
					t.Fatalf("the holder's unsaved %s was lost: %v", tc.file, err)
				}
			}
			if _, err := os.Stat(dir); !os.IsNotExist(err) {
				t.Fatalf("a refused prepare created %s (err=%v)", dir, err)
			}
		})
	}
}

func TestLadderCheckoutRestagesAfterOriginAdvancesWithHolder(t *testing.T) {
	for _, mode := range []string{"inactive", "live"} {
		t.Run(mode, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			client := fixture.client()
			held := fixture.holdBranch(t, "repo.parent", "feat")
			fixture.pushFixtureBranch(t, "feat", fixture.feat)
			head := nodeGit(t, fixture.origin, "rev-parse", "feat")
			if mode == "live" {
				panes, err := json.Marshal(map[string]any{"result": map[string]any{"panes": []map[string]any{
					{"pane_id": "p-live", "agent_status": "working", "cwd": held},
				}}})
				if err != nil {
					t.Fatal(err)
				}
				fixture.herdr.panes = string(panes)
			}
			const successor = "repo.job"
			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", fixture.feat, "", successor)
			result, code := nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if code != "" || result["outcome"] != nodePrepareSuccessorStale {
				t.Fatalf("want stale at the old head, got %v code=%q", result, code)
			}
			if got := nodeGit(t, held, "rev-parse", "HEAD"); got != fixture.feat {
				t.Fatalf("stale prepare moved the holder to %s", got)
			}
			args["sha"] = head
			result, code = nodeRun(t, client, nodeCommandWorktreePrepare, args)
			if mode == "live" {
				if code != "" || result["outcome"] != nodePrepareBranchInUse {
					t.Fatalf("want branch held by live pane, got %v code=%q", result, code)
				}
				if got := nodeGit(t, held, "rev-parse", "HEAD"); got != fixture.feat {
					t.Fatalf("live holder moved to %s", got)
				}
				return
			}
			if code != "" || result["outcome"] != nodePreparePrepared {
				t.Fatalf("want preparation at the new pushed head, got %v code=%q", result, code)
			}
			dir := filepath.Join(fixture.workRoot, successor)
			if got := nodeGit(t, dir, "rev-parse", "HEAD"); got != head {
				t.Fatalf("want new head %s, got %s", head, got)
			}
			if got := nodeGit(t, dir, "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{u}"); got != "origin/feat" {
				t.Fatalf("upstream=%q, want origin/feat", got)
			}
		})
	}
}

func TestLadderCheckoutKeepsBehindHolderWithMaskedEdits(t *testing.T) {
	for _, flag := range []string{"assume-unchanged", "skip-worktree"} {
		t.Run(flag, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			held := fixture.holdBranch(t, "repo.parent", "feat")
			path := filepath.Join(held, "tracked.txt")
			if err := os.WriteFile(path, []byte("pushed\n"), 0600); err != nil {
				t.Fatal(err)
			}
			nodeGit(t, held, "add", "tracked.txt")
			nodeGit(t, held, "commit", "-qm", "track file")
			nodeGit(t, held, "push", "-q", "origin", "feat")
			oldHead := nodeGit(t, held, "rev-parse", "HEAD")
			fixture.pushFixtureBranch(t, "feat", oldHead)
			newHead := nodeGit(t, fixture.origin, "rev-parse", "feat")
			nodeGit(t, held, "update-index", "--"+flag, "tracked.txt")
			const edit = "uncommitted edit\n"
			if err := os.WriteFile(path, []byte(edit), 0600); err != nil {
				t.Fatal(err)
			}
			if status := nodeGit(t, held, "status", "--porcelain", "--ignored"); status != "" {
				t.Fatalf("fixture edit is visible to status: %q", status)
			}

			args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", newHead, "", "repo.job")
			result, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrepare, args)
			saved, err := os.ReadFile(path)
			if code != "" || result["outcome"] != nodePrepareBranchInUse || err != nil || string(saved) != edit {
				t.Fatalf("want branch_in_use and preserved edit, got %v code=%q edit=%q err=%v", result, code, saved, err)
			}
			if got := nodeGit(t, held, "rev-parse", "HEAD"); got != oldHead {
				t.Fatalf("holder moved to %s, want %s", got, oldHead)
			}
		})
	}
}

func TestLadderCheckoutKeepsBehindHolderWithHiddenUntrackedFiles(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	held := fixture.holdBranch(t, "repo.parent", "feat")
	fixture.pushFixtureBranch(t, "feat", fixture.feat)
	head := nodeGit(t, fixture.origin, "rev-parse", "feat")
	nodeGit(t, held, "config", "status.showUntrackedFiles", "no")
	nodeGit(t, held, "config", "core.excludesFile", filepath.Join(fixture.root, "ignore"))
	if err := os.WriteFile(filepath.Join(fixture.root, "ignore"), []byte("ignored.txt\n"), 0600); err != nil {
		t.Fatal(err)
	}
	const contents = "local work\n"
	files := []string{filepath.Join(held, "untracked.txt"), filepath.Join(held, "ignored.txt")}
	for _, file := range files {
		if err := os.WriteFile(file, []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if status := nodeGit(t, held, "status", "--porcelain", "--ignored"); status != "" {
		t.Fatalf("fixture files are visible to status: %q", status)
	}

	args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", head, "", "repo.job")
	result, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodePrepareBranchInUse {
		t.Errorf("want branch_in_use, got %v code=%q", result, code)
	}
	for _, file := range files {
		saved, err := os.ReadFile(file)
		if err != nil || string(saved) != contents {
			t.Errorf("want preserved %s, got %q err=%v", filepath.Base(file), saved, err)
		}
	}
}

func TestLadderCheckoutReleasesCleanSparseHolder(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	held := fixture.holdBranch(t, "repo.parent", "feat")
	for _, name := range []string{"kept.txt", "omitted.txt"} {
		if err := os.WriteFile(filepath.Join(held, name), []byte(name+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	nodeGit(t, held, "add", "--", "kept.txt", "omitted.txt")
	nodeGit(t, held, "commit", "-qm", "track sparse paths")
	nodeGit(t, held, "push", "-q", "origin", "feat")
	head := nodeGit(t, held, "rev-parse", "HEAD")
	nodeGit(t, held, "sparse-checkout", "set", "--no-cone", "/kept.txt")
	if entries := nodeGit(t, held, "ls-files", "-v", "--", "omitted.txt"); entries != "S omitted.txt" {
		t.Fatalf("want skipped fixture path, got %q", entries)
	}
	if _, err := os.Lstat(filepath.Join(held, "omitted.txt")); !os.IsNotExist(err) {
		t.Fatalf("sparse fixture path must be absent, got %v", err)
	}

	const successor = "repo.job"
	args := fixture.prepareArgs(fleet.HubCheckoutSuccessor, "feat", head, "", successor)
	result, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodePreparePrepared {
		t.Fatalf("want preparation from a clean sparse holder, got %v code=%q", result, code)
	}
	if _, err := os.Stat(held); !os.IsNotExist(err) {
		t.Fatalf("clean sparse holder survived: %v", err)
	}
	if got := nodeGit(t, filepath.Join(fixture.workRoot, successor), "rev-parse", "HEAD"); got != head {
		t.Fatalf("want successor at %s, got %s", head, got)
	}
}
