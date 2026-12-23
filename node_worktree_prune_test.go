package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"
)

// pruneAged is an mtime far enough back that a registration with it is
// older than the one-day floor.
func pruneAged() time.Time { return time.Now().Add(-72 * time.Hour) }

func pruneAdminDir(t *testing.T, fixture *nodeWorktreeFixture, dir string) string {
	t.Helper()
	return filepath.Join(fixture.clone, ".git", "worktrees", filepath.Base(dir))
}

// ageAdmin backdates the admin files a prune reads, the ones that exist.
func ageAdmin(t *testing.T, admin string, when time.Time) {
	t.Helper()
	for _, name := range nodePruneAdminFiles {
		path := filepath.Join(admin, name)
		if _, err := os.Lstat(path); err != nil {
			continue
		}
		if err := os.Chtimes(path, when, when); err != nil {
			t.Fatal(err)
		}
	}
}

func pruneArgs(common string, olderThanS int64, dryRun bool) map[string]any {
	return map[string]any{"common": common, "older_than_s": olderThanS, "dry_run": dryRun}
}

func prunedPaths(t *testing.T, result map[string]any) []string {
	t.Helper()
	list, ok := result["pruned"].([]any)
	if !ok {
		t.Fatalf("pruned=%v", result["pruned"])
	}
	var out []string
	for _, item := range list {
		out = append(out, item.(string))
	}
	return out
}

func keptReasons(t *testing.T, result map[string]any) map[string]string {
	t.Helper()
	list, ok := result["kept"].([]any)
	if !ok {
		t.Fatalf("kept=%v", result["kept"])
	}
	out := make(map[string]string)
	for _, item := range list {
		row := item.(map[string]any)
		out[row["path"].(string)] = row["reason"].(string)
	}
	return out
}

func pruneListing(t *testing.T, clone string) string {
	t.Helper()
	return nodeGit(t, clone, "worktree", "list", "--porcelain")
}

// treeSnapshot hashes a directory tree by path, mode, size, mtime and content,
// so any write, rename or delete under it shows as a difference.
func treeSnapshot(t *testing.T, root string) string {
	t.Helper()
	var buf bytes.Buffer
	err := filepath.WalkDir(root, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		buf.WriteString(path + " " + info.Mode().String() + " " + info.ModTime().UTC().String())
		if info.Mode().IsRegular() {
			contents, err := os.ReadFile(path)
			if err != nil {
				return err
			}
			sum := sha256.Sum256(contents)
			buf.WriteString(" " + string(sum[:]))
		}
		buf.WriteString("\n")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return buf.String()
}

func TestNodeWorktreePruneRemovesStaleRegistration(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	stale, _ := fixture.addWorktree(t, "stale")
	live, _ := fixture.addWorktree(t, "live")
	if err := os.RemoveAll(stale); err != nil {
		t.Fatal(err)
	}
	ageAdmin(t, pruneAdminDir(t, fixture, stale), pruneAged())
	branchBefore := nodeGit(t, fixture.clone, "rev-parse", "refs/heads/job/stale")

	result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if result["outcome"] != nodePruneOK {
		t.Fatalf("outcome=%v", result["outcome"])
	}
	if got := prunedPaths(t, result); len(got) != 1 || got[0] != stale {
		t.Fatalf("pruned=%v, want [%s]", got, stale)
	}
	if kept := keptReasons(t, result); len(kept) != 0 {
		t.Fatalf("kept=%v, want none", kept)
	}
	if result["truncated"] != false {
		t.Fatalf("truncated=%v", result["truncated"])
	}
	listing := pruneListing(t, fixture.clone)
	if strings.Contains(listing, stale) {
		t.Fatalf("stale registration still listed:\n%s", listing)
	}
	if !strings.Contains(listing, live) {
		t.Fatalf("present worktree missing from listing:\n%s", listing)
	}
	if _, err := os.Stat(live); err != nil {
		t.Fatalf("present worktree directory changed: %v", err)
	}
	if branch := nodeGit(t, fixture.clone, "rev-parse", "refs/heads/job/stale"); branch != branchBefore {
		t.Fatalf("branch moved or vanished: before=%q after=%q", branchBefore, branch)
	}
	if head := nodeGit(t, fixture.clone, "rev-parse", "refs/heads/job/live"); head == "" {
		t.Fatal("live branch missing")
	}
}

func TestNodeWorktreePruneKeepsEachReason(t *testing.T) {
	t.Run("locked", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir, _ := fixture.addWorktree(t, "locked")
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		admin := pruneAdminDir(t, fixture, dir)
		ageAdmin(t, admin, pruneAged())
		if err := os.WriteFile(filepath.Join(admin, "locked"), nil, 0600); err != nil {
			t.Fatal(err)
		}
		expectKept(t, fixture, dir, nodePruneKeptLocked)
	})

	t.Run("parent-missing", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir := filepath.Join(fixture.workRoot, "sub", "repo.parent")
		nodeGit(t, fixture.clone, "worktree", "add", "-q", "-b", "job/parent", dir, "main")
		if err := os.RemoveAll(filepath.Join(fixture.workRoot, "sub")); err != nil {
			t.Fatal(err)
		}
		ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
		expectKept(t, fixture, dir, nodePruneKeptParentMissing)
	})

	t.Run("too-young", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir, _ := fixture.addWorktree(t, "young")
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		expectKept(t, fixture, dir, nodePruneKeptTooYoung)
	})

	t.Run("age-unreadable", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir, _ := fixture.addWorktree(t, "unread")
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		admin := pruneAdminDir(t, fixture, dir)
		ageAdmin(t, admin, pruneAged())
		// logs/HEAD sits under a regular file, so its stat fails with ENOTDIR,
		// which is not not-exist.
		if err := os.RemoveAll(filepath.Join(admin, "logs")); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(admin, "logs"), []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		expectKept(t, fixture, dir, nodePruneKeptAgeUnreadable)
	})

	t.Run("head-unreachable", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir := filepath.Join(fixture.workRoot, "repo.orphan")
		nodeGit(t, fixture.clone, "worktree", "add", "-q", "--detach", dir, "main")
		// A commit no ref reaches: the detached HEAD is the only holder of it.
		nodeGit(t, dir, "commit", "-q", "--allow-empty", "-m", "orphan")
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
		expectKept(t, fixture, dir, nodePruneKeptHeadUnreachable)
	})

	t.Run("path-unreadable", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		dir, _ := fixture.addWorktree(t, "pu")
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		admin := pruneAdminDir(t, fixture, dir)
		ageAdmin(t, admin, pruneAged())
		// A regular file where the path's parent should be: Lstat fails with
		// ENOTDIR, which is neither a present path nor a missing one. Running
		// as root does not change this, unlike a permission-based fixture.
		blocker := filepath.Join(fixture.workRoot, "afile")
		if err := os.WriteFile(blocker, []byte("x"), 0600); err != nil {
			t.Fatal(err)
		}
		unreadable := filepath.Join(blocker, "repo.pu")
		if err := os.WriteFile(filepath.Join(admin, "gitdir"), []byte(filepath.Join(unreadable, ".git")+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		expectKept(t, fixture, unreadable, nodePruneKeptPathUnreadable)
	})

	t.Run("git-refused", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("root ignores the directory permission that makes git refuse the removal")
		}
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		refused, _ := fixture.addWorktree(t, "refused")
		after, _ := fixture.addWorktree(t, "after")
		for _, dir := range []string{refused, after} {
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
		}
		// Making the admin directory read-only stops git deleting its files, so
		// git refuses the removal of that one registration. The run goes on.
		refusedAdmin := pruneAdminDir(t, fixture, refused)
		if err := os.Chmod(refusedAdmin, 0500); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Chmod(refusedAdmin, 0700) })
		client := fixture.client()
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
		if code != "" {
			t.Fatalf("code=%q", code)
		}
		if kept := keptReasons(t, result); kept[refused] != nodePruneKeptGitRefused {
			t.Fatalf("kept=%v, want git-refused for %s", kept, refused)
		}
		if got := prunedPaths(t, result); len(got) != 1 || got[0] != after {
			t.Fatalf("pruned=%v, want the second registration to go on", got)
		}
	})
}

// expectKept runs a real prune and asserts that dir is kept with reason and
// pruned nothing.
func expectKept(t *testing.T, fixture *nodeWorktreeFixture, dir, reason string) {
	t.Helper()
	client := fixture.client()
	result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if got := prunedPaths(t, result); len(got) != 0 {
		t.Fatalf("pruned=%v, want none", got)
	}
	if kept := keptReasons(t, result); kept[dir] != reason {
		t.Fatalf("kept=%v, want %s for %s", kept, reason, dir)
	}
}

func TestNodeWorktreePruneDryRunChangesNothing(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	stale, _ := fixture.addWorktree(t, "dry")
	fixture.addWorktree(t, "dry-young")
	if err := os.RemoveAll(stale); err != nil {
		t.Fatal(err)
	}
	ageAdmin(t, pruneAdminDir(t, fixture, stale), pruneAged())
	worktrees := filepath.Join(fixture.clone, ".git", "worktrees")
	before := treeSnapshot(t, worktrees)

	dry, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, true))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if after := treeSnapshot(t, worktrees); after != before {
		t.Fatalf("dry run changed <common>/worktrees:\nbefore:\n%s\nafter:\n%s", before, after)
	}
	if !strings.Contains(pruneListing(t, fixture.clone), stale) {
		t.Fatal("dry run removed the registration")
	}
	real, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if strings.Join(prunedPaths(t, dry), ",") != strings.Join(prunedPaths(t, real), ",") || len(prunedPaths(t, real)) != 1 {
		t.Fatalf("dry pruned=%v real pruned=%v", prunedPaths(t, dry), prunedPaths(t, real))
	}
}

func TestNodeWorktreePruneSkipsDirectoryThatReappears(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	dir, _ := fixture.addWorktree(t, "reappear")
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
	client := fixture.client()
	// The attached branch's reachability check runs after the listing and
	// before the removal. Recreating the directory there is the race the
	// re-check guards: the registration is then a present worktree.
	real := client.nodeGitRunner()
	var once sync.Once
	client.nodeGit = func(ctx context.Context, args ...string) ([]byte, error) {
		if slices.Contains(args, "show-ref") {
			once.Do(func() {
				if err := os.MkdirAll(dir, 0700); err != nil {
					t.Errorf("recreate: %v", err)
				}
			})
		}
		return real(ctx, args...)
	}
	result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if got := prunedPaths(t, result); len(got) != 0 {
		t.Fatalf("pruned a directory that reappeared: %v", got)
	}
	if kept := keptReasons(t, result); len(kept) != 0 {
		t.Fatalf("a present worktree must appear in neither list: %v", kept)
	}
	if !strings.Contains(pruneListing(t, fixture.clone), dir) {
		t.Fatal("registration of the reappeared directory was removed")
	}
	if _, err := os.Stat(dir); err != nil {
		t.Fatalf("reappeared directory was removed: %v", err)
	}
}

func TestNodeWorktreePruneRefusals(t *testing.T) {
	t.Run("outside-work-root", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		client := fixture.client()
		foreign := filepath.Join(fixture.root, "foreign")
		nodeGit(t, fixture.root, "clone", "-q", fixture.origin, foreign)
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(foreign, 86400, false))
		if code != "" || result["outcome"] != nodeRemoveOutsideWorkRoot {
			t.Fatalf("outcome=%v code=%q", result["outcome"], code)
		}
	})

	t.Run("symlink-outside-work-root", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		client := fixture.client()
		foreign := filepath.Join(fixture.root, "foreign-link")
		nodeGit(t, fixture.root, "clone", "-q", fixture.origin, foreign)
		link := filepath.Join(fixture.workRoot, "link")
		if err := os.Symlink(foreign, link); err != nil {
			t.Fatal(err)
		}
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(link, 86400, false))
		if code != "" || result["outcome"] != nodeRemoveOutsideWorkRoot {
			t.Fatalf("outcome=%v code=%q", result["outcome"], code)
		}
	})

	t.Run("busy", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		client := fixture.client()
		release, err := tryNodeGitOpLock(mustNodeGitOpLockPath(t, fixture.clone))
		if err != nil {
			t.Fatal(err)
		}
		defer release()
		client.nodeGitLockWait = 50 * time.Millisecond
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
		if code != "" || result["outcome"] != nodeOutcomeBusy {
			t.Fatalf("outcome=%v code=%q", result["outcome"], code)
		}
		if retry, _ := result["retry_after_s"].(float64); retry <= 0 {
			t.Fatalf("busy must carry retry_after_s: %v", result)
		}
	})

	t.Run("invalid-args", func(t *testing.T) {
		fixture := newNodeWorktreeFixture(t)
		fixture.cloneRepo(t)
		client := fixture.client()
		bad := []map[string]any{
			pruneArgs(fixture.clone, 86399, false),
			pruneArgs(fixture.clone, 0, false),
			pruneArgs(fixture.clone, -1, false),
			{"common": fixture.clone, "dry_run": false},
			{"common": fixture.clone, "older_than_s": 86400},
			{"common": nil, "older_than_s": 86400, "dry_run": false},
			{"common": fixture.clone, "older_than_s": nil, "dry_run": false},
			{"common": fixture.clone, "older_than_s": 86400, "dry_run": nil},
			pruneArgs("relative/repo", 86400, false),
			pruneArgs(filepath.Join(fixture.workRoot, "missing"), 86400, false),
		}
		for _, args := range bad {
			if _, code := nodeRun(t, client, nodeCommandWorktreePrune, args); code != "invalid_args" {
				t.Fatalf("args=%v code=%q, want invalid_args", args, code)
			}
		}
	})
}

func TestNodeWorktreePruneScopeAuthorizesWithRemove(t *testing.T) {
	_, server := pw2Hub(t, map[string]string{
		"svc-remove":  "node.command:worktree.remove@*",
		"svc-inspect": "node.command:worktree.inspect@*",
	}, "", nil)
	const path = "/v1/nodes/machine-a/command"
	body := `{"op":"worktree.prune","args":{"common":"/work/repo","older_than_s":86400,"dry_run":true}}`
	status, response := (pw2Caller{"svc-remove", "svc-remove", pw2ServiceToken("svc-remove")}).do(t, server, http.MethodPost, path, body)
	if status == http.StatusForbidden {
		t.Fatalf("worktree.remove scope refused worktree.prune: %s", response)
	}
	status, response = (pw2Caller{"svc-inspect", "svc-inspect", pw2ServiceToken("svc-inspect")}).do(t, server, http.MethodPost, path, body)
	if status != http.StatusForbidden || !strings.Contains(response, `"scope_forbidden"`) {
		t.Fatalf("worktree.inspect scope status=%d body=%s, want scope_forbidden", status, response)
	}
}

func TestNodeWorktreePruneReplyBudgetCutsAndReports(t *testing.T) {
	budget := newNodePruneBudget()
	for budget.fits(1000) {
	}
	if !budget.cut {
		t.Fatal("budget never cut a long list")
	}
	if budget.used > nodeCommandMaxResultBytes {
		t.Fatalf("used=%d exceeds reply bound %d", budget.used, nodeCommandMaxResultBytes)
	}
}

// A huge older_than_s must still keep a registration used a moment ago: the
// age is compared in whole seconds, so no Duration overflow can wrap it.
func TestNodeWorktreePruneHugeOlderThanKeepsRegistration(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	dir, _ := fixture.addWorktree(t, "huge")
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
	result, code := nodeRun(t, fixture.client(), nodeCommandWorktreePrune, pruneArgs(fixture.clone, 10000000000, false))
	if code != "" {
		t.Fatalf("code=%q", code)
	}
	if got := prunedPaths(t, result); len(got) != 0 {
		t.Fatalf("pruned=%v with a 317-year age floor", got)
	}
	if kept := keptReasons(t, result); kept[dir] != nodePruneKeptTooYoung {
		t.Fatalf("kept=%v, want too-young for %s", kept, dir)
	}
}

// A .git symlink inside the root that leads to a git directory outside it is a
// clone outside the root: its registrations are refused, not pruned.
func TestNodeWorktreePruneRefusesSymlinkedGitDirOutsideRoot(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	foreign := filepath.Join(fixture.root, "foreign")
	nodeGit(t, fixture.root, "clone", "-q", fixture.origin, foreign)
	outside := filepath.Join(fixture.root, "foreign-wt")
	nodeGit(t, foreign, "worktree", "add", "-q", "-b", "job/foreign-wt", outside, "main")
	if err := os.RemoveAll(outside); err != nil {
		t.Fatal(err)
	}
	foreignAdmin := filepath.Join(foreign, ".git", "worktrees", "foreign-wt")
	ageAdmin(t, foreignAdmin, pruneAged())
	linked := filepath.Join(fixture.workRoot, "linked")
	if err := os.Mkdir(linked, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(foreign, ".git"), filepath.Join(linked, ".git")); err != nil {
		t.Fatal(err)
	}
	result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(linked, 86400, false))
	if code != "" || result["outcome"] != nodeRemoveOutsideWorkRoot {
		t.Fatalf("outcome=%v code=%q, want outside-work-root", result["outcome"], code)
	}
	if _, err := os.Stat(foreignAdmin); err != nil {
		t.Fatalf("registration outside the root was touched: %v", err)
	}
}

// A missing worktree whose admin directory holds submodule git directories is
// kept, in dry run as well: removing it would delete their unpushed commits.
func TestNodeWorktreePruneKeepsRegistrationWithSubmodules(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	dir, _ := fixture.addWorktree(t, "submodule")
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	admin := pruneAdminDir(t, fixture, dir)
	ageAdmin(t, admin, pruneAged())
	if err := os.MkdirAll(filepath.Join(admin, "modules", "sub"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, dryRun := range []bool{true, false} {
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, dryRun))
		if code != "" {
			t.Fatalf("code=%q", code)
		}
		if got := prunedPaths(t, result); len(got) != 0 {
			t.Fatalf("dry_run=%v pruned=%v", dryRun, got)
		}
		if kept := keptReasons(t, result); kept[dir] != nodePruneKeptGitRefused {
			t.Fatalf("dry_run=%v kept=%v, want git-refused", dryRun, kept)
		}
	}
	if _, err := os.Stat(filepath.Join(admin, "modules", "sub")); err != nil {
		t.Fatalf("submodule git directory was removed: %v", err)
	}
}

// A git call the deadline kills must not be read as an answer: the run is cut,
// not reported as a head-unreachable or git-refused row.
func TestNodeWorktreePruneDeadlineIsNotAnAnswer(t *testing.T) {
	for _, tc := range []struct {
		name  string
		match func(args []string) bool
	}{
		{"reachability-check", func(args []string) bool { return slices.Contains(args, "show-ref") }},
		{"removal", func(args []string) bool { return slices.Contains(args, "worktree") && slices.Contains(args, "remove") }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := newNodeWorktreeFixture(t)
			fixture.cloneRepo(t)
			dir, _ := fixture.addWorktree(t, "cut-"+tc.name)
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
			client := fixture.client()
			real := client.nodeGitRunner()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			client.nodeGit = func(c context.Context, args ...string) ([]byte, error) {
				if tc.match(args) {
					cancel() // the deadline fires while this git call runs
					return nil, errors.New("signal: killed")
				}
				return real(c, args...)
			}
			raw, err := json.Marshal(pruneArgs(fixture.clone, 86400, false))
			if err != nil {
				t.Fatal(err)
			}
			got, code := client.runNodeCommand(ctx, nodeCommandWorktreePrune, raw)
			if code != "" {
				t.Fatalf("code=%q", code)
			}
			result, ok := got.(nodeWorktreePruneResult)
			if !ok {
				t.Fatalf("result=%#v", got)
			}
			if !result.Truncated {
				t.Fatal("a run the deadline cut must report truncated")
			}
			if len(result.Pruned) != 0 || len(result.Kept) != 0 {
				t.Fatalf("killed git read as an answer: pruned=%v kept=%v", result.Pruned, result.Kept)
			}
			if !strings.Contains(pruneListing(t, fixture.clone), dir) {
				t.Fatal("registration removed by a cut run")
			}
		})
	}
}

// A symlinked <common>/worktrees that leads out of the root makes foreign
// registrations candidates: the clone is refused, and nothing outside is touched.
func TestNodeWorktreePruneRefusesSymlinkedWorktreesDirOutsideRoot(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	foreign := filepath.Join(fixture.root, "foreign")
	nodeGit(t, fixture.root, "clone", "-q", fixture.origin, foreign)
	outside := filepath.Join(fixture.root, "foreign-wt")
	// Detached at a commit the in-root clone also holds, so the reachability
	// check cannot keep it: only the symlink guard stands between it and removal.
	nodeGit(t, foreign, "worktree", "add", "-q", "--detach", outside, "main")
	if err := os.RemoveAll(outside); err != nil {
		t.Fatal(err)
	}
	foreignAdmin := filepath.Join(foreign, ".git", "worktrees", "foreign-wt")
	ageAdmin(t, foreignAdmin, pruneAged())
	inRoot := filepath.Join(fixture.clone, ".git", "worktrees")
	if err := os.RemoveAll(inRoot); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(foreign, ".git", "worktrees"), inRoot); err != nil {
		t.Fatal(err)
	}
	result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, false))
	if code != "" || result["outcome"] != nodeRemoveOutsideWorkRoot {
		t.Fatalf("outcome=%v code=%q, want outside-work-root", result["outcome"], code)
	}
	if _, err := os.Stat(foreignAdmin); err != nil {
		t.Fatalf("registration reached through the symlink was removed: %v", err)
	}
}

// A registration whose admin index stages changes its HEAD lacks is kept: the
// removal deletes the index, the only record of those staged paths. A clean
// registration in the same run is still pruned.
func TestNodeWorktreePruneKeepsRegistrationWithStagedChanges(t *testing.T) {
	fixture := newNodeWorktreeFixture(t)
	fixture.cloneRepo(t)
	client := fixture.client()
	staged, _ := fixture.addWorktree(t, "staged")
	if err := os.WriteFile(filepath.Join(staged, "staged.txt"), []byte("work\n"), 0600); err != nil {
		t.Fatal(err)
	}
	nodeGit(t, staged, "add", "staged.txt")
	clean, _ := fixture.addWorktree(t, "clean")
	for _, dir := range []string{staged, clean} {
		if err := os.RemoveAll(dir); err != nil {
			t.Fatal(err)
		}
		ageAdmin(t, pruneAdminDir(t, fixture, dir), pruneAged())
	}
	for _, dryRun := range []bool{true, false} {
		result, code := nodeRun(t, client, nodeCommandWorktreePrune, pruneArgs(fixture.clone, 86400, dryRun))
		if code != "" {
			t.Fatalf("code=%q", code)
		}
		if kept := keptReasons(t, result); kept[staged] != nodePruneKeptGitRefused {
			t.Fatalf("dry_run=%v kept=%v, want git-refused for the staged registration", dryRun, kept)
		}
		if dryRun {
			continue
		}
		if got := prunedPaths(t, result); len(got) != 1 || got[0] != clean {
			t.Fatalf("pruned=%v, want only the clean registration", got)
		}
	}
	if _, err := os.Stat(filepath.Join(pruneAdminDir(t, fixture, staged), "index")); err != nil {
		t.Fatalf("staged registration's index was removed: %v", err)
	}
}
