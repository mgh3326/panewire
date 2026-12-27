package panewire

import (
	"path/filepath"
	"strings"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestNodeWorktreeFetchesBranchesForSingleBranchClone(t *testing.T) {
	for _, mode := range []string{fleet.HubCheckoutSuccessor, "branch"} {
		t.Run(mode, func(t *testing.T) {
			f := newNodeWorktreeFixture(t)
			nodeGit(t, f.root, "clone", "-q", "--single-branch", "--branch", "main", f.origin, f.clone)
			before := nodeGit(t, f.clone, "config", "--get-all", "remote.origin.fetch")
			if before != "+refs/heads/main:refs/remotes/origin/main" {
				t.Fatalf("initial fetch refspec=%q", before)
			}
			args := f.prepareArgs(mode, "feat", f.feat, "", "repo.job")
			result, code := nodeRun(t, f.client(), nodeCommandWorktreePrepare, args)
			if code != "" || result["outcome"] != nodePreparePrepared {
				t.Fatalf("prepare outcome=%v code=%q", result["outcome"], code)
			}
			worktree, _ := result["worktree"].(map[string]any)
			if worktree["head"] != f.feat {
				t.Fatalf("worktree=%v, want branch at %s", worktree, f.feat)
			}
			after := nodeGit(t, f.clone, "config", "--get-all", "remote.origin.fetch")
			if after != before {
				t.Fatalf("fetch refspec changed from %q to %q", before, after)
			}
		})
	}
}

func TestNodeWorktreeFetchPrunesAndKeepsOriginHead(t *testing.T) {
	f := newNodeWorktreeFixture(t)
	f.cloneRepo(t)
	nodeGit(t, filepath.Join(f.root, "seed"), "push", "-q", "origin", ":refs/heads/other")
	result, code := nodeRun(t, f.client(), nodeCommandWorktreePrepare, f.prepareArgs("branch", "feat", f.feat, "", "repo.job"))
	if code != "" || result["outcome"] != nodePreparePrepared {
		t.Fatalf("prepare outcome=%v code=%q", result["outcome"], code)
	}
	if got := nodeGit(t, f.clone, "for-each-ref", "--format=%(refname)", "refs/remotes/origin/other"); got != "" {
		t.Fatal("deleted origin branch was not pruned")
	}
	if got := nodeGit(t, f.clone, "symbolic-ref", "refs/remotes/origin/HEAD"); got != "refs/remotes/origin/main" {
		t.Fatalf("origin/HEAD=%q, want refs/remotes/origin/main", got)
	}
}

func TestNodeSuccessorAbsentBranchRefusesWithOriginNone(t *testing.T) {
	f := newNodeWorktreeFixture(t)
	f.cloneRepo(t)
	args := f.prepareArgs(fleet.HubCheckoutSuccessor, "missing", f.feat, "", "repo.job")
	result, code := nodeRun(t, f.client(), nodeCommandWorktreePrepare, args)
	if code != "" || result["outcome"] != nodePrepareSuccessorStale || result["reason"] != "want="+f.feat+" origin=none" {
		t.Fatalf("prepare result=%v code=%q", result, code)
	}
	fix := nodeSpawnRefusalFix("checkout_refused:"+nodePrepareSuccessorStale+": "+result["reason"].(string), "")
	if !strings.Contains(fix, "submit a new request") || !strings.Contains(fix, "push it at the commit named") {
		t.Fatalf("fix=%q", fix)
	}
}

func TestNodeWorktreeRemovalFetchesBaseForSingleBranchClone(t *testing.T) {
	f := newNodeWorktreeFixture(t)
	nodeGit(t, filepath.Join(f.root, "seed"), "push", "-q", "origin", f.feat+":refs/heads/main")
	nodeGit(t, f.root, "clone", "-q", "--single-branch", "--branch", "main", f.origin, f.clone)
	branchDir := filepath.Join(f.workRoot, "repo.feat")
	nodeGit(t, f.clone, "worktree", "add", "-q", "-b", "feat", branchDir, f.feat)
	head := nodeGit(t, branchDir, "rev-parse", "HEAD")
	result, code := nodeRun(t, f.client(), nodeCommandWorktreeRemove, f.removeArgs(branchDir, head, nil))
	if code != "" || result["outcome"] != nodeRemoveRemoved {
		t.Fatalf("remove outcome=%v code=%q, want released branch removed", result["outcome"], code)
	}
}

func TestNodeWorktreeRemovalKeepsUnpushedBranch(t *testing.T) {
	f := newNodeWorktreeFixture(t)
	f.cloneRepo(t)
	branchDir := filepath.Join(f.workRoot, "repo.local")
	nodeGit(t, f.clone, "worktree", "add", "-q", "-b", "local-only", branchDir, "main")
	nodeGit(t, branchDir, "commit", "-q", "--allow-empty", "-m", "local only")
	head := nodeGit(t, branchDir, "rev-parse", "HEAD")
	result, code := nodeRun(t, f.client(), nodeCommandWorktreeRemove, f.removeArgs(branchDir, head, nil))
	if code != "" || result["outcome"] != nodeRemoveUnmerged {
		t.Fatalf("remove outcome=%v code=%q, want unpushed branch kept", result["outcome"], code)
	}
}

func TestNodeSuccessorStaleMissingBranchFixIsSpecific(t *testing.T) {
	want := "The branch is not on origin (it was never pushed or was deleted); push it at the commit named in the request, then submit a new request."
	got := nodeSpawnRefusalFix("checkout_refused:successor_stale: want=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa origin=none", "")
	if got != want {
		t.Fatalf("fix=%q, want %q", got, want)
	}
	old := "Origin moved past the commit this request names; start the successor at the branch's current tip with the commit listed in the refusal."
	got = nodeSpawnRefusalFix("checkout_refused:successor_stale: want=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa origin=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "")
	if got != old {
		t.Fatalf("other-origin fix=%q, want %q", got, old)
	}
}
