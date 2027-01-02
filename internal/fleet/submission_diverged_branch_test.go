package fleet

// hk 12606: a writing role's branch is refused at submit when HEAD and the
// remote-tracking tip each hold commits the other lacks. The checkout here is a
// real repository in a temp directory; only the remote-tracking ref is set, and
// nothing is fetched.

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// divergedRepoFixture is a real checkout on branch wk/x. Its history is a base
// commit A and a branch commit B (HEAD). refs/remotes/origin/wk/x is set to the
// tip the case names: "diverged" (a sibling of B), "equal" (B), "ahead" (A, an
// ancestor of B) or "behind" (a child of B). It returns the app, the spawn and
// the tip sha.
func divergedRepoFixture(t *testing.T, tip, role string) (*App, Spawn, string) {
	t.Helper()
	a, s, f := worktreeFixture(t, &remoteWT{}, "wk/x", hubHosts())
	f.Do = func(c Command) Result {
		if c.Name == "git" {
			return ExecRunner{}.Run(t.Context(), c)
		}
		return Result{}
	}
	repo := t.TempDir()
	gitIn(t, repo, "init", "-q")
	write := func(text string) {
		if err := os.WriteFile(filepath.Join(repo, "f.txt"), []byte(text), 0600); err != nil {
			t.Fatal(err)
		}
		gitIn(t, repo, "add", "f.txt")
		gitIn(t, repo, "commit", "-q", "-m", text)
	}
	write("base")
	base := gitIn(t, repo, "rev-parse", "HEAD")
	gitIn(t, repo, "remote", "add", "origin", "https://git.invalid/org/repo-a.git")
	gitIn(t, repo, "checkout", "-q", "-b", "wk/x")
	write("branch")
	head := gitIn(t, repo, "rev-parse", "HEAD")
	tree := gitIn(t, repo, "rev-parse", "HEAD^{tree}")
	var tipSha string
	switch tip {
	case "diverged":
		tipSha = gitIn(t, repo, "commit-tree", tree, "-p", base, "-m", "sibling")
	case "equal":
		tipSha = head
	case "ahead":
		tipSha = base
	case "behind":
		tipSha = gitIn(t, repo, "commit-tree", tree, "-p", head, "-m", "child")
	default:
		t.Fatalf("unknown tip %q", tip)
	}
	gitIn(t, repo, "update-ref", "refs/remotes/origin/wk/x", tipSha)
	// HEAD is on origin/main, so a local commit is pushed somewhere and the
	// checkout rules have a pushed commit to pin a detached checkout to.
	gitIn(t, repo, "update-ref", "refs/remotes/origin/main", head)

	brief := filepath.Join(a.Home, "brief.md")
	if err := os.WriteFile(brief, []byte("brief"), 0600); err != nil {
		t.Fatal(err)
	}
	s.CWD = repo
	s.Prompt = brief
	s.Label, s.T, s.Owner, s.Host, s.OverrideReason, s.Containment = "job-a", "T1", "parent", "h1", "fixture", "hk:12"
	s.Role = role
	return a, s, tipSha
}

func TestSubmissionRefusesDivergedBranchWithTheRemoteTip(t *testing.T) {
	a, s, tipSha := divergedRepoFixture(t, "diverged", "implementer")
	want := fmt.Sprintf("branch wk/x has diverged from origin/wk/x (remote tip %s): make a worktree on a new branch name (git worktree add -b wk/<slug> ...) and pass it as -c", short(tipSha))
	_, err := a.PrepareSubmission(t.Context(), s)
	if err == nil || err.Error() != want || ErrorCode(err) != exitPlacement {
		t.Fatalf("diverged branch: err=%v (exit %d), want %q (exit %d)", err, ErrorCode(err), want, exitPlacement)
	}
	if err := a.SubmitSpawn(t.Context(), s); err == nil || err.Error() != want {
		t.Fatalf("submit of a diverged branch: err=%v, want %q", err, want)
	}
}

// HEAD equal to or ahead of the remote tip is not refused by the divergence
// check, and keeps the checkout today's rules give it: an equal tip pins the
// branch, an ahead HEAD (pushed on origin/main, not on the branch) pins a
// detached checkout.
func TestSubmissionAcceptsAnEqualOrAheadBranchAsToday(t *testing.T) {
	for tip, wantMode := range map[string]string{"equal": "branch", "ahead": "detached"} {
		t.Run(tip, func(t *testing.T) {
			a, s, _ := divergedRepoFixture(t, tip, "implementer")
			request, err := a.PrepareSubmission(t.Context(), s)
			if err != nil {
				t.Fatalf("%s: refused: %v", tip, err)
			}
			if got := request.Repository.Checkout; got == nil || got.Mode != wantMode {
				t.Fatalf("%s: checkout=%+v, want mode %s", tip, got, wantMode)
			}
		})
	}
}

// A behind tip is refused by the existing worktree-behind check, unchanged.
func TestSubmissionStillRefusesABehindWorktree(t *testing.T) {
	a, s, _ := divergedRepoFixture(t, "behind", "implementer")
	cwd, err := filepath.EvalSymlinks(s.CWD)
	if err != nil {
		t.Fatal(err)
	}
	want := "worktree is behind origin/wk/x; run: git -C " + cwd + " fetch && git -C " + cwd + " merge --ff-only origin/wk/x"
	if _, err := a.PrepareSubmission(t.Context(), s); err == nil || err.Error() != want || ErrorCode(err) != exitPlacement {
		t.Fatalf("behind worktree: err=%v, want %q", err, want)
	}
}

// A reviewer or a consult holds no branch to refuse, so a diverged tip passes.
func TestSubmissionDoesNotRefuseADivergedReviewerOrConsult(t *testing.T) {
	for _, role := range []string{"reviewer", "consult"} {
		t.Run(role, func(t *testing.T) {
			a, s, _ := divergedRepoFixture(t, "diverged", role)
			if _, err := a.PrepareSubmission(t.Context(), s); err != nil {
				t.Fatalf("%s refused for a diverged branch: %v", role, err)
			}
		})
	}
}
