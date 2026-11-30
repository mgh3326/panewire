package fleet

import (
	"slices"
	"testing"
)

// hk 7510 (#983 review): a branch B created from open PR A's head is not
// A's worktree. A job that joined its own PR (job.joined) is matched to that
// change only, so A's ancestry cannot keep B's pane as open_pr.
const hk7510OwnPR = "https://github.com/mgh3326/ParkingArcade/pull/991"

// hk7510Author is hk7498Author with the job's own PR declared: job.joined is
// recorded before the job completes, as an author does when it opens its PR.
// (A job.joined written after job.completed would make it the job's latest
// event, which no longer ends the job.)
func hk7510Author(t *testing.T, joined string, changes []PRChange) (*paneSweepFixture, string) {
	t.Helper()
	g := newSweepGitFake(t)
	f := newPaneSweepFixture(t)
	f.withGit(g)
	cwd := g.worktree(t, "j")
	pane := f.sweptJob("j", "7232", cwd)
	f.tasks["7232"], f.category["7232"] = "reviewing", "started"
	f.status[pane] = "working"
	g.head, g.originTip, g.origin = hk7498Pushed, hk7498Pushed, hk7498Origin
	g.ancestors = map[string]bool{hk7498Parent + " " + hk7498Pushed: true}
	g.missing = map[string]bool{}
	f.prChanges["7232"] = changes
	putEvent(t, f.a, "j", "job.joined", map[string]any{"pr": joined})
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	f.at(0)
	return f, pane
}

// hk7510Stacked is a completed author on task 7232 whose worktree HEAD
// (hk7498Pushed) descends from open PR 989's head (hk7498Parent), and which
// joined PR 991, a change whose recorded head is unrelated to the worktree.
func hk7510Stacked(t *testing.T) (*paneSweepFixture, string) {
	t.Helper()
	return hk7510Author(t, hk7510OwnPR, []PRChange{
		{Number: 989, State: "open", Head: hk7498Parent, Repo: hk7498Repo},
		{Number: 991, State: "open", Head: hk7498Other, Repo: hk7498Repo},
	})
}

// The stacked branch: PR 989's head is an ancestor of this worktree, but the
// job names PR 991 as its own and 991 does not hold this worktree. The pane
// is not kept by 989, so it closes as a branch with no PR of its own does. A
// pure-ancestry match (the pre-fix code) keeps it as open_pr pr=989.
func TestPaneSweepStackedBranchIsNotKeptByAnotherOpenPR_hk7510(t *testing.T) {
	f, pane := hk7510Stacked(t)
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the stacked pane closed: PR 989 is not its PR", f.closed(), f.info)
	}
	if f.infoHas("task pane kept", "job=j", "reason=open_pr") {
		t.Fatalf("a stacked branch was kept by another open PR: info %q", f.info)
	}
}

// A PR number is unique only within its repository (hk 7510 review): another
// repository's open change numbered like the job's own PR is not that PR, so
// the job's PR in its own repository still holds the worktree.
func TestPaneSweepNamedPRIsMatchedWithinItsRepository_hk7510(t *testing.T) {
	f, pane := hk7510Author(t, "https://github.com/mgh3326/ParkingArcade/pull/989", []PRChange{
		{Number: 989, State: "open", Head: hk7498Other, Repo: "someone/elsewhere"},
		{Number: 989, State: "open", Head: hk7498Parent, Repo: hk7498Repo},
	})
	f.at(61)
	if slices.Contains(f.closed(), pane) {
		t.Fatalf("a job whose PR is in its own repository was closed by another repository's change with the same number (info %q)", f.info)
	}
	if !f.infoHas("task pane kept", "job=j", "reason=open_pr", "pr=989") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// The positive control: when the job's own PR (989) holds the worktree by
// ancestry, the declared match keeps the pane as before.
func TestPaneSweepKeepsADeclaredAuthorWhosePushOutranItsPR_hk7510(t *testing.T) {
	f, pane := hk7510Author(t, "https://github.com/mgh3326/ParkingArcade/pull/989", []PRChange{
		{Number: 989, State: "open", Head: hk7498Parent, Repo: hk7498Repo},
		{Number: 991, State: "open", Head: hk7498Other, Repo: hk7498Repo},
	})
	f.at(61)
	if slices.Contains(f.closed(), pane) {
		t.Fatalf("a declared author whose push outran its PR was closed (info %q)", f.info)
	}
	if !f.infoHas("task pane kept", "job=j", "reason=open_pr", "pr=989") {
		t.Fatalf("info lines = %q", f.info)
	}
}
