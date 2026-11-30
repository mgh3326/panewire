package fleet

import (
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 7498: pa-fu-7232 was a completed author past the one-hour deadline, kept
// by its open PR on every pass, until it pushed a new commit mid-round. hk's
// recorded change head still named the commit before the push, so no recorded
// head equalled the worktree's HEAD or origin tip, and the next pass closed the
// pane. The worktree is on an open change when the recorded head equals, or is
// an ancestor of, one of its commits.

const (
	hk7498Parent = "86bb9e9703c88506da92313f574d59390b490729" // origin's tip before the push (11-29 03:17Z), which every earlier pass matched
	hk7498Pushed = "8504cf0c924b54c7a6e457faa24945608855dc61" // the worktree after its push
	hk7498Other  = "ed1435bc1a8d0fe7f91cf6bb949454f1ac4a77a3" // a head on an unrelated branch
	hk7498Origin = "https://github.com/mgh3326/ParkingArcade.git"
	hk7498Repo   = "mgh3326/ParkingArcade"
)

// hk7498Author is a completed author on task 7232 (still in review) whose
// worktree pushed hk7498Pushed to its branch on origin, and whose pane keeps
// working, so only the deadline can close it (no idle early close). The
// returned fixture has run its first pass at minute 0, when the job completed.
func hk7498Author(t *testing.T, change PRChange) (*paneSweepFixture, *sweepGitFake, string) {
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
	f.prChanges["7232"] = []PRChange{change}
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	f.at(0)
	return f, g, pane
}

// ownerNotices are the `panewire emit` argument lists the sweep ran.
func (f *paneSweepFixture) ownerNotices() [][]string {
	var out [][]string
	for _, c := range f.runner.Calls {
		if c.Name == "panewire" && len(c.Args) > 0 && c.Args[0] == "emit" {
			out = append(out, c.Args)
		}
	}
	return out
}

// The case itself: hk's recorded head is the parent of the worktree's HEAD
// and origin tip. Past the deadline the pane is kept as open_pr.
func TestPaneSweepKeepsACompletedAuthorWhosePushOutranHKsHead_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 989, State: "open", Head: hk7498Parent, Repo: hk7498Repo})
	f.at(61)
	if slices.Contains(f.closed(), pane) || f.reaped("j") != nil {
		t.Fatalf("a completed author whose push outran hk's head was closed (closed %v)", f.closed())
	}
	if !f.infoHas("task pane kept", "job=j", "task=7232", "task_state=reviewing", "reason=open_pr", "pr=989") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// A recorded head this clone does not hold, one that is no commit id, or an
// open change hk holds no head for (#983 review) cannot be judged: the pane is
// kept as pr_state_unknown, never closed as "no open PR".
func TestPaneSweepKeepsACompletedAuthorWhoseRecordedHeadIsUnknown_hk7498(t *testing.T) {
	for name, head := range map[string]string{"object missing": hk7498Other, "not a commit id": "--output=/tmp/x", "no recorded head": ""} {
		t.Run(name, func(t *testing.T) {
			f, g, pane := hk7498Author(t, PRChange{Number: 989, State: "open", Head: head, Repo: hk7498Repo})
			g.missing[hk7498Other] = true
			f.at(61)
			if slices.Contains(f.closed(), pane) || f.reaped("j") != nil {
				t.Fatalf("a completed author whose recorded head is unknown was closed (closed %v)", f.closed())
			}
			if !f.infoHas("task pane kept", "job=j", "reason=pr_state_unknown") {
				t.Fatalf("info lines = %q", f.info)
			}
			for _, c := range f.runner.Calls {
				if c.Name == "git" && slices.Contains(c.Args, "--output=/tmp/x") {
					t.Fatalf("a recorded head that is no commit id reached git: %q", c.Args)
				}
			}
		})
	}
}

// A git run that fails (the runner reports a missing binary or a signal as
// exit 1 with the error on stderr) is not git's "not an ancestor": unknown.
func TestPaneSweepIsAncestorReadsAFailedRunAsUnknown_hk7498(t *testing.T) {
	a := testApp(t)
	for _, tc := range []struct {
		r    Result
		want paneSweepAncestry
	}{
		{Result{}, paneSweepAncestorYes},
		{Result{Code: 1}, paneSweepAncestorNo},
		{Result{Code: 1, Err: "exec: \"git\": executable file not found in $PATH"}, paneSweepAncestorUnknown},
		{Result{Code: 128, Err: "fatal: Not a valid commit name " + hk7498Other}, paneSweepAncestorUnknown},
		{Result{Code: exitTimeout}, paneSweepAncestorUnknown},
	} {
		a.Runner = &fakeRunner{Do: func(Command) Result { return tc.r }}
		if got := paneSweepIsAncestor(t.Context(), a, "/w/j", hk7498Parent, hk7498Pushed); got != tc.want {
			t.Fatalf("result %+v reads %v, want %v", tc.r, got, tc.want)
		}
	}
}

// A recorded head on an unrelated branch, which this clone holds and which is
// no ancestor of the worktree's commits, is another worktree's PR: the pane
// closes as today. That close is a completed author's while its task is live,
// so the last screen is kept in hk and in the job dir, and the owner lane
// hears one info line naming the job, the pane and the reason.
func TestPaneSweepClosesACompletedAuthorOnAnUnrelatedHeadAndTellsTheOwner_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 990, State: "open", Head: hk7498Other, Repo: hk7498Repo})
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v, want the completed author's pane %s", f.closed(), pane)
	}
	if reaped := f.reaped("j"); reaped == nil || str(reaped, "reason") != "job_completed" {
		t.Fatalf("job.reaped = %v, want reason job_completed", reaped)
	}
	local, err := os.ReadFile(filepath.Join(f.a.Jobs, "j", PaneScreenFile))
	if err != nil || string(local) != "last screen of "+pane {
		t.Fatalf("job dir %s = %q, %v; want the pane's last screen", PaneScreenFile, local, err)
	}
	f.hk.mu.Lock()
	_, inHK := f.hk.docs[PaneScreenDocKey("j")]
	f.hk.mu.Unlock()
	if !inHK {
		t.Fatalf("hk holds no %s", PaneScreenDocKey("j"))
	}
	notices := f.ownerNotices()
	if len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	notice := notices[0]
	eventID := "completed-author-close-j-" + pane
	for _, want := range []string{"owner", "info", eventID, "completed_author_close"} {
		if !slices.Contains(notice, want) {
			t.Fatalf("emit args = %q, want %q", notice, want)
		}
	}
	text := notice[slices.Index(notice, "--text")+1]
	for _, want := range []string{"closed pane " + pane, "completed author j (task 7232)", "reason=job_completed", PaneScreenDocKey("j")} {
		if !strings.Contains(text, want) {
			t.Fatalf("notice text = %q, want %q", text, want)
		}
	}
}

// A change of another repository is another worktree's: its head is not in
// this clone, and that must not keep the pane as unknown.
func TestPaneSweepSkipsAnotherRepositorysChange_hk7498(t *testing.T) {
	f, g, pane := hk7498Author(t, PRChange{Number: 51, State: "open", Head: hk7498Other, Repo: "mgh3326/handoffkeep"})
	g.missing[hk7498Other] = true
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the pane closed: the open PR is another repository's", f.closed(), f.info)
	}
}

// hk names a fork PR by its base repository, while the author's origin is
// the fork: an ancestor head still matches (#983 review), so the push keeps the
// pane as open_pr.
func TestPaneSweepMatchesAForkPRByAncestry_hk7498(t *testing.T) {
	f, g, pane := hk7498Author(t, PRChange{Number: 989, State: "open", Head: hk7498Parent, Repo: hk7498Repo})
	g.origin = "git@github.com:someone/ParkingArcade.git"
	f.at(61)
	if slices.Contains(f.closed(), pane) {
		t.Fatalf("a fork author whose push outran hk's head was closed (info %q)", f.info)
	}
	if !f.infoHas("task pane kept", "job=j", "reason=open_pr", "pr=989") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// Another repository's open change with no recorded head is not this
// worktree's: it does not make the answer unknown.
func TestPaneSweepIgnoresAnotherRepositorysHeadlessChange_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 51, State: "open", Repo: "mgh3326/handoffkeep"})
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the pane closed", f.closed(), f.info)
	}
}

// The notice names only where the screen was saved (#983 review): a screen hk
// refuses for its bytes is in the job dir alone.
func TestPaneSweepAuthorNoticeNamesOnlyTheSavedScreen_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 990, State: "open", Head: hk7498Other, Repo: hk7498Repo})
	f.hk.Handle(func(request hkRequest) (int, string, bool) {
		if request.Method == http.MethodPut && strings.HasPrefix(request.Path, "/v1/documents/") {
			return http.StatusBadRequest, `{"error":"secret_like_content","pattern":"private_key"}`, true
		}
		return 0, "", false
	})
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q)", f.closed(), f.info)
	}
	notices := f.ownerNotices()
	if len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	text := notices[0][slices.Index(notices[0], "--text")+1]
	if strings.Contains(text, PaneScreenDocKey("j")) || !strings.Contains(text, filepath.Join(f.a.Jobs, "j", PaneScreenFile)) {
		t.Fatalf("notice text = %q, want the job dir copy only", text)
	}
}

// A --keep completed author a successor names gets the replaced close's
// notice only (#983 review): one close, one owner notice.
func TestPaneSweepKeepAuthorWithASuccessorGetsOneNotice_hk7498(t *testing.T) {
	g := newSweepGitFake(t)
	f := newPaneSweepFixture(t)
	f.withGit(g)
	cwd := g.worktree(t, "j")
	pane := f.job("j", "implementer", "7232", map[string]any{"cwd": cwd, "keep": true})
	f.tasks["7232"], f.category["7232"] = "reviewing", "started"
	f.status[pane] = "working"
	putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "succ-j", "task_id": "7232"})
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	f.at(0)
	f.at(int((paneSweepKeepAge + time.Minute) / time.Minute))
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the kept pane closed at its day deadline", f.closed(), f.info)
	}
	notices := f.ownerNotices()
	if len(notices) != 1 || !slices.Contains(notices[0], "replaced-close-j") {
		t.Fatalf("owner notices = %q, want the replaced close's one", notices)
	}
}

// A completed author closed after its task ended tells the owner nothing new:
// no notice, so a merged task's closes do not flood the owner lane.
func TestPaneSweepSendsNoAuthorNoticeOnceTheTaskEnded_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 989, State: "merged", Head: hk7498Pushed, Repo: hk7498Repo})
	f.tasks["7232"], f.category["7232"] = "merged", "completed"
	f.at(61)
	if !slices.Contains(f.closed(), pane) {
		t.Fatalf("closed %v, want the merged task's pane closed", f.closed())
	}
	if notices := f.ownerNotices(); len(notices) != 0 {
		t.Fatalf("owner notices = %q, want none after the task ended", notices)
	}
}

// A completed author's idle pane closed at the grace, before its deadline, is
// the ordinary end of a READY: the owner hears nothing.
func TestPaneSweepSendsNoAuthorNoticeOnAnIdleEarlyClose_hk7498(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 990, State: "open", Head: hk7498Other, Repo: hk7498Repo})
	f.status[pane] = "idle"
	f.at(1)
	f.at(12)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the idle pane closed at the grace", f.closed(), f.info)
	}
	if notices := f.ownerNotices(); len(notices) != 0 {
		t.Fatalf("owner notices = %q, want none for an idle early close", notices)
	}
}

func TestOriginRepoName_hk7498(t *testing.T) {
	for origin, want := range map[string]string{
		"https://github.com/mgh3326/ParkingArcade.git":   hk7498Repo,
		"https://github.com/mgh3326/ParkingArcade":       hk7498Repo,
		"https://github.com/mgh3326/ParkingArcade/":      hk7498Repo,
		"git@github.com:mgh3326/ParkingArcade.git":       hk7498Repo,
		"ssh://git@github.com/mgh3326/ParkingArcade.git": hk7498Repo,
		"ParkingArcade": "",
		"":              "",
	} {
		if got := originRepoName(origin); got != want {
			t.Fatalf("originRepoName(%q) = %q, want %q", origin, got, want)
		}
	}
}
