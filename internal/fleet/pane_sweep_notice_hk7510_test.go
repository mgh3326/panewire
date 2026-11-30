package fleet

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 7510 (#983 review): the completed-author close notice says what was
// checked. "no open PR matched its worktree" is said only when the open-PR
// check ran; a --keep close at its day deadline and a close with no worktree
// or no task never ran it.
const hk7510NoPRMatch = "no open PR matched its worktree"

// A --keep completed author closed at its day deadline: the sweep never checks
// its PRs, so the notice must not claim that none matched.
func TestPaneSweepKeepAuthorCloseNoticeDoesNotClaimAPRCheck_hk7510(t *testing.T) {
	g := newSweepGitFake(t)
	f := newPaneSweepFixture(t)
	f.withGit(g)
	cwd := g.worktree(t, "j")
	pane := f.job("j", "implementer", "7232", map[string]any{"cwd": cwd, "keep": true})
	f.tasks["7232"], f.category["7232"] = "reviewing", "started"
	f.status[pane] = "working"
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	f.at(0)
	f.at(int((paneSweepKeepAge + time.Minute) / time.Minute))
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the kept author closed at its day deadline", f.closed(), f.info)
	}
	notices := f.ownerNotices()
	if len(notices) != 1 || !slices.Contains(notices[0], "completed-author-close-j-"+strings.ReplaceAll(pane, ":", "-")) {
		t.Fatalf("owner notices = %q, want the completed author's one notice", notices)
	}
	text := notices[0][slices.Index(notices[0], "--text")+1]
	if strings.Contains(text, hk7510NoPRMatch) || !strings.Contains(text, "--keep day deadline, open PRs not checked") {
		t.Fatalf("notice text = %q, want the --keep basis and no PR match claim", text)
	}
}

// A completed author with no worktree has no PR check either: the notice says
// so instead of claiming that no open PR matched.
func TestPaneSweepNoWorktreeCloseNoticeDoesNotClaimAPRCheck_hk7510(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "7232")
	f.tasks["7232"], f.category["7232"] = "reviewing", "started"
	f.status[pane] = "working"
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	f.at(0)
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the completed author closed at its deadline", f.closed(), f.info)
	}
	notices := f.ownerNotices()
	if len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	text := notices[0][slices.Index(notices[0], "--text")+1]
	if strings.Contains(text, hk7510NoPRMatch) || !strings.Contains(text, "no worktree or task, open PRs not checked") {
		t.Fatalf("notice text = %q, want the no-worktree basis and no PR match claim", text)
	}
}

// The hk copy of the screen is named alone when the job dir's copy cannot be
// written (#983 review): the local write fails, the hk doc stays the screen.
func TestPaneSweepAuthorNoticeNamesOnlyTheHKCopyWhenTheLocalWriteFails_hk7510(t *testing.T) {
	f, _, pane := hk7498Author(t, PRChange{Number: 990, State: "open", Head: hk7498Other, Repo: hk7498Repo})
	// A directory where the screen file goes makes the local write fail.
	if err := os.MkdirAll(filepath.Join(f.a.Jobs, "j", PaneScreenFile), 0700); err != nil {
		t.Fatal(err)
	}
	f.at(61)
	if !slices.Equal(f.closed(), []string{pane}) {
		t.Fatalf("closed %v (info %q), want the pane closed: hk holds the screen", f.closed(), f.info)
	}
	notices := f.ownerNotices()
	if len(notices) != 1 {
		t.Fatalf("owner notices = %q, want one", notices)
	}
	text := notices[0][slices.Index(notices[0], "--text")+1]
	if !strings.Contains(text, "last screen: hk doc "+PaneScreenDocKey("j")) || strings.Contains(text, "job dir") {
		t.Fatalf("notice text = %q, want the hk copy only", text)
	}
}
