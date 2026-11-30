package fleet

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"testing"
)

// hk 7573 (#986 review): a fix author spawned with --parent-job whose task
// rebind failed leaves the task's refs.job_id on its parent or an ancestor in
// its --parent-job chain. That binding did not move to another job: the
// completed author waits on its open PR as before #986. Only a binding outside
// the chain (a successor such as fix-q1) closes the pane as moved, and a chain
// no record resolves keeps it.
func TestPaneSweepCompletedFixAuthorBoundToItsAncestry_hk7573(t *testing.T) {
	for _, tc := range []struct {
		name      string
		bound     string
		openPR    bool
		grand     string // the parent's parent_job; "" names none
		wantKeep  string
		wantClose string // the owner notice's close basis
	}{
		{name: "parent, open PR matches", bound: "parent", openPR: true, wantKeep: "reason=open_pr"},
		{name: "parent, no open PR", bound: "parent", wantClose: hk7510NoPRMatch},
		{name: "grandparent, open PR matches", bound: "grand", grand: "grand", openPR: true, wantKeep: "reason=open_pr"},
		{name: "grandparent, no open PR", bound: "grand", grand: "grand", wantClose: hk7510NoPRMatch},
		{name: "successor", bound: "fix-q1", openPR: true, wantClose: "task bound to another job"},
		{name: "unrelated job", bound: "other", grand: "root", openPR: true, wantClose: "task bound to another job"},
		{name: "ancestry unresolved", bound: "other", grand: "lost", openPR: true, wantKeep: "reason=pr_state_unknown"},
		// #989 review: the parent's hk record holds no parent_job, and nothing
		// proves it has none (no harness, the spawned write's mark; not held
		// here). The grandparent the binding names may be its parent.
		{name: "parent record incomplete", bound: "grand", grand: "incomplete", openPR: true, wantKeep: "reason=pr_state_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newSweepGitFake(t)
			f := newPaneSweepFixture(t)
			f.withGit(g)
			cwd := g.worktree(t, "fix")
			pane := f.fixAuthor("fix", "parent", map[string]any{"cwd": cwd})
			f.store.records["fix"] = map[string]any{"job_id": "fix", "state": "spawned", "parent_job": "parent"}
			// The parent's spawned record names its own parent; root's names
			// none. A record with no parent_job is a root only when it holds
			// harness. lost is held nowhere, so the chain cannot be resolved
			// past parent.
			parent := map[string]any{"job_id": "parent", "task_id": float64(42), "state": "completed", "harness": "claude"}
			switch tc.grand {
			case "":
			case "incomplete":
				delete(parent, "harness")
			default:
				parent["parent_job"] = tc.grand
			}
			f.store.records["parent"] = parent
			f.store.records["grand"] = map[string]any{"job_id": "grand", "task_id": float64(42), "state": "completed"}
			f.store.records["root"] = map[string]any{"job_id": "root", "state": "completed", "harness": "claude"}
			g.head = paneSweepPRHead
			if tc.openPR {
				f.prChanges["42"] = []PRChange{{Number: 306, State: "open", Head: paneSweepPRHead}}
			}
			f.sweeper.TaskState = func(_ context.Context, task string) (TaskStatus, error) {
				if task != "42" {
					t.Errorf("task read %q, want the parent's task 42", task)
				}
				return TaskStatus{State: "reviewing", Category: "started", JobID: tc.bound}, nil
			}
			putEvent(t, f.a, "fix", "job.completed", map[string]any{"pane_id": pane})
			f.at(0)
			f.at(61)

			if tc.wantKeep != "" {
				if len(f.closed()) != 0 || f.reaped("fix") != nil {
					t.Fatalf("closed %v, want the author kept; info %q", f.closed(), f.info)
				}
				if !f.infoHas("task pane kept", "job=fix", "task=42", tc.wantKeep) {
					t.Fatalf("missing keep %s in %q", tc.wantKeep, f.info)
				}
				return
			}
			if !slices.Equal(f.closed(), []string{pane}) {
				t.Fatalf("closed %v, want the author closed; info %q", f.closed(), f.info)
			}
			notices := f.ownerNotices()
			if len(notices) != 1 {
				t.Fatalf("owner notices = %q, want one", notices)
			}
			if text := notices[0][slices.Index(notices[0], "--text")+1]; !strings.Contains(text, tc.wantClose) {
				t.Fatalf("notice text = %q, want the basis %q", text, tc.wantClose)
			}
		})
	}
}

// rebindInherited takes the task over from the parent and from up to
// paneSweepAncestryDepth hops above it (isAncestorJob from the parent), so a
// failed rebind can leave the binding on the last of those jobs. The sweep
// follows the same chain: such an author gets the open-PR check (here no open
// PR, so it closes as the base did), and only a binding past that budget is
// unresolved (#989 review).
func TestPaneSweepFixAuthorBoundToTheLastRebindableAncestor_hk7573(t *testing.T) {
	for _, tc := range []struct {
		name     string
		hops     int // hops above the parent the binding names
		wantKeep string
	}{
		{name: "last ancestor rebind follows", hops: paneSweepAncestryDepth},
		{name: "past the rebind budget", hops: paneSweepAncestryDepth + 1, wantKeep: "reason=pr_state_unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newSweepGitFake(t)
			f := newPaneSweepFixture(t)
			f.withGit(g)
			cwd := g.worktree(t, "fix")
			pane := f.fixAuthor("fix", "a0", map[string]any{"cwd": cwd})
			for i := range paneSweepAncestryDepth + 2 {
				f.store.records[fmt.Sprintf("a%d", i)] = map[string]any{"job_id": fmt.Sprintf("a%d", i), "task_id": float64(42), "state": "completed", "harness": "claude", "parent_job": fmt.Sprintf("a%d", i+1)}
			}
			bound := fmt.Sprintf("a%d", tc.hops)
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "reviewing", Category: "started", JobID: bound}, nil
			}
			putEvent(t, f.a, "fix", "job.completed", map[string]any{"pane_id": pane})
			f.at(0)
			f.at(61)
			if tc.wantKeep != "" {
				if len(f.closed()) != 0 || !f.infoHas("task pane kept", "job=fix", tc.wantKeep) {
					t.Fatalf("closed %v, want kept %s; info %q", f.closed(), tc.wantKeep, f.info)
				}
				return
			}
			if !slices.Equal(f.closed(), []string{pane}) {
				t.Fatalf("closed %v, want the author closed after its PR check; info %q", f.closed(), f.info)
			}
			notices := f.ownerNotices()
			if len(notices) != 1 || !strings.Contains(notices[0][slices.Index(notices[0], "--text")+1], hk7510NoPRMatch) {
				t.Fatalf("owner notices = %q, want the PR-check close basis", notices)
			}
		})
	}
}
