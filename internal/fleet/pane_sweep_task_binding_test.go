package fleet

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPaneSweepCompletedAuthorTaskBinding(t *testing.T) {
	for _, tc := range []struct {
		name       string
		minute     int
		state      string
		bound      string
		event      string
		unreadable bool
		keep       bool
		wantKeep   string
		wantClose  bool
		wantStale  int
	}{
		{name: "idle past grace", minute: 11, state: "reviewing", bound: "j", wantKeep: "task_bound"},
		{name: "past deadline", minute: 61, state: "reviewing", bound: "j", wantKeep: "task_bound"},
		{name: "stale", minute: int(paneSweepStaleAge/time.Minute) + 1, state: "reviewing", bound: "j", wantKeep: "task_bound", wantStale: 1},
		{name: "merged", minute: 61, state: "merged", bound: "j", wantClose: true},
		{name: "deployed", minute: 61, state: "deployed", bound: "j", wantClose: true},
		{name: "completed", minute: 61, state: "completed", bound: "j", wantClose: true},
		{name: "dropped", minute: 61, state: "dropped", bound: "j", wantClose: true},
		{name: "duplicate", minute: 61, state: "duplicate", bound: "j", wantClose: true},
		{name: "rebound", minute: 61, state: "reviewing", bound: "j-q1", wantClose: true},
		{name: "revoked", minute: 61, state: "reviewing", bound: "j", event: "job.revoked", wantClose: true},
		{name: "unreadable", minute: 61, unreadable: true, wantKeep: "pr_state_unknown"},
		{name: "keep within day", minute: 61, state: "reviewing", bound: "j", keep: true},
		{name: "keep past day", minute: int(paneSweepKeepAge/time.Minute) + 1, state: "reviewing", bound: "j", keep: true, wantClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			git := newSweepGitFake(t)
			f.withGit(git)
			cwd := git.worktree(t, "j")
			pane := f.job("j", "implementer", "42", map[string]any{"cwd": cwd, "keep": tc.keep})
			status := TaskStatus{State: "developing", JobID: "j"}
			var taskErr error
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return status, taskErr
			}
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			f.at(0)
			status = TaskStatus{State: tc.state, JobID: tc.bound}
			if tc.unreadable {
				taskErr = errors.New("task unavailable")
			}
			if tc.event != "" {
				putEvent(t, f.a, "j", tc.event, map[string]any{"outcome": "completed"})
			}
			f.at(tc.minute)

			if closed := f.closed(); (len(closed) > 0) != tc.wantClose {
				t.Fatalf("closed %v, want close %t for pane %s, info %v", closed, tc.wantClose, pane, f.info)
			}
			if tc.wantKeep != "" && !f.infoHas("task pane kept", "job=j", "task_state="+tc.state, "reason="+tc.wantKeep) {
				t.Fatalf("missing keep %s with state %q in %v", tc.wantKeep, tc.state, f.info)
			}
			if f.sweeper.staleOpen != tc.wantStale {
				t.Fatalf("stale count = %d, want %d", f.sweeper.staleOpen, tc.wantStale)
			}
		})
	}
}
