package fleet

import (
	"strings"
	"testing"
)

func TestBrowserInventory(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("example", "implementer", "42", map[string]any{"cwd": "/work/example"})
	putEvent(t, f.a, "example", "job.completed", nil)
	jobs, err := f.a.BrowserJobs()
	if err != nil || len(jobs) != 1 || jobs[0].Worktree != "/work/example" || jobs[0].Pane != pane || jobs[0].Ended.IsZero() {
		t.Fatalf("ledger: %+v %v", jobs, err)
	}
	list := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if strings.Join(c.Args, " ") == "pane process-info --pane "+pane {
			return Result{Out: `{"result":{"process_info":{"shell_pid":101,"foreground_processes":[]}}}`}
		}
		return list(c)
	}
	shells, err := f.a.BrowserShells(t.Context())
	if err != nil || shells[pane] != 101 {
		t.Fatalf("shells: %v %v", shells, err)
	}
	f.runner.Do = list
	if _, err := f.a.BrowserShells(t.Context()); err == nil {
		t.Fatal("accepted missing shell")
	}
	f.paneList = false
	if _, err := f.a.BrowserShells(t.Context()); err == nil {
		t.Fatal("accepted failed pane list")
	}
	f.a.Jobs = t.TempDir() + "/missing"
	if _, err := f.a.BrowserJobs(); err == nil {
		t.Fatal("accepted missing ledger")
	}
}

func TestBrowserPendingWorktree(t *testing.T) {
	for _, kind := range []string{eventPaneOpened, eventBriefSubmitting} {
		t.Run(kind, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.job("old", "implementer", "42", map[string]any{"cwd": "/work/shared"})
			putEvent(t, f.a, "old", "job.completed", nil)
			putEvent(t, f.a, "pending", "job.claim", map[string]any{"task_id": "43"})
			putEvent(t, f.a, "pending", kind, map[string]any{"cwd": "/work/shared", "pane_id": "next"})
			jobs, err := f.a.BrowserJobs()
			if err != nil || len(jobs) != 2 || jobs[0].Worktree != jobs[1].Worktree || jobs[1].Worktree != "/work/shared" || !jobs[1].Ended.IsZero() {
				t.Fatalf("pending attempt %+v %v", jobs, err)
			}
		})
	}
}
