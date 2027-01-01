package fleet

import (
	"errors"
	"maps"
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

// unrestoredPanes answers a pane list of "gone" and "open". "gone" has no
// process info, and get is what `pane get` answers for it.
func unrestoredPanes(t *testing.T, info, get Result) *App {
	t.Helper()
	a := testApp(t)
	a.Runner = &fakeRunner{Do: func(c Command) Result {
		switch strings.Join(c.Args, " ") {
		case "pane list":
			return Result{Out: `{"result":{"panes":[{"pane_id":"gone"},{"pane_id":"open"}]}}`}
		case "pane process-info --pane gone":
			return info
		case "pane process-info --pane open":
			return Result{Out: `{"result":{"process_info":{"shell_pid":101,"foreground_processes":[]}}}`}
		case "pane get gone":
			return get
		}
		return Result{Code: 1, Err: "unexpected call"}
	}}
	return a
}

const (
	unrestoredInfo = `{"error":{"code":"pane_not_found","message":"pane gone not found"}}`
	unrestoredGet  = `{"result":{"pane":{"pane_id":"gone","restore_error":"Saved directory is unavailable."}}}`
)

func TestBrowserShellsUnrestoredPane(t *testing.T) {
	a := unrestoredPanes(t, Result{Code: 1, Err: unrestoredInfo}, Result{Out: unrestoredGet})
	shells, err := a.BrowserShells(t.Context())
	if err != nil || !maps.Equal(shells, map[string]int{"open": 101}) {
		t.Fatalf("shells %v, error %v", shells, err)
	}
}

func TestBrowserShellsUnprovenPane(t *testing.T) {
	missing := Result{Code: 1, Err: unrestoredInfo}
	restored := Result{Out: unrestoredGet}
	for _, tc := range []struct {
		name, code string
		info, get  Result
	}{
		{"another code", "session_not_found", Result{Code: 1, Err: `{"error":{"code":"session_not_found"}}`}, restored},
		{"get fails", "pane_not_found", missing, Result{Code: 1, Out: unrestoredGet}},
		{"another pane", "pane_not_found", missing, Result{Out: strings.Replace(unrestoredGet, `"gone"`, `"other"`, 1)}},
		{"blank restore error", "pane_not_found", missing, Result{Out: `{"result":{"pane":{"pane_id":"gone","restore_error":" "}}}`}},
		{"no restore error", "pane_not_found", missing, Result{Out: `{"result":{"pane":{"pane_id":"gone"}}}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			shells, err := unrestoredPanes(t, tc.info, tc.get).BrowserShells(t.Context())
			var pane *BrowserPaneError
			if shells != nil || !errors.As(err, &pane) || pane.Pane != "gone" || pane.Code != tc.code {
				t.Fatalf("shells %v, error %v", shells, err)
			}
		})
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
