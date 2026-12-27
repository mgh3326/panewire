package fleet

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func continuedSessionFixture(t *testing.T) *paneSweepFixture {
	t.Helper()
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42", map[string]any{
		"cwd": "/work/j", "harness_session": map[string]any{"kind": "claude", "id": "original"},
	})
	f.tasks["42"] = "merged"
	f.cwds[pane], f.sessions[pane] = "/work/j", `{"value":"copy"}`
	f.at(0)
	return f
}

func TestPaneSweepContinuedSession(t *testing.T) {
	f := continuedSessionFixture(t)
	f.at(59)
	if len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
		t.Fatalf("before one hour: %v %v", f.closed(), f.info)
	}
	f.at(60)
	if len(f.closed()) != 1 || f.reaped("j") == nil || !f.infoHas("task pane closed", "original", "copy", "continued") {
		t.Fatalf("closed=%v info=%v", f.closed(), f.info)
	}
}

func TestPaneSweepContinuedSessionRefusals(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*testing.T, *paneSweepFixture)
	}{
		{"name", func(t *testing.T, f *paneSweepFixture) { f.names["p-j"] = "other" }},
		{"tab", func(t *testing.T, f *paneSweepFixture) {
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				r := base(c)
				if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					r.Out = strings.ReplaceAll(r.Out, "t-p-j", "moved")
				}
				return r
			}
		}},
		{"cwd", func(t *testing.T, f *paneSweepFixture) { f.cwds["p-j"] = "/other" }},
		{"kind", func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": "/work/j", "harness_session": map[string]any{"kind": "codex", "id": "original"}})
		}},
		{"empty", func(t *testing.T, f *paneSweepFixture) { f.sessions["p-j"] = "" }},
		{"other session owner", func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-other", "harness_session": map[string]any{"id": "copy"}})
		}},
		{"new pane owner", func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-j"})
		}},
		{"unreadable", func(t *testing.T, f *paneSweepFixture) {
			if err := os.MkdirAll(filepath.Join(f.a.Jobs, "other", "events"), 0700); err != nil {
				t.Fatal(err)
			}
		}},
		{"interrupted", func(t *testing.T, f *paneSweepFixture) {
			f.status["p-j"] = "blocked"
			f.at(40)
			f.status["p-j"] = "done"
		}},
		{"taken during read", func(t *testing.T, f *paneSweepFixture) {
			f.onPaneRead(func() {
				putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-other", "harness_session": map[string]any{"id": "copy"}})
			})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			f.at(1)
			tc.change(t, f)
			f.info = nil
			f.at(61)
			if len(f.closed()) != 0 || !f.infoHas("job=j", "reason=session_mismatch") {
				t.Fatalf("closed=%v info=%v", f.closed(), f.info)
			}
		})
	}
}

func TestEndedSweepContinuedSessionStale(t *testing.T) {
	f := continuedSessionFixture(t)
	putEvent(t, f.a, "j", "job.completed", map[string]any{})
	f.endedSweep(1, time.Hour)
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "pane close p-j" {
			return Result{Code: 1, Err: "busy"}
		}
		return base(c)
	}
	f.endedSweep(1501, time.Hour)
	if f.sweeper.staleOpen != 1 || !f.infoHas("reason=close_failed") {
		t.Fatalf("stale=%d info=%v", f.sweeper.staleOpen, f.info)
	}
	f.cwds["p-j"] = "/other"
	f.endedSweep(1502, time.Hour)
	if f.sweeper.staleOpen != 0 {
		t.Fatalf("stale=%d", f.sweeper.staleOpen)
	}
}
