package fleet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

// The pane of an ended job whose agent is gone is a bare shell: no agent row
// names it, so only the pane list, its own tab and its process info can prove
// it (hk 11766, docs/pane-sweep.md, "Leftover shells").

// shellHerdr is a herdr whose agent, pane and tab rows and process info the
// test sets: a leftover shell has a pane row and a tab row and no agent row.
type shellHerdr struct {
	f      *paneSweepFixture
	agents []Agent
	panes  []Pane
	tabs   []Tab
	info   string            // the process-info answer
	fail   map[string]Result // herdr command ("pane close", …) → its answer
}

// shellInfo is a process-info answer with the shell pid, the foreground group
// and the foreground process ids.
func shellInfo(shell, group string, pids ...string) string {
	for i, pid := range pids {
		pids[i] = `{"pid":` + pid + `,"name":"zsh"}`
	}
	return `{"result":{"process_info":{"shell_pid":` + shell + `,"foreground_process_group_id":` + group +
		`,"foreground_processes":[` + strings.Join(pids, ",") + `]}}}`
}

func newShellHerdr(f *paneSweepFixture) *shellHerdr {
	h := &shellHerdr{f: f, info: shellInfo("1627", "1627", "1627"), fail: map[string]Result{}}
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name != "herdr" || len(c.Args) < 2 {
			return base(c)
		}
		command := c.Args[0] + " " + c.Args[1]
		if answer, ok := h.fail[command]; ok {
			return answer
		}
		switch command {
		case "agent list":
			return herdrList(f.t, "agents", h.agents)
		case "pane list":
			return herdrList(f.t, "panes", h.panes)
		case "tab list":
			return herdrList(f.t, "tabs", h.tabs)
		case "pane process-info":
			return Result{Out: h.info}
		case "pane close":
			h.drop(c.Args[2])
		}
		return base(c)
	}
	return h
}

func (h *shellHerdr) drop(pane string) {
	h.panes = slices.DeleteFunc(h.panes, func(p Pane) bool { return p.Pane == pane })
	h.tabs = slices.DeleteFunc(h.tabs, func(tab Tab) bool { return tab.ID == "t-"+pane })
}

// rows lists id's pane as a bare shell in its own tab.
func (h *shellHerdr) rows(id string) string {
	pane := "p-" + id
	h.panes = append(h.panes, Pane{Pane: pane, Tab: "t-" + pane})
	h.tabs = append(h.tabs, Tab{ID: "t-" + pane, Label: "agent-" + id})
	return pane
}

// opened records, as a spawn does, the pane and tab id's spawn opened.
func (h *shellHerdr) opened(id, pane, tab string) {
	putEvent(h.f.t, h.f.a, id, eventPaneOpened, map[string]any{"pane_id": pane, "tab_id": tab, "label": "agent-" + id})
}

// shell is a seeded job's pane after its agent went.
func (h *shellHerdr) shell(id string) string {
	pane := h.rows(id)
	h.opened(id, pane, "t-"+pane)
	return pane
}

// completedShell is an implementer that completed, its task deployed and its
// agent gone, and the time its job ended.
func completedShell(t *testing.T) (*paneSweepFixture, *shellHerdr, string, time.Time) {
	t.Helper()
	f := newPaneSweepFixture(t)
	f.job("j", "implementer", "42")
	f.tasks["42"], f.category["42"] = "deployed", "completed"
	h := newShellHerdr(f)
	pane := h.shell("j")
	putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
	return f, h, pane, f.endOf("j")
}

func (f *paneSweepFixture) endOf(id string) time.Time {
	f.t.Helper()
	j, err := f.a.job(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return j.At
}

func (f *paneSweepFixture) eventsOf(id string, kinds ...string) []Event {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return slices.DeleteFunc(events, func(ev Event) bool { return !slices.Contains(kinds, ev.Kind) })
}

func (f *paneSweepFixture) paneRead() bool {
	return slices.ContainsFunc(f.runner.Calls, func(c Command) bool {
		return c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ")
	})
}

var endKinds = []string{"job.completed", "job.lost", "job.revoked", "job.handed_off"}

// shellClosedOnce checks the one close of a leftover shell: one job.reaped that
// says so, no end beyond the ends the job had, and no lane event.
func shellClosedOnce(t *testing.T, f *paneSweepFixture, id, pane string, ends int) {
	t.Helper()
	if got := f.closed(); !slices.Equal(got, []string{pane}) {
		t.Fatalf("closed %v, want %s once; %q", got, pane, f.info)
	}
	reaped := f.eventsOf(id, "job.reaped")
	if len(reaped) != 1 || reaped[0].Payload["leftover_shell"] != true {
		t.Fatalf("job.reaped = %+v", reaped)
	}
	if got := f.eventsOf(id, endKinds...); len(got) != ends {
		t.Fatalf("end events = %+v, want %d", got, ends)
	}
	if notices := f.ownerNotices(); len(notices) != 0 {
		t.Fatalf("lane events = %q", notices)
	}
}

func shellKept(t *testing.T, f *paneSweepFixture, id string) {
	t.Helper()
	if len(f.closed()) != 0 || f.reaped(id) != nil {
		t.Fatalf("closed %v, reaped %v; %q", f.closed(), f.reaped(id), f.info)
	}
}

func TestPaneSweepClosesALeftoverShellADayAfterTheEnd_hk11766(t *testing.T) {
	for _, tc := range []struct{ role, task string }{{"implementer", "42"}, {"reviewer", ""}} {
		t.Run(tc.role, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			g := newSweepGitFake(t)
			f.withGit(g)
			f.job("j", tc.role, tc.task, map[string]any{"cwd": g.worktree(t, "j-checkout")})
			f.tasks["42"], f.category["42"] = "deployed", "completed"
			h := newShellHerdr(f)
			pane := h.shell("j")
			putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
			savedFirst := false
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				if c.Name == "herdr" && strings.Join(c.Args, " ") == "pane close "+pane {
					savedFirst = screenDocPut(t, f.hk, "j") != nil
				}
				return base(c)
			}
			end := f.endOf("j")

			f.passAt(end.Add(24*time.Hour - time.Second))
			shellKept(t, f, "j")
			if f.paneRead() || !f.infoHas("task pane kept", "job=j", "reason=pane_unlisted") {
				t.Fatalf("a second early: screen read %v; %q", f.paneRead(), f.info)
			}
			f.passAt(end.Add(24 * time.Hour))
			shellClosedOnce(t, f, "j", pane, 1)
			if !savedFirst {
				t.Fatal("the screen was not in hk before the close")
			}
			if !f.infoHas("task pane closed", "job=j", "leftover_shell=true") {
				t.Fatalf("info lines = %q", f.info)
			}
			if state := f.store.records["j"]["state"]; state != "completed" {
				t.Fatalf("hk record = %v", state)
			}
			f.passAt(end.Add(25 * time.Hour))
			shellClosedOnce(t, f, "j", pane, 1)
		})
	}
}

// Every other ordinary end takes its shell the same way, and none tells a lane:
// not the completed author's notice, not the replaced job's.
func TestPaneSweepClosesALeftoverShellQuietly_hk11766(t *testing.T) {
	// The author's task is open and names another job: an agent's pane would be
	// closed with the completed-author notice.
	t.Run("completed author", func(t *testing.T) {
		f, _, pane, end := completedShell(t)
		f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
			return TaskStatus{State: "developing", JobID: "other"}, nil
		}
		f.passAt(end.Add(24 * time.Hour))
		shellClosedOnce(t, f, "j", pane, 1)
	})
	t.Run("completed author with no PR", func(t *testing.T) {
		r := newHK10036(t, hk10036Options{})
		h := newShellHerdr(r.f)
		pane := h.shell("j")
		r.f.passAt(r.f.endOf("j").Add(24 * time.Hour))
		shellClosedOnce(t, r.f, "j", pane, 2) // done's record and its relay copy
	})
	// A quota hand-over's loss is not final: an agent's pane would get a second,
	// final job.lost at its close.
	t.Run("lost to a quota hand-over", func(t *testing.T) {
		f := newPaneSweepFixture(t)
		f.job("j", "implementer", "42")
		f.tasks["42"] = "ready"
		h := newShellHerdr(f)
		pane := h.shell("j")
		putEvent(t, f.a, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "example"})
		f.passAt(f.endOf("j").Add(24 * time.Hour))
		shellClosedOnce(t, f, "j", pane, 1)
	})
	// An implementer that never completed, its task ended: the end is dated by
	// the first pass that saw it.
	t.Run("task ended", func(t *testing.T) {
		f := newPaneSweepFixture(t)
		f.job("j", "implementer", "42")
		f.tasks["42"], f.category["42"] = "deployed", "completed"
		h := newShellHerdr(f)
		pane := h.shell("j")
		first := f.now
		f.passAt(first)
		f.passAt(first.Add(24*time.Hour - time.Second))
		shellKept(t, f, "j")
		f.passAt(first.Add(24 * time.Hour))
		shellClosedOnce(t, f, "j", pane, 0)
	})
	t.Run("replaced", func(t *testing.T) {
		f := newPaneSweepFixture(t)
		f.job("j", "implementer", "42")
		f.tasks["42"] = "developing"
		h := newShellHerdr(f)
		pane := h.shell("j")
		putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "k"})
		first := f.now
		f.passAt(first)
		f.passAt(first.Add(24*time.Hour - time.Second))
		shellKept(t, f, "j")
		f.passAt(first.Add(24 * time.Hour))
		shellClosedOnce(t, f, "j", pane, 0)
	})
}

func TestPaneSweepKeepsAShellItCannotProve_hk11766(t *testing.T) {
	const pane, tab = "p-j", "t-p-j"
	own := func(h *shellHerdr) { h.opened("j", pane, tab) }
	info := func(answer string) func(*shellHerdr) {
		return func(h *shellHerdr) { h.info = answer }
	}
	for _, tc := range []struct {
		name   string
		record func(h *shellHerdr) // the pane records; own when nil
		herdr  func(h *shellHerdr)
	}{
		{name: "the label on another agent row", herdr: func(h *shellHerdr) {
			h.agents = []Agent{{Pane: "p-other", Tab: "t-other", Name: "agent-j", Status: "idle"}}
		}},
		{name: "the pane listed twice", herdr: func(h *shellHerdr) { h.panes = append(h.panes, h.panes[0]) }},
		{name: "a tab with a second pane", herdr: func(h *shellHerdr) { h.panes = append(h.panes, Pane{Pane: "p-2", Tab: tab}) }},
		{name: "a tab with another label", herdr: func(h *shellHerdr) { h.tabs[0].Label = "other" }},
		{name: "the tab listed twice", herdr: func(h *shellHerdr) { h.tabs = append(h.tabs, h.tabs[0]) }},
		{name: "the tab not listed", herdr: func(h *shellHerdr) { h.tabs = nil }},
		{name: "the tab list fails", herdr: func(h *shellHerdr) { h.fail["tab list"] = Result{Code: 1, Err: "tab list failed"} }},
		{name: "another tab than the recorded one", herdr: func(h *shellHerdr) {
			h.panes[0].Tab, h.tabs[0].ID = "t-2", "t-2"
		}},
		{name: "no pane record", record: func(*shellHerdr) {}},
		{name: "a record with no tab", record: func(h *shellHerdr) { h.opened("j", pane, "") }},
		{name: "a newest record of another pane", record: func(h *shellHerdr) { own(h); h.opened("j", "p-2", tab) }},
		{name: "a foreground process that is not the shell", herdr: info(shellInfo("1627", "1627", "2000"))},
		{name: "the shell and a second process", herdr: info(shellInfo("1627", "1627", "1627", "2000"))},
		{name: "another foreground group", herdr: info(shellInfo("1627", "2000", "1627"))},
		{name: "no foreground process", herdr: info(shellInfo("1627", "1627"))},
		{name: "zero ids", herdr: info(shellInfo("0", "0", "0"))},
		{name: "process-info fails", herdr: func(h *shellHerdr) {
			h.fail["pane process-info"] = Result{Code: 1, Err: "process-info failed"}
		}},
		{name: "no shell_pid", herdr: info(`{"result":{"process_info":{"foreground_process_group_id":1627,"foreground_processes":[{"pid":1627}]}}}`)},
		{name: "no foreground group", herdr: info(`{"result":{"process_info":{"shell_pid":1627,"foreground_processes":[{"pid":1627}]}}}`)},
		{name: "no foreground_processes", herdr: info(`{"result":{"process_info":{"shell_pid":1627,"foreground_process_group_id":1627}}}`)},
		{name: "a process with no pid", herdr: info(`{"result":{"process_info":{"shell_pid":1627,"foreground_process_group_id":1627,"foreground_processes":[{}]}}}`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.job("j", "implementer", "42")
			f.tasks["42"], f.category["42"] = "deployed", "completed"
			h := newShellHerdr(f)
			h.rows("j")
			if tc.record == nil {
				tc.record = own
			}
			tc.record(h)
			if tc.herdr != nil {
				tc.herdr(h)
			}
			putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
			f.passAt(f.endOf("j").Add(48 * time.Hour))
			shellKept(t, f, "j")
			if f.paneRead() || !f.infoHas("task pane kept", "job=j", "reason=pane_unlisted") {
				t.Fatalf("screen read %v; %q", f.paneRead(), f.info)
			}
		})
	}
}

// The second read comes after the screen save and the settle: what changed in
// between keeps the pane.
func TestPaneSweepKeepsAShellThatChangedBetweenTheReads_hk11766(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(h *shellHerdr)
	}{
		{"a command started", func(h *shellHerdr) { h.info = shellInfo("1627", "2000", "2000") }},
		{"another shell", func(h *shellHerdr) { h.info = shellInfo("1700", "1700", "1700") }},
		{"an agent row on the pane", func(h *shellHerdr) {
			h.agents = []Agent{{Pane: "p-j", Tab: "t-p-j", Name: "agent-j", Status: "idle", Session: []byte(`{"value":"sess-j"}`)}}
		}},
		{"an agent row with the label", func(h *shellHerdr) {
			h.agents = []Agent{{Pane: "p-other", Tab: "t-other", Name: "agent-j", Status: "working"}}
		}},
		{"a second pane in the tab", func(h *shellHerdr) { h.panes = append(h.panes, Pane{Pane: "p-2", Tab: "t-p-j"}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, h, _, end := completedShell(t)
			var settles []time.Duration
			sleep := f.a.Sleep
			f.a.Sleep = func(ctx context.Context, d time.Duration) error {
				settles = append(settles, d)
				tc.change(h)
				return sleep(ctx, d)
			}
			f.passAt(end.Add(24 * time.Hour))
			shellKept(t, f, "j")
			if !slices.Equal(settles, []time.Duration{FailedSpawnCloseSettle}) || !f.infoHas("task pane kept", "job=j", "reason=pane_unlisted") {
				t.Fatalf("settles %v; %q", settles, f.info)
			}
		})
	}
}

func TestPaneSweepKeepsALeftoverShellWhoseScreenCannotBeSaved_hk11766(t *testing.T) {
	f, h, pane, end := completedShell(t)
	h.fail["pane read"] = Result{Code: 1, Err: "pane read failed"}
	f.passAt(end.Add(24 * time.Hour))
	shellKept(t, f, "j")
	if !f.infoHas("task pane kept", "job=j", "reason=screen_save_failed") {
		t.Fatalf("info lines = %q", f.info)
	}
	delete(h.fail, "pane read")
	f.passAt(end.Add(25 * time.Hour))
	shellClosedOnce(t, f, "j", pane, 1)
}

func TestPaneSweepRetriesALeftoverShellCloseThatFailed_hk11766(t *testing.T) {
	for _, tc := range []struct {
		name      string
		answer    Result
		withdrawn bool // herdr said no, so the close did not happen
	}{
		{"refused", Result{Code: 1, Err: `{"error":{"code":"close_refused"}}`}, true},
		{"no answer", Result{Code: 1, Err: "timed out"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, h, pane, end := completedShell(t)
			h.fail["pane close"] = tc.answer
			f.passAt(end.Add(24 * time.Hour))
			j, err := f.a.job("j")
			if err != nil {
				t.Fatal(err)
			}
			if _, open := paneSweepEndIntent(j); f.reaped("j") != nil || open == tc.withdrawn {
				t.Fatalf("reaped %v, intent open %v; %q", f.reaped("j"), open, f.info)
			}
			if !f.infoHas("task pane kept", "job=j", "reason=close_failed") {
				t.Fatalf("info lines = %q", f.info)
			}
			delete(h.fail, "pane close")
			f.passAt(end.Add(25 * time.Hour))
			// The failed attempt is in the call log too.
			if got := f.closed(); !slices.Equal(got, []string{pane, pane}) || len(f.eventsOf("j", "job.reaped")) != 1 {
				t.Fatalf("closed %v; %q", got, f.info)
			}
		})
	}
}

// A node that stopped after the close and before job.reaped reaps the job on a
// later pass: once, still as a leftover shell, with no second end and no notice
// that a pane found gone would otherwise bring.
func TestPaneSweepReapsALeftoverShellAfterARestart_hk11766(t *testing.T) {
	for name, end := range map[string]struct {
		kind    string
		payload map[string]any
		task    string
	}{
		"completed":            {"job.completed", map[string]any{}, "deployed"},
		"lost to a quota stop": {"job.lost", map[string]any{"reason": "quota_stop", "pool": "example"}, "ready"},
		"replaced":             {"job.replaced", map[string]any{"replaced_by": "k"}, "ready"},
	} {
		t.Run(name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.job("j", "implementer", "42")
			f.tasks["42"] = end.task
			h := newShellHerdr(f)
			pane := h.shell("j")
			putEvent(t, f.a, "j", end.kind, end.payload)
			// herdr closes the pane and the node never reads the answer.
			h.fail["pane close"] = Result{Code: 1, Err: "node stopped"}
			at := f.now
			f.passAt(at)
			f.passAt(at.Add(25 * time.Hour))
			if len(f.closed()) != 1 || f.reaped("j") != nil {
				t.Fatalf("closed %v, reaped %v; %q", f.closed(), f.reaped("j"), f.info)
			}
			h.drop(pane)
			f.restart()
			f.passAt(at.Add(26 * time.Hour))
			f.passAt(at.Add(52 * time.Hour))
			ends := 1
			if end.kind == "job.replaced" {
				ends = 0
			}
			shellClosedOnce(t, f, "j", pane, ends)
		})
	}
}

func TestPaneSweepKeepsTheShellOfAJobItMustNotClose_hk11766(t *testing.T) {
	for _, tc := range []struct {
		name, role, reason string
		extra              map[string]any
		setup              func(f *paneSweepFixture)
	}{
		{name: "keep", role: "implementer", reason: "pane_unlisted", extra: map[string]any{"keep": true}},
		{name: "lead", role: "lead", extra: map[string]any{}},
		{name: "open PR", role: "implementer", reason: "open_pr", setup: func(f *paneSweepFixture) {
			f.prChanges["42"] = []PRChange{{Number: 1, State: "open", Head: paneSweepTestHead}}
		}},
		// A recorded silent close waits for its pane to be gone.
		{name: "a recorded silent close", role: "implementer", reason: "pane_unlisted", setup: func(f *paneSweepFixture) {
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "developing", JobID: "j"}, nil
			}
			j, err := f.a.job("j")
			if err != nil {
				f.t.Fatal(err)
			}
			if err := f.a.recordPaneSweepEndIntent(f.t.Context(), j, paneSweepSilentEnd("developing", paneSweepSilence{activity: f.now})); err != nil {
				f.t.Fatal(err)
			}
		}},
		// A loss that closes no live pane is settled once its pane is gone, not
		// by closing its shell, even when its task ended.
		{name: "a loss that does not close", role: "implementer", reason: "pane_unlisted", setup: func(f *paneSweepFixture) {
			putEvent(f.t, f.a, "j", "job.lost", map[string]any{"reason": "decision_unanswered"})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			g := newSweepGitFake(t)
			f.withGit(g)
			extra := map[string]any{"cwd": g.worktree(t, "j")}
			for key, value := range tc.extra {
				extra[key] = value
			}
			f.job("j", tc.role, "42", extra)
			f.tasks["42"], f.category["42"] = "deployed", "completed"
			h := newShellHerdr(f)
			pane := h.shell("j")
			if tc.name != "a loss that does not close" && tc.name != "a recorded silent close" {
				putEvent(t, f.a, "j", "job.completed", map[string]any{"pane_id": pane})
			}
			if tc.setup != nil {
				tc.setup(f)
			}
			at := f.now
			f.passAt(at)
			f.passAt(at.Add(49 * time.Hour))
			shellKept(t, f, "j")
			if f.paneRead() || (tc.reason != "" && !f.infoHas("task pane kept", "job=j", "reason="+tc.reason)) {
				t.Fatalf("screen read %v; %q", f.paneRead(), f.info)
			}
		})
	}
}
