package fleet

import (
	"context"
	"errors"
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

// Pane and tab ids are local to a herdr session: a shell that another session
// lists under the recorded ids and label is not the job's.
func TestPaneSweepKeepsAShellOfAnotherHerdrSession_hk11766(t *testing.T) {
	for _, tc := range []struct {
		name, opened, spawned string
		closes                bool
	}{
		{name: "the pane record names another", opened: "other"},
		{name: "the spawn receipt names another", spawned: "other"},
		{name: "both name the node's", opened: "default", spawned: "default", closes: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HERDR_SESSION", "")
			f := newPaneSweepFixture(t)
			f.job("j", "reviewer", "", map[string]any{"herdr_session": tc.spawned})
			h := newShellHerdr(f)
			pane := h.rows("j")
			putEvent(t, f.a, "j", eventPaneOpened, map[string]any{"pane_id": pane, "tab_id": "t-" + pane, "herdr_session": tc.opened})
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			f.passAt(f.endOf("j").Add(48 * time.Hour))
			if tc.closes {
				shellClosedOnce(t, f, "j", pane, 1)
				return
			}
			shellKept(t, f, "j")
			if f.paneRead() {
				t.Fatalf("the screen of another session's pane was read; %q", f.info)
			}
		})
	}
}

// An agent row that claims the pane on one listing the sweep already holds
// keeps it, though the next listing no longer has it.
func TestPaneSweepKeepsAShellAnyListingClaims_hk11766(t *testing.T) {
	for name, listing := range map[string]int{
		"the first listing after the settle":       1,
		"the listing after the session usage read": 4,
	} {
		t.Run(name, func(t *testing.T) {
			f, _, _, end := completedShell(t)
			settled, listed := false, 0
			sleep := f.a.Sleep
			f.a.Sleep = func(ctx context.Context, d time.Duration) error {
				settled = true
				return sleep(ctx, d)
			}
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				if settled && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					if listed++; listed == listing {
						return herdrList(t, "agents", []Agent{{Pane: "p-other", Tab: "t-other", Name: "agent-j", Status: "working"}})
					}
				}
				return base(c)
			}
			f.passAt(end.Add(24 * time.Hour))
			shellKept(t, f, "j")
			if listed < listing {
				t.Fatalf("only %d listings after the settle; %q", listed, f.info)
			}
		})
	}
}

// A newer completion written while the screen is saved or the shell settles
// is the job's end: the day starts from it.
func TestPaneSweepWaitsAgainAfterASecondCompletion_hk11766(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("j", "reviewer", "")
	h := newShellHerdr(f)
	pane := h.shell("j")
	putEvent(t, f.a, "j", "job.completed", map[string]any{})
	sleep := f.a.Sleep
	f.a.Sleep = func(ctx context.Context, d time.Duration) error {
		f.a.Sleep = sleep
		putEvent(t, f.a, "j", "job.reprompted", map[string]any{})
		putEvent(t, f.a, "j", "job.completed", map[string]any{})
		return sleep(ctx, d)
	}
	f.passAt(f.endOf("j").Add(24 * time.Hour))
	shellKept(t, f, "j")
	if !f.infoHas("task pane kept", "job=j", "reason=job_changed") {
		t.Fatalf("info lines = %q", f.info)
	}
	second := f.endOf("j")
	f.passAt(second.Add(24*time.Hour - time.Second))
	shellKept(t, f, "j")
	f.passAt(second.Add(24 * time.Hour))
	shellClosedOnce(t, f, "j", pane, 2)
}

// The last proof comes after the intent is written, which can wait: a command
// typed meanwhile keeps the pane, and the intent is withdrawn.
func TestPaneSweepKeepsAShellThatStartsWorkDuringTheIntentWrite_hk11766(t *testing.T) {
	f, h, _, end := completedShell(t)
	saved, started := false, false
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ") {
			saved = true
		}
		return base(c)
	}
	// The ledger reads its clock as it writes; after the screen read the first
	// write is the close's intent.
	clock := f.a.Arbiter.Now
	f.a.Arbiter.Now = func() time.Time {
		if saved && !started {
			started, h.info = true, shellInfo("1627", "2000", "2000")
		}
		return clock()
	}
	f.passAt(end.Add(24 * time.Hour))
	shellKept(t, f, "j")
	j, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if _, open := paneSweepEndIntent(j); !started || open {
		t.Fatalf("command started %v, intent still open %v; %q", started, open, f.info)
	}
}

// A live implementer's shell closes because its task ended; the node stops
// before the reap and the task opens again with the same job. The closed pane
// still gets its job.reaped, and the worktree stays. A pane the close never
// took, busy or not, keeps the job, and the intent is withdrawn.
func TestPaneSweepFinishesALeftoverCloseOfAReopenedTask_hk11766(t *testing.T) {
	for name, landed := range map[string]bool{"the pane is gone": true, "the shell is still there": false, "a command runs in the shell": false} {
		t.Run(name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			g := newSweepGitFake(t)
			f.withGit(g)
			f.job("j", "implementer", "42", map[string]any{"cwd": g.worktree(t, "j-checkout")})
			f.tasks["42"], f.category["42"] = "deployed", "completed"
			h := newShellHerdr(f)
			pane := h.shell("j")
			h.fail["pane close"] = Result{Code: 1, Err: "node stopped"}
			first := f.now
			f.passAt(first)
			f.passAt(first.Add(24 * time.Hour))
			if len(f.closed()) != 1 || f.reaped("j") != nil {
				t.Fatalf("closed %v, reaped %v; %q", f.closed(), f.reaped("j"), f.info)
			}
			if landed {
				h.drop(pane)
			}
			if name == "a command runs in the shell" {
				h.info = shellInfo("1627", "2000", "2000")
			}
			f.restart()
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "developing", Category: "started", JobID: "j"}, nil
			}
			f.passAt(first.Add(25 * time.Hour))
			f.passAt(first.Add(26 * time.Hour))
			if landed {
				shellClosedOnce(t, f, "j", pane, 0)
				if slices.ContainsFunc(f.runner.Calls, func(c Command) bool {
					return c.Name == "git" && slices.Contains(c.Args, "remove")
				}) {
					t.Fatalf("the reopened task's worktree was removed; %q", f.info)
				}
				return
			}
			j, err := f.a.job("j")
			if err != nil {
				t.Fatal(err)
			}
			if _, open := paneSweepEndIntent(j); open || f.reaped("j") != nil {
				t.Fatalf("intent open %v, reaped %v; %q", open, f.reaped("j"), f.info)
			}
		})
	}
}

// Until the reap, another pane may hold the closed pane's id, or another agent
// the job's name. Neither withdraws the intent: the job is reaped once they are
// gone.
func TestPaneSweepKeepsTheIntentWhileAnotherHoldsThePane_hk11766(t *testing.T) {
	for _, name := range []string{"another pane has the id", "an agent has the job's name"} {
		t.Run(name, func(t *testing.T) {
			f, h, pane, task := closedButNotReaped(t)
			task("developing", nil)
			switch name {
			case "another pane has the id":
				h.panes = append(h.panes, Pane{Pane: pane, Tab: "t-other"})
				h.tabs = append(h.tabs, Tab{ID: "t-other", Label: "other"})
			case "an agent has the job's name":
				h.agents = append(h.agents, Agent{Pane: "p-other", Tab: "t-other", Name: "agent-j", Status: "working"})
			}
			f.passAt(f.now.Add(time.Hour))
			j, err := f.a.job("j")
			if err != nil {
				t.Fatal(err)
			}
			if _, open := paneSweepEndIntent(j); !open || f.reaped("j") != nil {
				t.Fatalf("intent open %v, reaped %v; %q", open, f.reaped("j"), f.info)
			}
			h.drop(pane)
			h.agents = slices.DeleteFunc(h.agents, func(ag Agent) bool { return ag.Name == "agent-j" })
			f.passAt(f.now.Add(time.Hour))
			shellClosedOnce(t, f, "j", pane, 0)
		})
	}
}

// A task that cannot be read is not a task that still ends the job: the job
// waits, however old its loss, and is finished as the next read says.
func TestPaneSweepWaitsForTheTaskBeforeFinishingAClose_hk11766(t *testing.T) {
	f, _, pane, task := closedButNotReaped(t)
	putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "watch ended"})
	task("", errors.New("hk is down"))
	f.passAt(f.now.Add(48 * time.Hour))
	if f.reaped("j") != nil || !f.infoHas("task pane kept", "job=j", "reason=task_read_failed") {
		t.Fatalf("reaped %v; %q", f.reaped("j"), f.info)
	}
	task("developing", nil)
	f.passAt(f.now.Add(time.Hour))
	// A reap for a reopened task logs nothing about the worktree.
	if f.reaped("j") == nil || f.infoHas("task worktree", "job=j") {
		t.Fatalf("reaped %v; %q", f.reaped("j"), f.info)
	}
}

// closedButNotReaped is an implementer whose task ended and whose leftover
// shell a stopped node closed without reaping the job. task sets what the next
// reads of its task answer.
func closedButNotReaped(t *testing.T) (f *paneSweepFixture, h *shellHerdr, pane string, task func(state string, err error)) {
	t.Helper()
	f = newPaneSweepFixture(t)
	g := newSweepGitFake(t)
	f.withGit(g)
	f.job("j", "implementer", "42", map[string]any{"cwd": g.worktree(t, "j-checkout")})
	f.tasks["42"], f.category["42"] = "deployed", "completed"
	h = newShellHerdr(f)
	pane = h.shell("j")
	h.fail["pane close"] = Result{Code: 1, Err: "node stopped"}
	first := f.now
	f.passAt(first)
	f.passAt(first.Add(24 * time.Hour))
	if len(f.closed()) != 1 || f.reaped("j") != nil {
		t.Fatalf("closed %v, reaped %v; %q", f.closed(), f.reaped("j"), f.info)
	}
	h.drop(pane)
	f.restart()
	return f, h, pane, func(state string, err error) {
		f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
			category := "started"
			if state == "deployed" {
				category = "completed"
			}
			return TaskStatus{State: state, Category: category, JobID: "j"}, err
		}
	}
}

// An implementer keeps its shell while an open PR matches its worktree, also on
// the ends whose ordinary close does not wait for one.
func TestPaneSweepKeepsTheShellOfAnOpenPR_hk11766(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(t *testing.T, f *paneSweepFixture)
	}{
		{"its task moved to another job", func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "developing", Category: "started", JobID: "unrelated"}, nil
			}
		}},
		{"it was revoked", func(t *testing.T, f *paneSweepFixture) {
			f.tasks["42"], f.category["42"] = "developing", "started"
			putEvent(t, f.a, "j", "job.revoked", map[string]any{})
		}},
		{"a quota hand-over loss", func(t *testing.T, f *paneSweepFixture) {
			f.tasks["42"], f.category["42"] = "developing", "started"
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": "p-j", "reason": "quota_stop", "pool": "example"})
		}},
	} {
		for state, reason := range map[string]string{"open": "open_pr", "merged": ""} {
			t.Run(tc.name+", PR "+state, func(t *testing.T) {
				f := newPaneSweepFixture(t)
				g := newSweepGitFake(t)
				f.withGit(g)
				f.job("j", "implementer", "42", map[string]any{"cwd": g.worktree(t, "j-checkout")})
				f.prChanges["42"] = []PRChange{{Number: 7, State: state, Head: paneSweepTestHead}}
				h := newShellHerdr(f)
				pane := h.shell("j")
				tc.end(t, f)
				ends := len(f.eventsOf("j", endKinds...))
				first := f.now
				f.passAt(first)
				f.passAt(first.Add(48 * time.Hour))
				if reason == "" {
					shellClosedOnce(t, f, "j", pane, ends)
					return
				}
				shellKept(t, f, "j")
				if !f.infoHas("task pane kept", "job=j", "reason="+reason) {
					t.Fatalf("info lines = %q", f.info)
				}
			})
		}
	}
}
