package fleet

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
)

// The node's end of a failed spawn (hk 10039). The fixture is the pane sweep's
// with its own herdr: agent, pane and tab rows the test sets, because a failed
// spawn's pane can be a bare shell that no agent row names.

type failedSpawnFixture struct {
	*paneSweepFixture
	agents []Agent
	panes  []Pane
	tabs   []Tab
	fail   map[string]bool // herdr command ("agent list", "pane close", …) → fails
}

var failedSpawnSources = []string{"cleanup_pending", "cleanup_refused"}

func newFailedSpawnFixture(t *testing.T) *failedSpawnFixture {
	t.Helper()
	f := &failedSpawnFixture{paneSweepFixture: newPaneSweepFixture(t), fail: map[string]bool{}}
	f.tasks["42"] = "ready"
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name != "herdr" || len(c.Args) < 2 {
			return base(c)
		}
		command := c.Args[0] + " " + c.Args[1]
		if f.fail[command] {
			return Result{Code: 1, Err: command + " failed"}
		}
		switch command {
		case "agent list":
			return herdrList(t, "agents", f.agents)
		case "pane list":
			return herdrList(t, "panes", f.panes)
		case "tab list":
			return herdrList(t, "tabs", f.tabs)
		case "pane close":
			f.agents = slices.DeleteFunc(f.agents, func(a Agent) bool { return a.Pane == c.Args[2] })
			f.panes = slices.DeleteFunc(f.panes, func(p Pane) bool { return p.Pane == c.Args[2] })
			f.tabs = slices.DeleteFunc(f.tabs, func(tab Tab) bool {
				return tab.ID == "t-"+c.Args[2] && !slices.ContainsFunc(f.panes, func(p Pane) bool { return p.Tab == tab.ID })
			})
		}
		return base(c)
	}
	return f
}

func herdrList[T any](t *testing.T, key string, rows []T) Result {
	t.Helper()
	if rows == nil {
		rows = []T{}
	}
	body, err := json.Marshal(map[string]any{"result": map[string]any{key: rows}})
	if err != nil {
		t.Fatal(err)
	}
	return Result{Out: string(body)}
}

// claim seeds a job as a spawn leaves it at its claim: the local claim and
// lease, and the hk record claimed.
func (f *failedSpawnFixture) claim(id string) {
	f.t.Helper()
	ctx := f.t.Context()
	if _, err := f.a.ledger().Claim(ctx, arbiter.Claim{Job: id, Lane: "owner", T: "T1", Role: "implementer", TaskID: "42", AgentLabel: "agent-" + id}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.a.ledger().RecordQuotaPool(ctx, arbiter.QuotaRun{Job: id, Profile: "cmd-dsflash41", Gate: arbiter.Gate{Pool: "example"}, Epoch: 1}); err != nil {
		f.t.Fatal(err)
	}
	if err := f.store.Claim(ctx, id, "42", "test-host"); err != nil {
		f.t.Fatal(err)
	}
}

// reclaim releases the job's lease and claims it again, as a retry under the
// same id does.
func (f *failedSpawnFixture) reclaim(id string) {
	f.t.Helper()
	ctx := f.t.Context()
	if err := f.a.releaseQuota(ctx, Job{ID: id, OwnerEpoch: 1}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.a.ledger().Claim(ctx, arbiter.Claim{ReclaimReleased: true, Job: id, Lane: "owner", T: "T1", Role: "implementer", TaskID: "42", AgentLabel: "agent-" + id}); err != nil {
		f.t.Fatal(err)
	}
}

// cleanup writes a failed spawn's records by the functions a spawn uses. The
// cleanup_pending source names the pane there and carries no label; the
// cleanup_refused one names it only in the refusal.
func (f *failedSpawnFixture) cleanup(id, source, pane string) {
	f.t.Helper()
	switch source {
	case "cleanup_pending":
		f.a.markSpawnUncertain(f.t.Context(), id, pane)
	case "cleanup_refused":
		f.a.recordCleanupRefused(f.t.Context(), Spawn{Job: id, Label: "agent-" + id}, pane, "claude", errors.New(FailedSpawnUnconfirmed))
		f.a.markSpawnUncertain(f.t.Context(), id, "")
	default:
		f.t.Fatalf("source %q", source)
	}
}

func (f *failedSpawnFixture) failedSpawn(id, source string) string {
	f.t.Helper()
	f.claim(id)
	f.cleanup(id, source, "p-"+id)
	return "p-" + id
}

// agentOn lists pane with an agent row named name.
func (f *failedSpawnFixture) agentOn(pane, name, status string) {
	f.agents = append(f.agents, Agent{Pane: pane, Tab: "t-" + pane, Name: name, Status: status})
	f.panes = append(f.panes, Pane{Pane: pane, Tab: "t-" + pane, Label: name})
	f.tabs = append(f.tabs, Tab{ID: "t-" + pane, Label: name})
}

// shellOn lists pane as a bare shell in a tab labelled label.
func (f *failedSpawnFixture) shellOn(pane, label string) {
	f.panes = append(f.panes, Pane{Pane: pane, Tab: "t-" + pane})
	f.tabs = append(f.tabs, Tab{ID: "t-" + pane, Label: label})
}

// passAt runs one pass age after the job's newest event.
func (f *failedSpawnFixture) passAt(id string, age time.Duration) []SweptPane {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	newest := events[0].when
	for _, ev := range events {
		if ev.when.After(newest) {
			newest = ev.when
		}
	}
	f.now = newest.Add(age)
	return f.runPass()
}

func (f *failedSpawnFixture) runPass() []SweptPane {
	f.t.Helper()
	swept, err := f.sweeper.pass(f.t.Context(), f.a, paneSweepOwnerAge)
	if err != nil {
		f.t.Fatal(err)
	}
	return swept
}

func (f *failedSpawnFixture) lost(id string) []map[string]any {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	var lost []map[string]any
	for _, ev := range events {
		if ev.Kind == "job.lost" {
			lost = append(lost, ev.Payload)
		}
	}
	return lost
}

// puts counts the hk writes of id since the fixture's call log held from calls.
func (f *failedSpawnFixture) puts(id string, from int) int {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	n := 0
	for _, call := range f.store.calls[from:] {
		if call == "put "+id {
			n++
		}
	}
	return n
}

func (f *failedSpawnFixture) mark() int {
	f.store.mu.Lock()
	defer f.store.mu.Unlock()
	return len(f.store.calls)
}

func (f *failedSpawnFixture) endedLines(id string) []string {
	var lines []string
	for _, line := range f.info {
		if strings.HasPrefix(line, "node ended a failed spawn job="+id+" ") {
			lines = append(lines, line)
		}
	}
	return lines
}

// wantLedgerEnd checks the ledger, the lease and the one log line of an end.
func (f *failedSpawnFixture) wantLedgerEnd(id, pane string, closed bool) {
	f.t.Helper()
	var want []string
	if closed {
		want = []string{pane}
	}
	if got := f.closed(); !slices.Equal(got, want) {
		f.t.Fatalf("closed panes = %v, want %v", got, want)
	}
	lost := f.lost(id)
	if len(lost) != 1 || str(lost[0], "reason") != SweepFailedSpawn || !payloadBool(lost[0], "final") || str(lost[0], "pane_id") != pane {
		f.t.Fatalf("job.lost = %v", lost)
	}
	if reaped := f.reaped(id); reaped == nil || str(reaped, "reason") != SweepFailedSpawn || str(reaped, "pane_id") != pane {
		f.t.Fatalf("job.reaped = %v", reaped)
	}
	wantPools(f.t, f.a, id)
	line := fmt.Sprintf("node ended a failed spawn job=%s pane=%s closed=%t reason=%s", id, pane, closed, SweepFailedSpawn)
	if got := f.endedLines(id); !slices.Equal(got, []string{line}) {
		f.t.Fatalf("ended lines = %q, want %q", got, line)
	}
}

func (f *failedSpawnFixture) wantEnded(id, pane string, closed bool) {
	f.t.Helper()
	rec := f.store.record(f.t, id)
	if str(rec, "state") != "lost" || str(rec, "end_reason") != SweepFailedSpawn {
		f.t.Fatalf("hk record = %v", rec)
	}
	f.wantLedgerEnd(id, pane, closed)
}

func (f *failedSpawnFixture) wantKept(id string) {
	f.t.Helper()
	if got := f.closed(); len(got) != 0 {
		f.t.Fatalf("closed panes = %v", got)
	}
	if rec := f.store.record(f.t, id); str(rec, "state") != "claimed" {
		f.t.Fatalf("hk record = %v", rec)
	}
	if lost, reaped := f.lost(id), f.reaped(id); len(lost) != 0 || reaped != nil {
		f.t.Fatalf("job.lost = %v, job.reaped = %v", lost, reaped)
	}
	wantPools(f.t, f.a, id, "example")
}

// Row 1: a list that cannot be read keeps pane and job until a later pass.
func TestFailedSpawnKeepsBothWhenAListCannotBeRead(t *testing.T) {
	for _, source := range failedSpawnSources {
		for _, list := range []string{"agent list", "pane list", "tab list"} {
			t.Run(source+"/"+list, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				pane := f.failedSpawn("j", source)
				f.agentOn(pane, "agent-j", "idle")
				f.fail[list] = true
				f.passAt("j", 25*time.Hour)
				f.wantKept("j")
				f.fail[list] = false
				f.passAt("j", 25*time.Hour)
				f.wantEnded("j", pane, true)
			})
		}
	}
}

// Row 2: the job's own agent, finished.
func TestFailedSpawnClosesItsIdleOrDoneAgent(t *testing.T) {
	for _, source := range failedSpawnSources {
		for _, status := range []string{"idle", "done"} {
			t.Run(source+"/"+status, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				pane := f.failedSpawn("j", source)
				f.agentOn(pane, "agent-j", status)
				swept := f.passAt("j", 25*time.Hour)
				f.wantEnded("j", pane, true)
				if want := []SweptPane{{Job: "j", Pane: pane, Role: "implementer", Reason: SweepFailedSpawn}}; !slices.Equal(swept, want) {
					t.Fatalf("swept = %v", swept)
				}
				mark := f.mark()
				f.passAt("j", 25*time.Hour)
				if n := f.puts("j", mark); n != 0 || len(f.lost("j")) != 1 || len(f.endedLines("j")) != 1 {
					t.Fatalf("a repeated pass wrote again: puts=%d lost=%v", n, f.lost("j"))
				}
			})
		}
	}
}

// Row 3: the job's own agent in any other status keeps pane and job.
func TestFailedSpawnKeepsBothWhileItsAgentIsNotFinished(t *testing.T) {
	for _, source := range failedSpawnSources {
		for _, status := range []string{"working", "blocked", "unknown", ""} {
			t.Run(source+"/"+status, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				pane := f.failedSpawn("j", source)
				f.agentOn(pane, "agent-j", status)
				f.passAt("j", 25*time.Hour)
				f.wantKept("j")
			})
		}
	}
}

// Row 4: a bare shell alone in the tab that carries the label.
func TestFailedSpawnClosesItsBareShell(t *testing.T) {
	for _, source := range failedSpawnSources {
		t.Run(source, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", source)
			f.shellOn(pane, "agent-j")
			f.passAt("j", 25*time.Hour)
			f.wantEnded("j", pane, true)
		})
	}
}

// Row 5: a listed pane nothing proves is the job's is kept, and the job ends.
func TestFailedSpawnKeepsAPaneNotProvenItsOwnAndEndsTheJob(t *testing.T) {
	cases := map[string]func(f *failedSpawnFixture, pane string){
		"another agent name": func(f *failedSpawnFixture, pane string) { f.agentOn(pane, "agent-other", "idle") },
		"another agent working": func(f *failedSpawnFixture, pane string) {
			f.agentOn(pane, "agent-other", "working")
		},
		"nameless agent":    func(f *failedSpawnFixture, pane string) { f.agentOn(pane, "", "idle") },
		"another tab label": func(f *failedSpawnFixture, pane string) { f.shellOn(pane, "agent-other") },
		"tab holds two panes": func(f *failedSpawnFixture, pane string) {
			f.shellOn(pane, "agent-j")
			f.panes = append(f.panes, Pane{Pane: "p-second", Tab: "t-" + pane})
		},
	}
	for _, source := range failedSpawnSources {
		for name, list := range cases {
			t.Run(source+"/"+name, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				pane := f.failedSpawn("j", source)
				list(f, pane)
				f.passAt("j", 25*time.Hour)
				f.wantEnded("j", pane, false)
				if !slices.ContainsFunc(f.panes, func(p Pane) bool { return p.Pane == pane }) {
					t.Fatal("the pane is gone")
				}
			})
		}
	}
}

// Row 6: no pane left, or none recorded, and no agent or tab with the label.
func TestFailedSpawnEndsAJobWithNoPaneLeft(t *testing.T) {
	for _, source := range failedSpawnSources {
		for name, recorded := range map[string]bool{"pane gone": true, "no pane_id": false} {
			t.Run(source+"/"+name, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				f.claim("j")
				pane := ""
				if recorded {
					pane = "p-j"
				}
				f.cleanup("j", source, pane)
				f.agentOn("p-other", "agent-other", "working")
				f.passAt("j", 25*time.Hour)
				f.wantEnded("j", pane, false)
			})
		}
	}
}

// Row 7: no pane left, or none recorded, but the label is still carried.
func TestFailedSpawnKeepsAJobWhoseLabelIsStillCarried(t *testing.T) {
	cases := map[string]func(f *failedSpawnFixture){
		"agent": func(f *failedSpawnFixture) {
			f.agents = append(f.agents, Agent{Pane: "p-moved", Name: "agent-j", Status: "idle"})
		},
		"tab": func(f *failedSpawnFixture) { f.tabs = append(f.tabs, Tab{ID: "t-moved", Label: "agent-j"}) },
	}
	for _, source := range failedSpawnSources {
		for _, recorded := range []string{"p-j", ""} {
			for name, carry := range cases {
				t.Run(source+"/pane="+recorded+"/"+name, func(t *testing.T) {
					f := newFailedSpawnFixture(t)
					f.claim("j")
					f.cleanup("j", source, recorded)
					carry(f)
					f.passAt("j", 25*time.Hour)
					f.wantKept("j")
				})
			}
		}
	}
}

// The job is judged only once its newest event of any kind is 24 h old.
func TestFailedSpawnWaitsADayAfterTheNewestEvent(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_refused")
	f.agentOn(pane, "agent-j", "idle")
	f.passAt("j", 24*time.Hour-time.Minute)
	f.wantKept("j")
	// Any later event starts the day again.
	f.now = f.now.Add(-time.Hour)
	if err := f.a.event(t.Context(), "j", "job.record_failed", map[string]any{"op": "x"}); err != nil {
		t.Fatal(err)
	}
	f.passAt("j", 24*time.Hour-time.Minute)
	f.wantKept("j")
	f.passAt("j", 24*time.Hour)
	f.wantEnded("j", pane, true)
}

// A spawned, terminal or reaped job, and a new claim with no cleanup record of
// its own, are not failed spawns.
func TestFailedSpawnRuleLeavesOtherJobs(t *testing.T) {
	event := func(kind string, payload map[string]any) func(f *failedSpawnFixture) {
		return func(f *failedSpawnFixture) {
			if err := f.a.event(f.t.Context(), "j", kind, payload); err != nil {
				f.t.Fatal(err)
			}
		}
	}
	cases := map[string]func(f *failedSpawnFixture){
		"spawned after the claim":              event("job.spawned", map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "role": "implementer", "task_id": "42"}),
		"completed":                            event("job.completed", map[string]any{}),
		"joined":                               event("job.joined", map[string]any{}),
		"revoked":                              event("job.revoked", map[string]any{}),
		"handed off":                           event("job.handed_off", map[string]any{}),
		"escalated":                            event("job.escalate", map[string]any{}),
		"lost for another reason":              event("job.lost", map[string]any{"reason": "pane_gone", "final": true}),
		"reaped":                               event("job.reaped", map[string]any{}),
		"reclaimed with no new cleanup record": func(f *failedSpawnFixture) { f.reclaim("j") },
	}
	for name, add := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.failedSpawn("j", "cleanup_refused")
			f.agentOn("p-j", "agent-j", "idle")
			add(f)
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			if _, taken := failedSpawnOf(Job{ID: "j", Events: events}); taken {
				t.Fatal("taken as a failed spawn")
			}
			mark := f.mark()
			f.passAt("j", 25*time.Hour)
			for _, lost := range f.lost("j") {
				if str(lost, "reason") == SweepFailedSpawn {
					t.Fatalf("job.lost = %v", lost)
				}
			}
			if lines := f.endedLines("j"); len(lines) != 0 || f.puts("j", mark) != 0 || len(f.closed()) != 0 {
				t.Fatalf("the rule acted: %q closed=%v", lines, f.closed())
			}
		})
	}
}

// The #563 guard: an open question of the pane keeps pane and job, also one
// that arrives between the two reads.
func TestFailedSpawnKeepsBothWhileAQuestionIsOpen(t *testing.T) {
	t.Run("asked before the pass", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.failedSpawn("j", "cleanup_pending")
		f.agentOn(pane, "agent-j", "idle")
		f.askQuestion(pane, f.now.Add(24*time.Hour))
		f.passAt("j", 25*time.Hour)
		f.wantKept("j")
		f.passAt("j", 48*time.Hour)
		f.wantEnded("j", pane, true)
	})
	t.Run("asked during the settle", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.failedSpawn("j", "cleanup_pending")
		f.agentOn(pane, "agent-j", "idle")
		f.a.Sleep = func(context.Context, time.Duration) error {
			f.askQuestion(pane, f.now)
			return nil
		}
		f.passAt("j", 25*time.Hour)
		f.wantKept("j")
	})
	t.Run("asked during the last list read", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.failedSpawn("j", "cleanup_pending")
		f.agentOn(pane, "agent-j", "idle")
		settled := false
		f.a.Sleep = func(context.Context, time.Duration) error { settled = true; return nil }
		base := f.runner.Do
		f.runner.Do = func(c Command) Result {
			if settled && c.Name == "herdr" && strings.Join(c.Args, " ") == "tab list" {
				f.askQuestion(pane, f.now)
			}
			return base(c)
		}
		f.passAt("j", 25*time.Hour)
		f.wantKept("j")
	})
}

// A close needs the same proof on both reads across the settle.
func TestFailedSpawnKeepsBothWhenThePaneChangesBetweenTheTwoReads(t *testing.T) {
	seq := int64(7)
	cases := map[string]struct {
		shell  bool
		change func(f *failedSpawnFixture)
	}{
		"idle to working":  {change: func(f *failedSpawnFixture) { f.agents[0].Status = "working" }},
		"idle to done":     {change: func(f *failedSpawnFixture) { f.agents[0].Status = "done" }},
		"state change seq": {change: func(f *failedSpawnFixture) { f.agents[0].StateChangeSeq = &seq }},
		"another agent":    {change: func(f *failedSpawnFixture) { f.agents[0].Name = "agent-other" }},
		"agent in the shell": {shell: true, change: func(f *failedSpawnFixture) {
			f.agents = append(f.agents, Agent{Pane: "p-j", Name: "agent-j", Status: "working"})
		}},
		"shell tab relabelled": {shell: true, change: func(f *failedSpawnFixture) { f.tabs[0].Label = "agent-other" }},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", "cleanup_refused")
			if c.shell {
				f.shellOn(pane, "agent-j")
			} else {
				f.agentOn(pane, "agent-j", "idle")
			}
			var slept []time.Duration
			f.a.Sleep = func(_ context.Context, d time.Duration) error {
				slept = append(slept, d)
				c.change(f)
				return nil
			}
			mark := f.mark()
			f.passAt("j", 25*time.Hour)
			f.wantKept("j")
			if !slices.Equal(slept, []time.Duration{FailedSpawnCloseSettle}) || f.puts("j", mark) != 0 {
				t.Fatalf("slept=%v puts=%d", slept, f.puts("j", mark))
			}
		})
	}
}

// A reused pane id is another job's pane: another agent name or another tab
// label is never closed.
func TestFailedSpawnNeverClosesAReusedPaneID(t *testing.T) {
	for name, list := range map[string]func(f *failedSpawnFixture){
		"another agent": func(f *failedSpawnFixture) { f.agentOn("p-j", "agent-next", "idle") },
		"another shell": func(f *failedSpawnFixture) { f.shellOn("p-j", "agent-next") },
		"another agent in a tab with this label": func(f *failedSpawnFixture) {
			f.agentOn("p-j", "agent-next", "idle")
			f.tabs[0].Label = "agent-j"
		},
		"same agent name, another tab label": func(f *failedSpawnFixture) {
			f.agentOn("p-j", "agent-j", "idle")
			f.tabs[0].Label = "agent-next"
		},
		"same agent name, not the tab it was opened in": func(f *failedSpawnFixture) {
			f.opened("j", "p-j", "t-first")
			f.agentOn("p-j", "agent-j", "idle")
		},
		"same shell label, not the tab it was opened in": func(f *failedSpawnFixture) {
			f.opened("j", "p-j", "t-first")
			f.shellOn("p-j", "agent-j")
		},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.failedSpawn("j", "cleanup_refused")
			list(f)
			f.passAt("j", 25*time.Hour)
			if got := f.closed(); len(got) != 0 {
				t.Fatalf("closed another job's pane: %v", got)
			}
		})
	}
}

// opened writes the record a spawn makes right after tab create.
func (f *failedSpawnFixture) opened(id, pane, tab string) {
	f.t.Helper()
	if err := f.a.event(f.t.Context(), id, eventPaneOpened, map[string]any{"pane_id": pane, "tab_id": tab}); err != nil {
		f.t.Fatal(err)
	}
}

// An agent list that names a pane the pane list does not, or names it in
// another tab, is judged again later.
func TestFailedSpawnKeepsBothWhileTheListsDisagree(t *testing.T) {
	for name, list := range map[string]func(f *failedSpawnFixture){
		"no pane row": func(f *failedSpawnFixture) {
			f.agents = []Agent{{Pane: "p-j", Name: "agent-j", Status: "idle"}}
		},
		"another tab": func(f *failedSpawnFixture) {
			f.agentOn("p-j", "agent-j", "idle")
			f.agents[0].Tab = "t-other"
		},
	} {
		for _, source := range failedSpawnSources {
			t.Run(name+"/"+source, func(t *testing.T) {
				f := newFailedSpawnFixture(t)
				f.failedSpawn("j", source)
				list(f)
				f.passAt("j", 25*time.Hour)
				f.wantKept("j")
			})
		}
	}
}

// A verdict that closes nothing has no settle, and its two reads still have to
// agree on the status.
func TestFailedSpawnKeepsBothWhenAWrongTabAgentChangesBetweenTheReads(t *testing.T) {
	for _, source := range failedSpawnSources {
		t.Run(source, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", source)
			f.agentOn(pane, "agent-j", "idle")
			f.tabs[0].Label = "agent-next"
			base, reads := f.runner.Do, 0
			f.runner.Do = func(c Command) Result {
				result := base(c)
				if c.Name == "herdr" && strings.Join(c.Args, " ") == "tab list" {
					if reads++; reads == 1 {
						f.agents[0].Status = "done"
					}
				}
				return result
			}
			f.passAt("j", 25*time.Hour)
			f.wantKept("j")
		})
	}
}

// The relay sends a final loss only with its owner lane, and takes an absent
// epoch for 1.
func TestFailedSpawnFinalLossNamesItsOwnerAndEpoch(t *testing.T) {
	f := newFailedSpawnFixture(t)
	f.failedSpawn("j", "cleanup_pending")
	f.passAt("j", 25*time.Hour)
	j, err := f.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	lost := f.lost("j")
	if len(lost) != 1 {
		t.Fatalf("job.lost = %v", lost)
	}
	epoch, ok := number(lost[0], "owner_epoch")
	if str(lost[0], "owner_lane") != "owner" || str(lost[0], "agent_label") != "agent-j" || !ok || uint64(epoch) != j.OwnerEpoch {
		t.Fatalf("job.lost = %v, owner epoch %d", lost[0], j.OwnerEpoch)
	}
}

// A retry under the same id that failed on another pane is not held by the
// earlier attempt's job.spawned: its pane and lane are not this attempt's.
func TestFailedSpawnEndsAReclaimedJobFromAnotherPane(t *testing.T) {
	for name, asking := range map[string]bool{"quiet": false, "asking": true} {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.claim("j")
			spawned := map[string]any{"pane_id": "p-old", "label": "agent-j", "hub_lane": "old-lane", "hub_lane_machine": "test-host"}
			if err := f.a.event(t.Context(), "j", "job.spawned", spawned); err != nil {
				t.Fatal(err)
			}
			if err := f.a.event(t.Context(), "j", "job.reaped", map[string]any{"pane_id": "p-old"}); err != nil {
				t.Fatal(err)
			}
			f.reclaim("j")
			f.cleanup("j", "cleanup_refused", "p-new")
			f.agentOn("p-new", "agent-j", "idle")
			if asking {
				f.askQuestion("p-new", f.now.Add(24*time.Hour))
			}
			f.runner.Calls = nil
			f.passAt("j", 25*time.Hour)
			if asking {
				if len(f.closed()) != 0 || len(f.lost("j")) != 0 || str(f.store.record(t, "j"), "state") != "claimed" {
					t.Fatalf("closed=%v lost=%v", f.closed(), f.lost("j"))
				}
				return
			}
			if got := f.closed(); !slices.Equal(got, []string{"p-new"}) {
				t.Fatalf("closed panes = %v", got)
			}
			if rec := f.store.record(t, "j"); str(rec, "state") != "lost" || len(f.lost("j")) != 1 {
				t.Fatalf("hk record = %v, job.lost = %v", rec, f.lost("j"))
			}
			for _, c := range f.runner.Calls {
				if c.Name == "panewire" && slices.Contains(c.Args, "old-lane") {
					t.Fatalf("the earlier attempt's lane was touched: %v", c.Args)
				}
			}
		})
	}
}

// Once a close this rule recorded has taken the pane, a later pass, also by a
// new sweeper, finishes the end whatever still carries the label.
func TestFailedSpawnFinishesACloseAfterAFailedHKWrite(t *testing.T) {
	cases := map[string]struct {
		before, after func(f *failedSpawnFixture)
	}{
		"split tab keeps the label": {before: func(f *failedSpawnFixture) {
			f.panes = append(f.panes, Pane{Pane: "p-side", Tab: "t-p-j"})
		}},
		"label carried elsewhere": {after: func(f *failedSpawnFixture) { f.agentOn("p-next", "agent-j", "working") }},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", "cleanup_refused")
			f.agentOn(pane, "agent-j", "idle")
			if c.before != nil {
				c.before(f)
			}
			f.store.putErr = errors.New("hk down")
			f.passAt("j", 25*time.Hour)
			if got := f.closed(); !slices.Equal(got, []string{pane}) || len(f.lost("j")) != 0 {
				t.Fatalf("closed=%v lost=%v", got, f.lost("j"))
			}
			if c.after != nil {
				c.after(f)
			}
			f.store.putErr = nil
			old := f.sweeper
			f.sweeper = &TaskPaneSweeper{Grace: old.Grace, TaskState: old.TaskState, PR: old.PR, WorkRoot: old.WorkRoot, Info: old.Info, Exclusive: old.Exclusive}
			f.runPass() // no further day
			f.wantEnded("j", pane, true)
		})
	}
}

// A close that failed says nothing about a pane that then answers to another id.
func TestFailedSpawnKeepsBothWhenAFailedCloseLeavesTheAgentElsewhere(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_pending")
	f.agentOn(pane, "agent-j", "idle")
	f.fail["pane close"] = true
	f.passAt("j", 25*time.Hour)
	f.fail["pane close"] = false
	f.agents, f.panes, f.tabs = nil, nil, nil
	f.agentOn("p-moved", "agent-j", "working")
	f.runner.Calls = nil
	f.runPass()
	f.wantKept("j")
}

// The shared final-loss path announces no loss for work hk holds completed or
// for a job another took over; this end is announced no differently.
func TestFailedSpawnAnnouncesNoLossForWorkCompletedOrTakenOver(t *testing.T) {
	cases := map[string]struct {
		record   map[string]any
		replaced bool
		relayed  bool
	}{
		"hk completed":           {record: map[string]any{"state": "completed"}},
		"hk names a successor":   {record: map[string]any{"state": "lost", "end_reason": "handed_over_to=next"}},
		"ledger says replaced":   {replaced: true},
		"hk lost by another end": {record: map[string]any{"state": "lost"}, relayed: true},
		"hk escalated":           {record: map[string]any{"state": "escalated"}, relayed: true},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.failedSpawn("j", "cleanup_pending")
			if c.record != nil {
				// hk completes only a spawned record.
				if err := f.store.Put(t.Context(), "j", map[string]any{"state": "spawned"}); err != nil {
					t.Fatal(err)
				}
				if err := f.store.Put(t.Context(), "j", c.record); err != nil {
					t.Fatal(err)
				}
			}
			if c.replaced {
				if err := f.a.event(t.Context(), "j", "job.replaced", map[string]any{"replaced_by": "next"}); err != nil {
					t.Fatal(err)
				}
			}
			f.passAt("j", 25*time.Hour)
			lost := f.lost("j")
			if len(lost) != 1 || f.reaped("j") == nil {
				t.Fatalf("job.lost = %v, job.reaped = %v", lost, f.reaped("j"))
			}
			if got := str(lost[0], "owner_lane"); (got == "owner") != c.relayed || got != "" && got != "owner" {
				t.Fatalf("owner_lane = %q, relayed want %t", got, c.relayed)
			}
		})
	}
}

// A successor is recorded without the job's locks, also while the job is being
// ended.
func TestFailedSpawnAnnouncesNoLossForAJobReplacedDuringItsEnd(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_pending")
	f.agentOn(pane, "agent-j", "idle")
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			if err := f.a.event(t.Context(), "j", "job.replaced", map[string]any{"replaced_by": "next"}); err != nil {
				t.Fatal(err)
			}
		}
		return base(c)
	}
	f.passAt("j", 25*time.Hour)
	lost := f.lost("j")
	if len(lost) != 1 || str(lost[0], "owner_lane") != "" || f.reaped("j") == nil {
		t.Fatalf("job.lost = %v, job.reaped = %v", lost, f.reaped("j"))
	}
}

// A pass canceled right after its close still records it, so a later pass
// finishes the end although the split tab keeps the label.
func TestFailedSpawnRecordsTheCloseOfACanceledPass(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_pending")
	f.agentOn(pane, "agent-j", "idle")
	f.panes = append(f.panes, Pane{Pane: "p-side", Tab: "t-" + pane})
	ctx, cancel := context.WithCancel(t.Context())
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		result := base(c)
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			cancel()
		}
		return result
	}
	f.store.putErr = errors.New("hk down")
	f.now = f.now.Add(26 * time.Hour)
	if _, err := f.sweeper.pass(ctx, f.a, paneSweepOwnerAge); err != nil {
		t.Fatal(err)
	}
	if got := f.closed(); !slices.Equal(got, []string{pane}) || len(f.lost("j")) != 0 {
		t.Fatalf("closed=%v lost=%v", got, f.lost("j"))
	}
	f.store.putErr = nil
	f.runPass()
	f.wantEnded("j", pane, true)
}

// A failed screen save or pane close keeps the job, and the next pass finishes
// it with one hk write and one final job.lost.
func TestFailedSpawnRetriesAFailedScreenSaveOrClose(t *testing.T) {
	for _, command := range []string{"pane read", "pane close"} {
		t.Run(command, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", "cleanup_pending")
			f.agentOn(pane, "agent-j", "idle")
			f.fail[command] = true
			f.passAt("j", 25*time.Hour)
			if rec := f.store.record(t, "j"); str(rec, "state") != "claimed" || len(f.lost("j")) != 0 || f.reaped("j") != nil {
				t.Fatalf("the job was ended: %v %v", rec, f.lost("j"))
			}
			wantPools(t, f.a, "j", "example")
			if command == "pane read" && len(f.closed()) != 0 {
				t.Fatalf("closed with no saved screen: %v", f.closed())
			}
			f.fail[command] = false
			f.runner.Calls = nil
			mark := f.mark()
			f.passAt("j", 25*time.Hour)
			f.wantEnded("j", pane, true)
			if n := f.puts("j", mark); n != 1 {
				t.Fatalf("hk writes = %d", n)
			}
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			records := 0
			for _, ev := range events {
				if ev.Kind == failedSpawnClosedKind {
					records++
				}
			}
			if records != 1 {
				t.Fatalf("close records = %d", records)
			}
		})
	}
}

func TestFailedSpawnRetriesAFailedHKWrite(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_refused")
	f.agentOn(pane, "agent-j", "idle")
	f.store.putErr = errors.New("hk down")
	f.passAt("j", 25*time.Hour)
	if len(f.lost("j")) != 0 || f.reaped("j") != nil || len(f.endedLines("j")) != 0 {
		t.Fatalf("the ledger ran ahead of hk: %v", f.lost("j"))
	}
	wantPools(t, f.a, "j", "example")
	f.store.putErr = nil
	mark := f.mark()
	f.passAt("j", 25*time.Hour)
	f.wantEnded("j", pane, true) // the first pass closed it
	if n := f.puts("j", mark); n != 1 {
		t.Fatalf("hk writes = %d", n)
	}
}

// A lease release that fails leaves the reap for the next pass, which writes
// neither hk nor job.lost again and does not wait another day.
func TestFailedSpawnRetriesAFailedLeaseRelease(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_pending")
	f.agentOn(pane, "agent-j", "idle")
	db, err := sql.Open("sqlite", f.a.ledger().DB)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`CREATE TRIGGER refuse_release BEFORE DELETE ON quota_pool_records BEGIN SELECT RAISE(ABORT, 'refused'); END`); err != nil {
		t.Fatal(err)
	}
	mark := f.mark()
	f.passAt("j", 25*time.Hour)
	if len(f.lost("j")) != 1 || f.reaped("j") != nil || len(f.endedLines("j")) != 0 || f.puts("j", mark) != 1 {
		t.Fatalf("lost=%v reaped=%v puts=%d", f.lost("j"), f.reaped("j"), f.puts("j", mark))
	}
	wantPools(t, f.a, "j", "example")
	if _, err := db.Exec(`DROP TRIGGER refuse_release`); err != nil {
		t.Fatal(err)
	}
	mark = f.mark()
	f.passAt("j", time.Minute)
	f.wantEnded("j", pane, true)
	if n := f.puts("j", mark); n != 0 {
		t.Fatalf("hk was written again: %d", n)
	}
}

// hk already holds this rule's end: the ledger is finished from it, whatever
// the pane shows now, and hk is not written again.
func TestFailedSpawnFinishesAnEndHKAlreadyHolds(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.failedSpawn("j", "cleanup_pending")
	f.agentOn(pane, "agent-j", "working")
	f.store.records["j"]["state"], f.store.records["j"]["end_reason"] = "lost", SweepFailedSpawn
	mark := f.mark()
	f.passAt("j", 25*time.Hour)
	f.wantEnded("j", pane, false)
	if n := f.puts("j", mark); n != 0 {
		t.Fatalf("hk was written: %d", n)
	}
}

// A terminal hk record, or none, is left as it is; the node's end still runs.
func TestFailedSpawnLeavesATerminalOrAbsentHKRecord(t *testing.T) {
	for _, state := range []string{"completed", "lost", "escalated", ""} {
		t.Run("state="+state, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.failedSpawn("j", "cleanup_refused")
			f.shellOn(pane, "agent-j")
			if state == "" {
				delete(f.store.records, "j")
			} else {
				f.store.records["j"]["state"] = state
			}
			mark := f.mark()
			f.passAt("j", 25*time.Hour)
			f.wantLedgerEnd("j", pane, true)
			if n := f.puts("j", mark); n != 0 {
				t.Fatalf("hk was written: %d", n)
			}
			if state != "" {
				if rec := f.store.record(t, "j"); str(rec, "state") != state || str(rec, "end_reason") != "" {
					t.Fatalf("hk record = %v", rec)
				}
			}
		})
	}
}

// The ledger is re-read under the locks, and `panewire done`'s lock holds the
// end off.
func TestFailedSpawnKeepsAJobThatChangesOrIsBusy(t *testing.T) {
	t.Run("ledger changed", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.failedSpawn("j", "cleanup_pending")
		f.agentOn(pane, "agent-j", "idle")
		f.a.Sleep = func(ctx context.Context, _ time.Duration) error {
			return f.a.event(ctx, "j", "job.record_failed", map[string]any{"op": "x"})
		}
		f.passAt("j", 25*time.Hour)
		f.wantKept("j")
	})
	t.Run("operation lock held", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.failedSpawn("j", "cleanup_pending")
		f.agentOn(pane, "agent-j", "idle")
		unlock, err := TryLockJobOperation(filepath.Join(f.a.Jobs, "j"))
		if err != nil {
			t.Fatal(err)
		}
		f.passAt("j", 25*time.Hour)
		f.wantKept("j")
		unlock()
		f.passAt("j", 25*time.Hour)
		f.wantEnded("j", pane, true)
	})
}

// The herdr session the attempt recorded is the one judged and closed.
func TestFailedSpawnReadsTheJobsHerdrSession(t *testing.T) {
	f := newFailedSpawnFixture(t)
	f.claim("j")
	if err := f.a.event(t.Context(), "j", eventPaneOpened, map[string]any{"pane_id": "p-j", "herdr_session": "other"}); err != nil {
		t.Fatal(err)
	}
	f.cleanup("j", "cleanup_pending", "p-j")
	f.agentOn("p-j", "agent-j", "idle")
	f.passAt("j", 25*time.Hour)
	f.wantEnded("j", "p-j", true)
	// The tab list, the screen read and the close are this rule's alone; the
	// pass's own agent list runs in the node's session.
	seen := map[string]bool{}
	for _, c := range f.runner.Calls {
		if c.Name != "herdr" || len(c.Args) < 2 {
			continue
		}
		command := c.Args[0] + " " + c.Args[1]
		if command != "tab list" && command != "pane read" && command != "pane close" {
			continue
		}
		seen[command] = true
		if !slices.Contains(c.Env, "HERDR_SESSION=other") {
			t.Fatalf("%v ran in env %v", c.Args, c.Env)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("commands seen = %v", seen)
	}
}

// The rule removes no worktree: not even the one an earlier attempt of a
// reclaimed job recorded, which the node would otherwise own.
func TestFailedSpawnLeavesTheWorktree(t *testing.T) {
	f := newFailedSpawnFixture(t)
	root := t.TempDir()
	f.sweeper.WorkRoot = root
	f.claim("j")
	spawned := map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": filepath.Join(root, "clone.j-checkout"), "role": "implementer"}
	if err := f.a.event(t.Context(), "j", "job.spawned", spawned); err != nil {
		t.Fatal(err)
	}
	if err := f.a.event(t.Context(), "j", "job.reaped", map[string]any{}); err != nil {
		t.Fatal(err)
	}
	f.reclaim("j")
	f.cleanup("j", "cleanup_refused", "p-j")
	f.agentOn("p-j", "agent-j", "idle")
	f.passAt("j", 25*time.Hour)
	if lost := f.lost("j"); len(lost) != 1 || str(lost[0], "reason") != SweepFailedSpawn {
		t.Fatalf("job.lost = %v", lost)
	}
	wantPools(t, f.a, "j")
	for _, c := range f.runner.Calls {
		if c.Name == "git" {
			t.Fatalf("git ran: %v", c.Args)
		}
	}
	if f.infoHas("task worktree") {
		t.Fatalf("info lines = %q", f.info)
	}
}
