package fleet

import (
	"context"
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

func TestPaneSweepContinuedSessionPaneHistory(t *testing.T) {
	for _, tc := range []struct {
		name      string
		minute    int
		respawn   bool
		wantClose bool
	}{
		{"newer then moved", 2, true, false},
		{"equal timestamps", 0, false, false},
		{"older then moved", -1, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			f.now = f.now.Add(time.Duration(tc.minute) * time.Minute)
			// putEvent advances a nanosecond per event. Match j's claim
			// sequence so both spawn times tie in the zero-minute case.
			putEvent(t, f.a, "other", "job.claim", map[string]any{"task_id": "43"})
			putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-j"})
			if tc.respawn {
				putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-other"})
			}
			read := false
			f.onPaneRead(func() { read = true })
			f.at(60)
			if read != tc.wantClose || (len(f.closed()) > 0) != tc.wantClose {
				t.Fatalf("read=%t closed=%v info=%v", read, f.closed(), f.info)
			}
		})
	}
}

func TestPaneSweepContinuedSessionFreshInterruption(t *testing.T) {
	for _, tc := range []struct {
		name    string
		listing int
	}{
		{"working", 1},
		{"blocked", 2},
		{"missing", 1},
		{"renamed", 2},
		{"nameless", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			reads := 0
			f.onPaneRead(func() { reads++ })
			base := f.runner.Do
			listings := 0
			f.runner.Do = func(c Command) Result {
				if reads == 1 && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					listings++
					if listings == tc.listing {
						switch tc.name {
						case "missing":
							return herdrList(t, "agents", []Agent{})
						case "nameless":
							f.names["p-j"] = ""
						case "renamed":
							f.names["p-j"] = "different"
						default:
							f.status["p-j"] = tc.name
						}
					}
				}
				return base(c)
			}
			f.at(60)
			f.status["p-j"], f.names["p-j"] = "idle", "agent-j"
			f.at(65)
			f.at(124)
			if reads != 1 || len(f.closed()) != 0 {
				t.Fatalf("before renewed hour: reads=%d closed=%v info=%v", reads, f.closed(), f.info)
			}
			f.at(125)
			if len(f.closed()) != 1 {
				t.Fatalf("after renewed hour: %v", f.info)
			}
		})
	}
}

func TestEndedSweepContinuedSessionKeep(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("k", "reviewer", "", map[string]any{
		"keep": true, "cwd": "/work/k", "harness_session": map[string]any{"kind": "claude", "id": "original"},
	})
	f.cwds[pane], f.sessions[pane] = "/work/k", `{"value":"copy"}`
	putEvent(t, f.a, "k", "job.revoked", map[string]any{})
	f.endedSweep(1439, time.Hour)
	f.endedSweep(1441, time.Hour)
	f.endedSweep(1500, time.Hour)
	if len(f.closed()) != 0 {
		t.Fatalf("early close: %v", f.info)
	}
	if closes := f.endedSweep(1501, time.Hour); len(closes) != 1 || f.reaped("k") == nil {
		t.Fatalf("closes=%v info=%v", closes, f.info)
	}
}

func TestPaneSweepContinuedSessionBackdatedRespawn(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.now = f.now.Add(time.Hour)
	f.job("j", "implementer", "42", map[string]any{"pane_id": "p-old"})
	f.now = f.now.Add(-time.Hour)
	putEvent(t, f.a, "j", "job.spawned", map[string]any{
		"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": "/work/j",
		"harness_session": map[string]any{"kind": "claude", "id": "original"},
	})
	f.now = f.now.Add(30 * time.Minute)
	putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-j"})
	putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-other"})
	f.tasks["42"] = "merged"
	f.cwds["p-j"], f.sessions["p-j"] = "/work/j", `{"value":"copy"}`
	f.onPaneRead(func() { t.Fatal("read a pane claimed after the backdated respawn") })
	f.at(120)
	f.at(180)
	if len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
		t.Fatalf("info=%v", f.info)
	}
}

func TestPaneSweepContinuedSessionKeptImplementer(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("k", "implementer", "42", map[string]any{
		"keep": true, "cwd": "/work/k", "harness_session": map[string]any{"kind": "claude", "id": "original"},
	})
	f.cwds[pane], f.sessions[pane] = "/work/k", `{"value":"copy"}`
	f.tasks["42"] = "merged"
	f.at(0)
	f.at(1439)
	f.at(1440)
	f.at(1499)
	if len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
		t.Fatalf("early close: %v", f.info)
	}
	f.at(1500)
	if len(f.closed()) != 1 || f.reaped("k") == nil {
		t.Fatalf("closed=%v info=%v", f.closed(), f.info)
	}
}

func TestPaneSweepContinuedSessionNamelessPass(t *testing.T) {
	f := continuedSessionFixture(t)
	f.names["p-j"] = ""
	f.at(59)
	f.names["p-j"] = "agent-j"
	f.at(60)
	if len(f.closed()) != 0 {
		t.Fatalf("closed on previous idle hour: %v", f.info)
	}
	f.at(120)
	if len(f.closed()) != 1 {
		t.Fatalf("closed=%v info=%v", f.closed(), f.info)
	}
}

// Change one listing after the first screen read. Later listings, including
// those for other candidates, show the pane idle again.
func interruptContinuedListing(f *paneSweepFixture, pane string, listing int) {
	read := false
	f.onPaneRead(func() { read = true })
	base := f.runner.Do
	seen := 0
	f.runner.Do = func(c Command) Result {
		if read && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			seen++
			if seen == listing {
				previous := f.status[pane]
				f.status[pane] = "working"
				defer func() { f.status[pane] = previous }()
			}
		}
		return base(c)
	}
}

func TestPaneSweepContinuedSessionUsageListing(t *testing.T) {
	f := continuedSessionFixture(t)
	interruptContinuedListing(f, "p-j", 2)
	f.at(60)
	if len(f.closed()) != 0 {
		t.Fatalf("closed after work during session lookup: %v", f.info)
	}
	f.at(65)
	f.at(124)
	if len(f.closed()) != 0 {
		t.Fatalf("closed before a new hour: %v", f.info)
	}
	f.at(125)
	if len(f.closed()) != 1 {
		t.Fatalf("still open after a new hour: %v", f.info)
	}
}

func TestPaneSweepContinuedSessionOtherCandidate(t *testing.T) {
	for _, tc := range []struct {
		name  string
		keep  bool
		start int
	}{
		{"ordinary", false, 1},
		{"kept", true, 1440},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			for _, id := range []string{"a", "b"} {
				pane := f.job(id, "implementer", "4"+id, map[string]any{
					"keep": tc.keep && id == "b", "cwd": "/work/" + id,
					"harness_session": map[string]any{"kind": "claude", "id": "original-" + id},
				})
				f.tasks["4"+id] = "merged"
				f.cwds[pane], f.sessions[pane] = "/work/"+id, `{"value":"copy-`+id+`"}`
			}
			f.status["p-a"] = "blocked"
			f.at(0)
			f.status["p-a"] = "idle"
			f.at(tc.start)
			interruptContinuedListing(f, "p-b", 1)
			f.at(tc.start + 60)
			if got := f.closed(); len(got) != 1 || got[0] != "p-a" {
				t.Fatalf("only a should close: %v info=%v", got, f.info)
			}
			f.at(tc.start + 65)
			f.at(tc.start + 124)
			if len(f.closed()) != 1 {
				t.Fatalf("b closed before a new hour: %v", f.info)
			}
			f.at(tc.start + 125)
			if got := f.closed(); len(got) != 2 || got[1] != "p-b" {
				t.Fatalf("closed=%v info=%v", got, f.info)
			}
		})
	}
}

func TestPaneSweepContinuedSessionListingScope(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		other, fail, wantClose bool
	}{
		{"other session", true, false, true},
		{"failed listing", false, true, false},
		{"missing pane", false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			read := f.sweeper.TaskState
			called := false
			f.sweeper.TaskState = func(ctx context.Context, task string) (TaskStatus, error) {
				if !called {
					called = true
					route := *f.a
					if tc.other {
						route.HerdrSession = f.a.herdrSession() + "-other"
					}
					base := f.runner.Do
					f.runner.Do = func(c Command) Result {
						if tc.fail {
							return Result{Code: 1, Err: "down"}
						}
						return herdrList(t, "agents", []Agent{})
					}
					_, err := route.agents(ctx)
					f.runner.Do = base
					if (err != nil) != tc.fail {
						t.Fatalf("agent list: %v", err)
					}
				}
				return read(ctx, task)
			}
			f.at(60)
			if !called || (len(f.closed()) > 0) != tc.wantClose {
				t.Fatalf("called=%t closed=%v info=%v", called, f.closed(), f.info)
			}
		})
	}
}

func TestPaneSweepContinuedSessionObservationTime(t *testing.T) {
	f := continuedSessionFixture(t)
	putEvent(t, f.a, "j", "job.completed", map[string]any{})
	f.at(1)
	base := f.runner.Do
	lists := 0
	f.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			lists++
			switch lists {
			case 1: // The revival read interrupts the earlier hour.
				f.now = f.now.Add(time.Minute)
				f.status["p-j"] = "working"
			case 2: // The main listing first proves idle at minute 62.
				f.now = f.now.Add(time.Minute)
				f.status["p-j"] = "idle"
			}
		}
		return base(c)
	}
	f.at(60)
	if lists != 2 {
		t.Fatalf("expected revival and main listings, got %d", lists)
	}
	f.runner.Do = base
	f.at(120)
	f.at(121)
	if len(f.closed()) != 0 {
		t.Fatalf("closed before an observed hour: %v", f.info)
	}
	f.at(122)
	if len(f.closed()) != 1 {
		t.Fatalf("still open after an observed hour: %v", f.info)
	}
}

func TestPaneSweepContinuedSessionRouteChange(t *testing.T) {
	for _, tc := range []struct {
		name, first, recorded string
	}{
		{"legacy receipt", "route-a", ""},
		{"original route", "route-a", "route-a"},
		{"new route", "route-a", "route-b"},
		{"foreign receipt for a full hour", "route-b", "route-a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.a.HerdrSession = tc.first
			pane := f.job("j", "implementer", "42", map[string]any{
				"cwd": "/work/j", "herdr_session": tc.recorded,
				"harness_session": map[string]any{"kind": "claude", "id": "original"},
			})
			f.tasks["42"] = "merged"
			f.cwds[pane], f.sessions[pane] = "/work/j", `{"value":"copy-a"}`
			f.at(0)
			f.a.HerdrSession = "route-b"
			f.sessions[pane] = `{"value":"copy-b"}`
			reads := 0
			f.onPaneRead(func() { reads++ })
			f.at(60)
			f.at(119)
			if reads != 0 || len(f.closed()) != 0 {
				t.Fatalf("borrowed route-a's hour: reads=%d closed=%v", reads, f.closed())
			}
			f.at(120)
			if tc.recorded == "route-a" {
				if reads != 0 || len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
					t.Fatalf("wrong route: reads=%d info=%v", reads, f.info)
				}
			} else if reads != 1 || len(f.closed()) != 1 {
				t.Fatalf("after an hour on route-b: reads=%d info=%v", reads, f.info)
			}
		})
	}
}
