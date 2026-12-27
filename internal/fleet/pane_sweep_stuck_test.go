package fleet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

func continuedSessionFixture(t *testing.T) *paneSweepFixture {
	t.Helper()
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42", map[string]any{
		"cwd": "/work/j", "harness_session": map[string]any{"kind": "claude", "id": "original"},
	})
	f.tasks["42"] = "merged"
	f.seq[pane] = 5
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
		{"zero sequence", func(t *testing.T, f *paneSweepFixture) { f.seq["p-j"] = 0 }},
		{"absent sequence", func(t *testing.T, f *paneSweepFixture) { delete(f.seq, "p-j") }},
		{"new session", func(t *testing.T, f *paneSweepFixture) { f.sessions["p-j"] = `{"value":"next"}` }},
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
			f.seq["p-j"]++
			f.status["p-j"] = "blocked"
			f.at(40)
			f.seq["p-j"]++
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

// A replacement spawn can still match the row exactly. Changing just
// one binding must not carry the previous observation across the spawn.
func TestPaneSweepContinuedSessionBinding(t *testing.T) {
	for _, field := range []string{"pane", "name", "tab"} {
		t.Run(field, func(t *testing.T) {
			f := continuedSessionFixture(t)
			pane, name, tab := "p-j", "agent-j", "t-p-j"
			switch field {
			case "pane":
				pane = "p-new"
				delete(f.status, "p-j")
				f.status[pane] = "idle"
				f.seq[pane], f.cwds[pane], f.sessions[pane] = 5, "/work/j", `{"value":"copy"}`
			case "name":
				name = "new-name"
			case "tab":
				tab = "new-tab"
			}
			f.names[pane] = name
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				r := base(c)
				if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					r.Out = strings.ReplaceAll(r.Out, "t-"+pane, tab)
				}
				return r
			}
			putEvent(t, f.a, "j", "job.spawned", map[string]any{
				"pane_id": pane, "tab_id": tab, "label": name, "cwd": "/work/j",
				"harness_session": map[string]any{"kind": "claude", "id": "original"},
			})
			f.at(60)
			f.at(119)
			if len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
				t.Fatalf("borrowed an hour after changing %s: %v", field, f.info)
			}
			f.at(120)
			if len(f.closed()) != 1 {
				t.Fatalf("still open after a new hour: %v", f.info)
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
	// The pass's listing still proves ownership when the locked check refuses.
	f.cwds["p-j"] = "/work/j"
	f.endedSweep(1503, time.Hour)
	f.onPaneRead(func() { f.seq["p-j"] = 7 })
	f.info = nil
	f.endedSweep(1563, time.Hour)
	if f.sweeper.staleOpen != 0 || !f.infoHas("reason=session_mismatch") {
		t.Fatalf("stale=%d", f.sweeper.staleOpen)
	}
}

func TestPaneSweepContinuedSessionPaneHistory(t *testing.T) {
	for _, tc := range []struct {
		name    string
		minute  int
		respawn bool
	}{
		{"newer then moved", 2, true},
		{"equal timestamps", 0, false},
		{"older then moved", -1, true},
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
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			checkContinuedCollection(t, f, true, false)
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
							f.seq["p-j"]++
							f.status["p-j"] = tc.name
						}
					}
				}
				return base(c)
			}
			f.at(60)
			if tc.name == "working" || tc.name == "blocked" {
				f.seq["p-j"]++
			}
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
	f.seq[pane] = 5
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
	f.seq["p-j"] = 5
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
	f.seq[pane] = 5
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
				f.seq[pane]++
				previous := f.status[pane]
				f.status[pane] = "working"
				defer func() {
					f.status[pane] = previous
					f.seq[pane]++
				}()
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
				f.seq[pane] = 5
				f.cwds[pane], f.sessions[pane] = "/work/"+id, `{"value":"copy-`+id+`"}`
			}
			f.seq["p-a"]++
			f.status["p-a"] = "blocked"
			f.at(0)
			f.seq["p-a"]++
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
		{"failed listing", false, true, true},
		{"missing pane", false, false, true},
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
				f.seq["p-j"]++
				f.status["p-j"] = "working"
			case 2: // The main listing first proves idle at minute 62.
				f.now = f.now.Add(time.Minute)
				f.seq["p-j"]++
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
		{"route alone", "route-a", ""},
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
			f.seq[pane] = 5
			f.cwds[pane], f.sessions[pane] = "/work/j", `{"value":"copy-a"}`
			f.at(0)
			f.a.HerdrSession = "route-b"
			if tc.name != "route alone" {
				f.sessions[pane] = `{"value":"copy-b"}`
			}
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

func TestPaneSweepContinuedSessionBetweenPasses(t *testing.T) {
	f := continuedSessionFixture(t)
	f.at(55)
	// Work and return to idle between samples. No listing shows working.
	f.seq["p-j"] = 7
	f.at(60)
	f.at(119)
	if len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
		t.Fatalf("borrowed sequence 5's hour: %v", f.info)
	}
	f.at(120)
	if len(f.closed()) != 1 {
		t.Fatalf("still open after sequence 7's hour: %v", f.info)
	}
}

func TestPaneSweepContinuedSessionCloseSequence(t *testing.T) {
	// A change inside readJobSession persists through the final proof.
	// Only the middle listing changing and the old number returning is
	// impossible on one herdr server, so no observer is needed there.
	for _, listing := range []int{1, 2, 3} {
		t.Run(fmt.Sprint(listing), func(t *testing.T) {
			f := continuedSessionFixture(t)
			read := false
			f.onPaneRead(func() { read = true })
			base := f.runner.Do
			seen := 0
			f.runner.Do = func(c Command) Result {
				if read && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					seen++
					if seen == listing {
						f.seq["p-j"] = 7
					}
				}
				return base(c)
			}
			f.at(60)
			want := listing
			if listing == 2 {
				want = 3 // readJobSession has no proof of its own.
			}
			if seen != want || len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
				t.Fatalf("listings=%d closed=%v info=%v", seen, f.closed(), f.info)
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
		})
	}
}

func TestPaneSweepContinuedSessionRejectedHour(t *testing.T) {
	f := continuedSessionFixture(t)
	f.cwds["p-j"] = "/other"
	f.at(60)
	f.cwds["p-j"] = "/work/j"
	f.at(61)
	f.at(120)
	if len(f.closed()) != 0 {
		t.Fatalf("reused a refused hour: %v", f.info)
	}
	f.at(121)
	if len(f.closed()) != 1 {
		t.Fatalf("still open after a new hour: %v", f.info)
	}
}

func TestPaneSweepContinuedSessionCannotSwitchProof(t *testing.T) {
	for _, listing := range []int{1, 3} {
		t.Run(fmt.Sprint(listing), func(t *testing.T) {
			f := continuedSessionFixture(t)
			read := false
			f.onPaneRead(func() { read = true })
			base := f.runner.Do
			seen := 0
			f.runner.Do = func(c Command) Result {
				if read && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					seen++
					if seen == listing {
						f.sessions["p-j"] = `{"value":"original"}`
						f.status["p-j"] = "working"
						f.seq["p-j"]++
					}
				}
				return base(c)
			}
			f.at(60)
			if seen != listing || len(f.closed()) != 0 || !f.infoHas("reason=session_mismatch") {
				t.Fatalf("listings=%d closed=%v info=%v", seen, f.closed(), f.info)
			}
		})
	}
}

func TestPaneSweepContinuedSessionPendingLaunch(t *testing.T) {
	for _, tc := range []struct {
		name, pane, last string
	}{
		{"opened", "p-j", eventPaneOpened},
		{"submitting", "p-j", eventBriefSubmitting},
		{"delivered", "p-j", eventBriefSent},
		{"session elsewhere", "p-other", eventBriefSent},
		{"superseded brief", "p-other", "job.reclaim"},
		{"published elsewhere", "p-other", "job.spawned"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			f.now = f.now.Add(time.Minute)
			claim := map[string]any{"task_id": "43", "owner_lane": "owner", "parent_lane": "parent"}
			putEvent(t, f.a, "other", "job.claim", claim)
			for _, event := range []string{eventPaneOpened, eventBriefSubmitting, eventBriefSent} {
				payload := map[string]any{"pane_id": tc.pane}
				if event == eventBriefSent {
					payload["harness_session"] = map[string]any{"id": "copy"}
				}
				putEvent(t, f.a, "other", event, payload)
				if event == tc.last {
					break
				}
			}
			putEvent(t, f.a, "other", "job.cleanup_pending", map[string]any{"pane_id": tc.pane})
			if tc.last == "job.spawned" || tc.last == "job.reclaim" {
				payload := claim
				if tc.last == "job.spawned" {
					payload = map[string]any{"pane_id": tc.pane, "harness_session": map[string]any{"id": "next"}}
				}
				putEvent(t, f.a, "other", tc.last, payload)
			}
			if _, err := f.a.job("other"); err != nil {
				t.Fatal(err)
			}
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			checkContinuedCollection(t, f, true, false)
		})
	}
}

func TestEndedSweepContinuedSessionReusedPaneAlarm(t *testing.T) {
	for _, tc := range []struct {
		old, previous, current, reason string
		release                        bool
	}{
		{"a", "older", "original", "session_mismatch", true},
		{"z", "older", "original", "session_mismatch", true},
		{"b", "older", "copy", "session_mismatch", false},
		{"y", "older", "copy", "session_mismatch", false},
		{"duplicate", "copy", "copy", "close_failed", false},
		{"unreleased", "older", "original", "session_mismatch", false},
	} {
		t.Run(tc.old, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.job(tc.old, "reviewer", "", map[string]any{
				"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": "/work/j",
				"harness_session": map[string]any{"kind": "claude", "id": tc.previous},
			})
			delete(f.status, "p-"+tc.old)
			putEvent(t, f.a, tc.old, "job.completed", map[string]any{})
			f.now = f.now.Add(time.Minute)
			pane := f.job("j", "reviewer", "", map[string]any{
				"cwd": "/work/j", "harness_session": map[string]any{"kind": "claude", "id": tc.current},
			})
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			f.seq[pane], f.cwds[pane], f.sessions[pane] = 5, "/work/j", `{"value":"copy"}`
			// Even a reap after the snapshot cannot release an old claim.
			// A recorded match still uses ordinary ownership in either order.
			releaseOld := false
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				if releaseOld && c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
					releaseOld = false
					putEvent(t, f.a, tc.old, "job.reaped", map[string]any{"pane_id": pane})
				}
				if c.Name == "herdr" && strings.Join(c.Args, " ") == "pane close p-j" {
					return Result{Code: 1, Err: "busy"}
				}
				return base(c)
			}
			f.endedSweep(2, time.Hour)
			releaseOld = tc.release
			f.endedSweep(1502, time.Hour)
			if tc.current != "copy" {
				if f.sweeper.staleOpen != 0 || !f.infoHas("job=j", "reason=session_mismatch") || len(f.closed()) != 0 {
					t.Fatalf("ambiguous owner: %v", f.info)
				}
				return
			}
			if f.sweeper.staleOpen != 1 || !f.infoHas("job="+tc.old, "reason="+tc.reason) || !f.infoHas("job=j", "reason=close_failed") {
				t.Fatalf("stale=%d info=%v", f.sweeper.staleOpen, f.info)
			}
		})
	}
}

// The latest published spawn is the receipt even when adopted. Evidence
// from an earlier delivery no longer dates or releases a competing launch.
func TestPaneSweepContinuedSessionAdoptedClaim(t *testing.T) {
	for _, tc := range []struct {
		name            string
		sent, competing bool
		wantClose       bool
	}{
		{"claimed between delivery and adoption", true, true, false},
		{"missing delivery", false, false, true},
		{"earlier attempt", true, false, true},
		{"mismatched receipt", true, false, true},
		{"current delivery", true, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			receipt := map[string]any{
				"role": "implementer", "task_id": "42",
				"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": "/work/j",
				"harness_session": map[string]any{"kind": "claude", "id": "original"},
			}
			claim := map[string]any{"task_id": "42", "owner_lane": "owner", "role": "implementer"}
			putEvent(t, f.a, "j", "job.claim", claim)
			if tc.sent {
				brief := briefSentPayload(t, f.a, "continue")
				for k, v := range receipt {
					brief[k] = v
				}
				putEvent(t, f.a, "j", eventBriefSent, brief)
				putEvent(t, f.a, "j", "job.cleanup_pending", map[string]any{"pane_id": "p-j"})
			}
			if tc.name == "earlier attempt" {
				putEvent(t, f.a, "j", "job.reclaim", claim)
			}
			if tc.name == "mismatched receipt" {
				receipt["harness_session"] = map[string]any{"kind": "claude", "id": "different"}
			}
			if tc.competing {
				f.now = f.now.Add(10 * time.Minute)
				putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-j"})
				putEvent(t, f.a, "other", "job.reaped", map[string]any{"pane_id": "p-j"})
			}
			f.now = f.now.Add(20 * time.Minute)
			if tc.sent && tc.name != "earlier attempt" && tc.name != "mismatched receipt" {
				job, err := f.a.job("j")
				if err != nil {
					t.Fatal(err)
				}
				adopted, err := f.a.adoptBriefSent(t.Context(), job)
				if err != nil || str(adopted.Receipt, "adopted_from") != eventBriefSent {
					t.Fatalf("adopt: %v receipt=%v", err, adopted.Receipt)
				}
			} else {
				receipt["adopted_from"] = eventBriefSent
				putEvent(t, f.a, "j", "job.spawned", receipt)
			}
			f.tasks["42"] = "merged"
			f.names["p-j"], f.status["p-j"], f.seq["p-j"] = "agent-j", "idle", 5
			f.cwds["p-j"], f.sessions["p-j"] = "/work/j", `{"value":"copy"}`
			read := false
			f.onPaneRead(func() { read = true })
			f.at(30)
			f.at(90)
			if read != tc.wantClose || (len(f.closed()) > 0) != tc.wantClose {
				t.Fatalf("read=%v closed=%v info=%v", read, f.closed(), f.info)
			}
		})
	}
}

func TestPaneSweepContinuedSessionCompetingRollback(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		laterClaim, moved, reaped bool
	}{
		{"later claim then backdated opening then moved", true, true, false},
		{"live backdated launch", false, false, false},
		{"earlier released pane", false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := continuedSessionFixture(t)
			if tc.laterClaim {
				f.now = f.now.Add(5 * time.Minute)
				putEvent(t, f.a, "other", "job.claim", map[string]any{"task_id": "43"})
			}
			f.now = f.now.Add(-10 * time.Minute)
			for _, kind := range []string{eventPaneOpened, eventBriefSubmitting} {
				putEvent(t, f.a, "other", kind, map[string]any{"pane_id": "p-j"})
			}
			if tc.moved {
				putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-other"})
			} else {
				putEvent(t, f.a, "other", "job.spawned", map[string]any{"pane_id": "p-j", "harness_session": map[string]any{"id": "before-copy"}})
			}
			if tc.reaped {
				putEvent(t, f.a, "other", "job.reaped", map[string]any{"pane_id": "p-j"})
			}
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			checkContinuedCollection(t, f, true, false)
		})
	}
}

func TestEndedSweepContinuedSessionEndContention(t *testing.T) {
	for _, change := range []string{"unchanged", "sequence", "ledger"} {
		t.Run(change, func(t *testing.T) {
			f := continuedSessionFixture(t)
			putEvent(t, f.a, "j", "job.completed", map[string]any{})
			f.endedSweep(1, time.Hour)
			if change == "sequence" {
				f.onPaneRead(func() { f.seq["p-j"]++ })
			}
			if change == "ledger" {
				f.onPaneRead(func() { putEvent(t, f.a, "j", "job.completed", map[string]any{}) })
			}
			unlock, err := LockJobEnd(filepath.Join(f.a.Jobs, "j"))
			if err != nil {
				t.Fatal(err)
			}
			defer unlock()
			f.endedSweep(1501, time.Hour)
			unlock()
			if len(f.closed()) != 0 || !f.infoHas("reason=hub_close_owns_end") {
				t.Fatalf("under lock: %v", f.info)
			}
			if change != "unchanged" {
				if f.sweeper.staleOpen != 0 {
					t.Fatalf("counted changed pane: %v", f.info)
				}
				return
			}
			if f.sweeper.staleOpen != 1 {
				t.Errorf("stale=%d info=%v", f.sweeper.staleOpen, f.info)
			}
			if got := f.endedSweep(1502, time.Hour); len(got) != 1 {
				t.Fatalf("lost the proven hour: %v", f.info)
			}
		})
	}
}

func TestEndedSweepContinuedSessionLaterAttempt(t *testing.T) {
	for _, attempt := range []string{"duplicate delivery", "reclaim only"} {
		t.Run(attempt, func(t *testing.T) {
			f := continuedSessionFixture(t)
			// Append after the published spawn but backdate the attempt to
			// exercise ledger order even when the host clock steps back.
			f.now = f.now.Add(-time.Minute)
			if attempt == "reclaim only" {
				putEvent(t, f.a, "j", "job.reclaim", map[string]any{
					"task_id": "42", "owner_lane": "owner", "role": "implementer",
				})
			} else {
				putEvent(t, f.a, "j", "job.completed", map[string]any{})
				putEvent(t, f.a, "j", "job.duplicate_override", map[string]any{"label": "agent-j"})
				opened := map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j", "cwd": "/work/j"}
				putEvent(t, f.a, "j", eventPaneOpened, opened)
				opened["harness_session"] = map[string]any{"kind": "claude", "id": "copy"}
				putEvent(t, f.a, "j", eventBriefSent, opened)
				putEvent(t, f.a, "j", "job.cleanup_pending", map[string]any{"pane_id": "p-j"})
			}
			f.endedSweep(1, time.Hour)
			checkContinuedCollection(t, f, false, false)
		})
	}
}

func TestEndedSweepContinuedSessionNeighborClaims(t *testing.T) {
	type record struct {
		kind string
		data map[string]any
	}
	placement := record{"job.placement", map[string]any{"host": "remote"}}
	taskless := record{"job.claim", map[string]any{"owner_lane": "owner"}}
	claim := record{"job.claim", map[string]any{"task_id": "43"}}
	opened := record{eventPaneOpened, map[string]any{"pane_id": "p-j", "label": "agent-j"}}
	otherPane := record{eventPaneOpened, map[string]any{"pane_id": "p-other"}}
	otherRoute := record{eventPaneOpened, map[string]any{"pane_id": "p-j", "herdr_session": "foreign"}}
	noRoute := record{eventPaneOpened, map[string]any{"pane_id": "p-j"}}
	otherLabel := record{eventPaneOpened, map[string]any{"pane_id": "p-j", "label": "agent-other"}}
	sent := record{eventBriefSent, map[string]any{"pane_id": "p-other", "harness_session": map[string]any{"id": "copy"}}}
	retry := record{"job.spawn_retryable", nil}
	pending := record{"job.cleanup_pending", map[string]any{"pane_id": "p-j"}}
	reclaim := record{"job.reclaim", claim.data}
	otherReceipt := record{"job.spawned", map[string]any{
		"herdr_session": "foreign", "pane_id": "p-j", "harness_session": sent.data["harness_session"],
	}}
	for _, tc := range []struct {
		name               string
		earlier, wantClose bool
		events             []record
	}{
		{"placement only", false, true, []record{placement}},
		{"taskless elsewhere", false, true, []record{taskless, otherPane, retry}},
		{"taskless pending session", false, false, []record{taskless, sent}},
		{"other route", false, true, []record{claim, otherRoute}},
		{"missing route", false, false, []record{claim, noRoute}},
		{"flat spawn", false, false, []record{claim}},
		{"empty pane id", false, false, []record{claim, {"job.spawned", map[string]any{"pane_id": ""}}}},
		{"earlier retryable", true, false, []record{claim, opened, retry}},
		{"later retryable", false, false, []record{claim, opened, retry}},
		{"cleanup pending", true, false, []record{claim, opened, pending}},
		{"retry of another attempt", true, false, []record{claim, opened, pending, reclaim, retry}},
		{"earlier other label", true, false, []record{claim, otherLabel, pending}},
		{"later other label", false, false, []record{claim, otherLabel}},
		{"epoch change", false, false, []record{claim}},
		{"earlier missing label", true, false, []record{claim, noRoute}},
		{"later taskless same pane", false, false, []record{taskless, opened}},
		{"tied retryable", false, false, []record{claim, opened, retry}},
		{"both attempts opened", true, false, []record{claim, opened, pending, reclaim, opened, retry}},
		{"reaped elsewhere", true, false, []record{claim, opened, record{"job.reaped", otherPane.data}}},
		{"current receipt elsewhere", false, false, []record{claim, record{"job.spawned", sent.data}}},
		{"superseded session elsewhere", false, false, []record{claim, record{"job.spawned", sent.data}, record{"job.spawned", otherPane.data}}},
		{"other route same session", false, false, []record{claim, otherReceipt}},
		{"unreadable record", false, false, []record{record{"", nil}}},
		{"earlier reaped", true, false, []record{claim, opened, record{"job.reaped", opened.data}}},
		{"later reaped", false, false, []record{claim, opened, record{"job.reaped", opened.data}}},
	} {
		for _, busy := range []bool{false, true} {
			closeResult := "succeeds"
			if busy {
				closeResult = "fails"
			}
			t.Run(tc.name+"/"+closeResult, func(t *testing.T) {
				f := continuedSessionFixture(t)
				f.a.HerdrSession = "local"
				putEvent(t, f.a, "j", "job.completed", map[string]any{})
				f.endedSweep(1, time.Hour)
				if tc.earlier {
					f.now = f.now.Add(-2 * time.Minute)
				}
				if tc.name == "tied retryable" {
					f.now = f.now.Add(-time.Minute) // Same claim and opening offsets as j.
				}
				for _, ev := range tc.events {
					putEvent(t, f.a, "other", ev.kind, ev.data)
				}
				if tc.name == "flat spawn" {
					// Legacy shape from idle_wake_test.go, without a payload envelope.
					path := filepath.Join(f.a.Jobs, "other", "events", "00002-job.spawned.json")
					stamp := f.a.Now().Format(time.RFC3339Nano)
					flat := `{"kind":"job.spawned","type":"job.spawned","created_at":"` + stamp + `","pane_id":"p-j"}`
					if err := os.WriteFile(path, []byte(flat), 0600); err != nil {
						t.Fatal(err)
					}
				}
				changed := false
				if tc.name == "epoch change" {
					f.a.afterPaneClaimRead = func(id string) {
						if id == "other" && !changed {
							if err := jobowner.Assign(f.a.Jobs, id, 2); err != nil {
								t.Fatal(err)
							}
							changed = true
						}
					}
				}
				checkContinuedCollection(t, f, busy, tc.wantClose)
				if tc.name == "epoch change" && !changed {
					t.Fatal("competing ledger was never read")
				}
			})
		}
	}
}

// Exercise both the last screen read and the host alarm, including close
// attempts that fail before the fake server removes the pane.
func checkContinuedCollection(t *testing.T, f *paneSweepFixture, busy, wantClose bool) {
	t.Helper()
	read := false
	f.onPaneRead(func() { read = true })
	if busy {
		base := f.runner.Do
		f.runner.Do = func(c Command) Result {
			if c.Name == "herdr" && strings.Join(c.Args, " ") == "pane close p-j" {
				return Result{Code: 1, Err: "busy"}
			}
			return base(c)
		}
	}
	f.info = nil
	removed := f.endedSweep(1501, time.Hour)
	var attempts, collected, stale int
	if wantClose {
		attempts = 1
		if busy {
			stale = 1
		} else {
			collected = 1
		}
	}
	if read != wantClose || len(f.closed()) != attempts || len(removed) != collected || f.sweeper.staleOpen != stale {
		t.Fatalf("read=%t attempts=%v removed=%v stale=%d info=%v", read, f.closed(), removed, f.sweeper.staleOpen, f.info)
	}
	if !wantClose && !f.infoHas("job=j", "reason=session_mismatch") {
		t.Fatalf("missing refusal: %v", f.info)
	}
	if wantClose && busy && !f.infoHas("job=j", "reason=close_failed") {
		t.Fatalf("missing close failure: %v", f.info)
	}
}

// A previous launch can still own the row after an apparent cleanup,
// a step back in the clock, or an unrelated retry on another pane.
func TestEndedSweepContinuedSessionLaunchHistory(t *testing.T) {
	type record struct {
		kind string
		data map[string]any
	}
	pane := map[string]any{"pane_id": "p-j", "herdr_session": "local", "label": "agent-j"}
	conversation := map[string]any{"pane_id": "p-else", "herdr_session": "foreign", "harness_session": map[string]any{"id": "copy"}}
	elsewhere := record{"job.spawned", map[string]any{"pane_id": "p-next", "harness_session": map[string]any{"id": "next"}}}
	reaped := record{"job.reaped", map[string]any{"pane_id": "p-j", "reason": "pane_unlisted"}}
	// An override publishes a different pane after the first launch's
	// cleanup failed. Neither the pane nor the conversation is reusable.
	pending := record{"job.cleanup_pending", map[string]any{"pane_id": "p-j"}}
	duplicate := record{"job.duplicate_override", map[string]any{"label": "next-name"}}
	sent := record{eventBriefSent, map[string]any{"pane_id": "p-j", "herdr_session": "local", "harness_session": conversation["harness_session"]}}
	type history struct {
		name   string
		events []record
	}
	cases := []history{
		{"pending pane then duplicate", []record{{eventPaneOpened, pane}, {eventBriefSent, pane}, pending, duplicate, elsewhere}},
		{"pending copy then duplicate", []record{{eventPaneOpened, pane}, sent, pending, duplicate, elsewhere}},
	}
	for _, kind := range []string{eventPaneOpened, eventBriefSubmitting, eventBriefSent, "job.spawned"} {
		for _, match := range []record{
			{"same route", pane},
			{"unknown route", map[string]any{"pane_id": "p-j"}},
			{"conversation only", conversation},
		} {
			for _, tail := range []record{{}, {"job.spawn_retryable", nil}, reaped, elsewhere} {
				events := []record{{kind, match.data}}
				name := kind + "/" + match.kind
				if tail.kind != "" {
					name += "/" + tail.kind
					events = append(events, tail)
				}
				cases = append(cases, history{name, events})
			}
		}
	}
	for _, tc := range cases {
		for _, age := range []string{"earlier", "later"} {
			t.Run(tc.name+"/"+age, func(t *testing.T) {
				f := continuedSessionFixture(t)
				f.a.HerdrSession = "local"
				putEvent(t, f.a, "j", "job.completed", map[string]any{})
				f.endedSweep(1, time.Hour)
				if age == "earlier" {
					f.now = f.now.Add(-2 * time.Minute)
				}
				putEvent(t, f.a, "other", "job.claim", map[string]any{"task_id": "43"})
				for _, ev := range tc.events {
					if ev.kind == "job.duplicate_override" {
						f.now = f.now.Add(5 * time.Minute)
					}
					putEvent(t, f.a, "other", ev.kind, ev.data)
				}
				checkContinuedCollection(t, f, true, false)
			})
		}
	}
}
