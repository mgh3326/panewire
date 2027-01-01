package fleet

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

// The hub-ordered sweep (hk 4693): the hub asks each node to close the pane
// of every job that ended more than an age ago, whatever herdr shows the pane
// doing. A job's end time is its terminal event's time, the fixture's base
// minute 0 here. A pane is the job's own when the recorded pane id and the
// harness session id job.spawned recorded both match herdr (decision 265).

// endedSweep runs one ended-job pass at minute m after the base time.
func (f *paneSweepFixture) endedSweep(minute int, age time.Duration) []SweptPane {
	f.t.Helper()
	f.now = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC).Add(time.Duration(minute) * time.Minute)
	closes, err := f.sweeper.SweepEnded(f.t.Context(), f.a, age)
	if err != nil {
		f.t.Fatal(err)
	}
	return closes
}

func (f *paneSweepFixture) onPaneRead(hook func()) {
	prev := f.runner.Do
	f.runner.Do = func(c Command) Result {
		r := prev(c)
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ") {
			hook()
		}
		return r
	}
}

// A completed reviewer's pane, proven its own by pane id and harness session,
// closes once the job's end is older than the age — whatever it shows.
func TestEndedSweepClosesACompletedReviewer(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("r", "reviewer", "")
	f.status[pane] = "working"
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	closes := f.endedSweep(61, time.Hour)
	if len(closes) != 1 || closes[0].Job != "r" || closes[0].Pane != pane {
		t.Fatalf("closes = %+v", closes)
	}
	if got := f.closed(); len(got) != 1 || got[0] != pane {
		t.Fatalf("closed panes = %v", got)
	}
	if f.reaped("r") == nil {
		t.Fatal("the closed job was not reaped")
	}
	if doc := screenDocPut(t, f.hk, "r"); doc == nil || doc["body"] != "last screen of "+pane {
		t.Fatalf("the pane's last screen was not saved to hk: %v", doc)
	}
}

// A reviewer ended inside the age is not yet due.
func TestEndedSweepKeepsAReviewerInsideTheAge(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("r", "reviewer", "")
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	if closes := f.endedSweep(59, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a reviewer inside the age was closed: %+v", closes)
	}
}

// A different session in the job's pane is another job's agent: the pane is
// kept and counted session_mismatch (decision 265).
func TestEndedSweepKeepsAPaneWhoseSessionDoesNotMatch(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("r", "reviewer", "")
	f.sessions[pane] = `{"value":"sess-other"}`
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a pane with another session was closed: %+v", closes)
	}
	if f.reaped("r") != nil {
		t.Fatal("the mismatched job was reaped")
	}
	if !f.infoHas("task pane kept", "job=r", "reason=session_mismatch") {
		t.Fatalf("info lines = %q", f.info)
	}
	metric := readPaneSweepMetric(t, f.a)
	if !strings.Contains(metric, `panewire_ended_job_panes_open{reason="session_mismatch"} 1`) {
		t.Fatalf("metric = %q", metric)
	}
}

// A job whose receipt recorded no harness session proves its pane by the facts
// panewire reap uses (hk 4904): the row carries the job's own name and tab and
// is not working. A pane another agent took over is not the job's, so the same
// receipt keeps it as session_unrecorded.
func TestEndedSweepProvesAReceiptWithNoSessionByTheReapFacts(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("r", "reviewer", "", map[string]any{"harness_session": map[string]any{"kind": "omp", "id": ""}})
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	if closes := f.endedSweep(61, time.Hour); len(closes) != 1 || len(f.closed()) != 1 {
		t.Fatalf("a finished pane with no recorded session stayed open: %+v closed=%v info=%v", closes, f.closed(), f.info)
	}

	g := newPaneSweepFixture(t)
	pane := g.job("r", "reviewer", "", map[string]any{"harness_session": map[string]any{"kind": "omp", "id": ""}})
	g.names[pane] = "agent-someone-else"
	putEvent(t, g.a, "r", "job.completed", map[string]any{})
	if closes := g.endedSweep(61, time.Hour); len(closes) != 0 || len(g.closed()) != 0 {
		t.Fatalf("a pane another agent holds was closed: %+v closed=%v", closes, g.closed())
	}
	if !g.infoHas("task pane kept", "job=r", "reason=session_unrecorded") {
		t.Fatalf("info lines = %q", g.info)
	}
}

// A job that never spawned has no job.spawned record — nothing to prove by —
// so its pane is never a candidate.
func TestEndedSweepNeverTouchesAJobWithNoSpawnRecord(t *testing.T) {
	f := newPaneSweepFixture(t)
	putEvent(t, f.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "task_id": "42", "role": "reviewer"})
	f.status["p-j"], f.names["p-j"] = "idle", "agent-j"
	if closes := f.endedSweep(1441, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a job with no spawn record was swept: %+v", closes)
	}
}

// A --keep pane waits out its day (decision 268).
func TestEndedSweepKeepsAKeptJobsPaneUntilItsDay(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("k", "reviewer", "", map[string]any{"keep": true})
	putEvent(t, f.a, "k", "job.revoked", map[string]any{})
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a --keep pane was closed inside its day: %+v", closes)
	}
	if closes := f.endedSweep(1439, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a --keep pane was closed before 24h: %+v", closes)
	}
	if closes := f.endedSweep(1441, time.Hour); len(closes) != 1 || len(f.closed()) != 1 {
		t.Fatalf("a --keep pane did not close at 24h: %+v closed=%v", closes, f.closed())
	}
}

// A completed implementer whose branch is on an open PR stays the PR's
// author; the pane is kept past the age.
func TestEndedSweepKeepsACompletedWorkerWithAnOpenPR(t *testing.T) {
	g := newSweepGitFake(t)
	f := newPaneSweepFixture(t)
	f.withGit(g)
	cwd := g.worktree(t, "w")
	f.job("w", "implementer", "42", map[string]any{"cwd": cwd})
	putEvent(t, f.a, "w", "job.completed", map[string]any{})
	f.prChanges["42"] = []PRChange{{Number: 9, State: "open", Head: paneSweepTestHead, Repo: "mgh3326/panewire"}}
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a completed worker on an open PR was closed: %+v", closes)
	}
	if !f.infoHas("task pane kept", "job=w", "reason=open_pr", "pr=9") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// The close re-proves the pane under the acting lock: a session that changed
// while the screen was read is another agent, and the pane is kept.
func TestEndedSweepKeepsAPaneReassignedWhileItsScreenIsRead(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("r", "reviewer", "")
	f.status[pane] = "working"
	putEvent(t, f.a, "r", "job.revoked", map[string]any{})
	f.onPaneRead(func() { f.sessions[pane] = `{"value":"sess-new"}` })
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a reassigned pane was closed: %+v closed=%v", closes, f.closed())
	}
	if !f.infoHas("task pane kept", "job=r", "reason=session_mismatch") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// A pane gone between the screen read and the close re-read is reaped as
// gone; no close runs.
func TestEndedSweepReapsAPaneRemovedWhileItsScreenIsRead(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("r", "reviewer", "")
	f.status[pane] = "working"
	putEvent(t, f.a, "r", "job.revoked", map[string]any{})
	f.onPaneRead(func() { f.shut[pane] = true })
	closes := f.endedSweep(61, time.Hour)
	if len(closes) != 1 || closes[0].Reason != "pane_gone" || len(f.closed()) != 0 {
		t.Fatalf("a removed pane: closes=%+v closed=%v", closes, f.closed())
	}
	if f.reaped("r") == nil {
		t.Fatal("the job whose pane vanished was not reaped")
	}
}

// A close herdr refuses keeps the pane and counts close_failed; the next pass
// tries again.
func TestEndedSweepKeepsAPaneWhoseCloseFails(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("r", "reviewer", "")
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && len(c.Args) == 3 && c.Args[1] == "close" {
			return Result{Code: 1, Err: "pane busy"}
		}
		return base(c)
	}
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 {
		t.Fatalf("closes = %+v", closes)
	}
	if f.reaped("r") != nil {
		t.Fatal("the job whose close failed was reaped")
	}
	if !f.infoHas("task pane kept", "job=r", "reason=close_failed") {
		t.Fatalf("info lines = %q", f.info)
	}
	if metric := readPaneSweepMetric(t, f.a); !strings.Contains(metric, `panewire_ended_job_panes_open{reason="close_failed"} 1`) {
		t.Fatalf("metric = %q", metric)
	}
	f.runner.Do = base
	if closes := f.endedSweep(62, time.Hour); len(closes) != 1 {
		t.Fatalf("the failed close did not retry: %+v", closes)
	}
}

// A screen hk refuses keeps the pane and counts screen_save_failed.
func TestEndedSweepKeepsAPaneWhoseScreenUploadFails(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("r", "reviewer", "")
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	f.hk.Close()
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a pane whose screen could not be saved was closed: %+v", closes)
	}
	if !f.infoHas("task pane kept", "job=r", "reason=screen_save_failed") {
		t.Fatalf("info lines = %q", f.info)
	}
}

// A pass that left nothing open still writes the metric file, so a stale
// reason clears.
func TestEndedSweepWritesAnEmptyMetric(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("r", "reviewer", "")
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	f.endedSweep(61, time.Hour)
	metric := readPaneSweepMetric(t, f.a)
	if strings.Contains(metric, "panewire_ended_job_panes_open{") {
		t.Fatalf("closed panes still counted: %q", metric)
	}
	if !strings.Contains(metric, "# TYPE panewire_ended_job_panes_open gauge") {
		t.Fatalf("metric = %q", metric)
	}
}

// A --keep implementer whose task ended closes a day after the sweep first
// saw the end — a task-derived end has no earlier record (decision 268).
func TestEndedSweepClosesAKepWorkerADayAfterItsTaskEnd(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("k", "implementer", "42", map[string]any{"keep": true})
	f.tasks["42"] = "merged"
	f.at(0)
	f.at(1439)
	if len(f.closed()) != 0 {
		t.Fatalf("a --keep pane was closed before its day was out")
	}
	f.at(1440)
	if len(f.closed()) != 1 || f.reaped("k") == nil {
		t.Fatalf("a --keep pane did not close a day after its task ended: %v", f.info)
	}
}

// A worker that completed once, was reprompted for another round and whose
// task then merged is live again: the old completion does not date its end.
// The task-derived end starts with the first pass that saw it, so the pane is
// not closed on that pass and closes one hour later.
func TestEndedSweepDatesARepromptedWorkersTaskEndFromItsFirstSighting(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.job("w", "implementer", "42")
	putEvent(t, f.a, "w", "job.completed", map[string]any{})
	putEvent(t, f.a, "w", "job.reprompted", map[string]any{"reason": "quota_stop_resumed"})
	f.tasks["42"] = "merged"
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a reprompted worker's pane was closed on the first sighting of its task end: %+v", closes)
	}
	if closes := f.endedSweep(121, time.Hour); len(closes) != 1 || len(f.closed()) != 1 {
		t.Fatalf("a reprompted worker's pane did not close an hour after its task end was first seen: %+v closed=%v info=%v", closes, f.closed(), f.info)
	}
}

// A task that reopens and ends again restarts the deadline: the first
// sighting of the earlier end must not date the new one, or the newly ended
// worker's pane would close at once (and a --keep pane lose its day).
func TestEndedSweepRestartsTheDeadlineWhenATaskReopensAndEndsAgain(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("w", "implementer", "42")
	f.status[pane] = "working"
	f.tasks["42"] = "merged"
	f.endedSweep(0, time.Hour)
	f.tasks["42"] = "developing"
	f.endedSweep(30, time.Hour)
	f.tasks["42"] = "merged"
	if closes := f.endedSweep(61, time.Hour); len(closes) != 0 || len(f.closed()) != 0 {
		t.Fatalf("a re-ended task reused the earlier sighting: %+v", closes)
	}
	if closes := f.endedSweep(121, time.Hour); len(closes) != 1 || len(f.closed()) != 1 {
		t.Fatalf("a re-ended task did not close an hour after its own end: %+v closed=%v info=%v", closes, f.closed(), f.info)
	}
}

func TestEndedSweepRecordsFinalLoss(t *testing.T) {
	for _, tc := range []struct {
		name, end, reason string
		replaced          bool
		wantFinal         int
	}{
		{name: "lost", end: "job.lost", reason: "job_lost", wantFinal: 1},
		{name: "replaced", end: "job.lost", reason: "job_replaced", replaced: true},
		{name: "completed", end: "job.completed", reason: "job_completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			role, task := "implementer", "42"
			if tc.name == "completed" {
				role, task = "reviewer", ""
			}
			pane := f.job("j", role, task)
			if err := jobowner.Assign(f.a.Jobs, "j", 7); err != nil {
				t.Fatal(err)
			}
			putEvent(t, f.a, "j", tc.end, map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			if tc.replaced {
				putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "successor"})
			} else {
				f.shut[pane] = true
			}
			check := func() {
				t.Helper()
				evs, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				finals, reaps := 0, 0
				for _, ev := range sequenceGroups(evs) {
					switch {
					case ev.Kind == "job.lost" && payloadBool(ev.Payload, "final"):
						finals++
						epoch, _ := number(ev.Payload, "owner_epoch")
						if reaps != 0 || str(ev.Payload, "reason") != "pane_gone_after_loss" ||
							str(ev.Payload, "owner_lane") != "owner" || str(ev.Payload, "pane_id") != pane || epoch != 7 {
							t.Fatalf("unexpected final loss: %+v", ev.Payload)
						}
					case ev.Kind == "job.reaped":
						reaps++
						if str(ev.Payload, "reason") != tc.reason {
							t.Fatalf("unexpected reap: %+v", ev.Payload)
						}
					}
				}
				if finals != tc.wantFinal || reaps != 1 {
					t.Fatalf("final losses=%d, want %d; reaps=%d, want 1", finals, tc.wantFinal, reaps)
				}
			}
			f.endedSweep(61, time.Hour)
			check()
			f.endedSweep(62, time.Hour)
			check()

			// Restart after the final loss reached disk but before the reap.
			if tc.wantFinal != 0 {
				evs, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				for _, ev := range evs {
					if ev.Kind == "job.reaped" {
						if err := os.Remove(filepath.Join(f.a.Jobs, "j", "events", ev.name)); err != nil {
							t.Fatal(err)
						}
					}
				}
			}
			f.a = &App{Home: f.a.Home, Jobs: f.a.Jobs, Runner: f.runner, JobStore: f.store,
				Now: f.a.Now, Out: io.Discard, Err: io.Discard, Arbiter: f.a.Arbiter}
			f.sweeper = &TaskPaneSweeper{Grace: 10 * time.Minute, TaskState: f.sweeper.TaskState, PR: f.sweeper.PR}
			f.endedSweep(123, time.Hour)
			check()
		})
	}
}

func TestPaneSweepFinalLossReviewEdges(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*paneSweepFixture, string)
		reap   string
		final  bool
	}{
		{"merged task", func(f *paneSweepFixture, _ string) { f.tasks["42"] = "merged" }, "task_merged", true},
		{"merged task already lost", func(f *paneSweepFixture, _ string) {
			f.tasks["42"] = "merged"
			f.store.records["j"]["state"] = "lost"
		}, "task_merged", true},
		{"hub reassigned", func(f *paneSweepFixture, _ string) {
			f.store.putErr = errJobReassigned
		}, "job_lost", false},
		{"reused label", func(f *paneSweepFixture, pane string) {
			f.status["p-other"], f.names["p-other"], f.sessions["p-other"] = "working", f.names[pane], `{"value":"other"}`
		}, "job_lost", true},
		{"canceled task", func(f *paneSweepFixture, _ string) { f.tasks["42"] = "dropped" }, "task_dropped", true},
		{"unconfirmed hk write", func(f *paneSweepFixture, _ string) { f.store.putErr = errors.New("hk unavailable") }, "", false},
		{"hk successor", func(f *paneSweepFixture, _ string) {
			f.store.records["j"]["state"] = "lost"
			f.store.records["j"]["end_reason"] = "quota_stop pool=pool-a replaced_by=successor"
		}, "job_lost", false},
		{"moved label", func(f *paneSweepFixture, pane string) {
			f.status["p-moved"], f.names["p-moved"] = "working", f.names[pane]
		}, "", false},
		{"moved session", func(f *paneSweepFixture, pane string) {
			f.status["p-moved"], f.names["p-moved"], f.sessions["p-moved"] = "working", "new-name", f.sessions[pane]
		}, "", false},
		{"completed before close", func(f *paneSweepFixture, pane string) {
			f.shut[pane] = false
			f.onPaneRead(func() { putEvent(f.t, f.a, "j", "job.completed", nil) })
		}, "job_lost", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			role, task := "implementer", "42"
			if tc.name == "completed before close" {
				role, task = "reviewer", ""
			}
			pane := f.job("j", role, task)
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			f.shut[pane] = true
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: f.tasks["42"], JobID: "j"}, nil
			}
			tc.change(f, pane)
			check := func(wantReap string, wantFinal bool) {
				t.Helper()
				events, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				finals := 0
				for _, ev := range events {
					if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
						finals++
					}
				}
				want := 0
				if wantFinal {
					want = 1
				}
				if reap := str(f.reaped("j"), "reason"); reap != wantReap || finals != want {
					t.Fatalf("reap=%q, final losses=%d; want %q and %d", reap, finals, wantReap, want)
				}
			}
			f.endedSweep(61, time.Hour)
			check(tc.reap, tc.final)
			if tc.name == "hub reassigned" && len(f.ownerNotices()) != 0 {
				t.Fatalf("reassigned job sent notices %v", f.ownerNotices())
			}
			if tc.final && str(f.store.record(t, "j"), "state") != "lost" {
				t.Fatal("the shared job record was not marked lost")
			}
			if tc.name == "unconfirmed hk write" {
				f.store.putErr = nil
				f.endedSweep(62, time.Hour)
				check("job_lost", true)
			}
		})
	}
}

func TestPaneSweepCleansUpWithoutConfirmedSharedLoss(t *testing.T) {
	for _, tc := range []struct {
		name, state, taskState, reason string
		wantFinal                      bool
	}{
		{"absent", "", "", "job_lost", true},
		{"completed", "completed", "", "job_lost", false},
		{"merged and completed", "completed", "merged", "task_merged", false},
		{"escalated", "escalated", "", "job_lost", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			seedLedger(t, f.a, "j")
			pane := f.job("j", "implementer", "42")
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			putEvent(t, f.a, "j", "job.lane_registered", map[string]any{"hub_lane": "lane-j", "hub_lane_machine": f.a.machine(), "pane_id": pane})
			f.shut[pane] = true
			f.tasks["42"] = tc.taskState
			if tc.state == "" {
				delete(f.store.records, "j")
			} else {
				f.store.records["j"]["state"] = tc.state
				if tc.state == "completed" {
					// The shared done result committed before the local job.completed.
					f.store.records["j"]["result"] = "committed result"
				}
			}

			assertCleanup := func() {
				t.Helper()
				pools, err := f.a.ledger().QuotaPools(t.Context(), "j")
				if err != nil || len(pools) != 0 {
					t.Fatalf("quota not released: pools=%v err=%v", pools, err)
				}
				removals := 0
				for _, cmd := range f.runner.Calls {
					if cmd.Name == "panewire" && strings.HasPrefix(strings.Join(cmd.Args, " "), "lanes rm lane-j ") {
						removals++
					}
				}
				if removals != 1 {
					t.Fatalf("lane removals=%d, want 1", removals)
				}
				events, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				finals, reaps := 0, 0
				for _, ev := range events {
					if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
						finals++
					}
					if ev.Kind == "job.reaped" {
						reaps++
						if got := str(ev.Payload, "reason"); got != tc.reason {
							t.Fatalf("reap reason=%q, want %q", got, tc.reason)
						}
					}
				}
				wantFinals := 0
				if tc.wantFinal {
					wantFinals = 1
				}
				if finals != wantFinals || reaps != 1 {
					t.Fatalf("final losses=%d, want %d; reaps=%d, want 1", finals, wantFinals, reaps)
				}
				record, err := f.store.Get(t.Context(), "j")
				if tc.state == "" {
					if !errors.Is(err, errJobNotFound) {
						t.Fatalf("expected the shared record to remain absent, got record=%v err=%v", record, err)
					}
				} else if err != nil || str(record, "state") != tc.state ||
					(tc.state == "completed" && str(record, "result") != "committed result") {
					t.Fatalf("shared record changed: record=%v err=%v", record, err)
				}
			}
			f.endedSweep(61, time.Hour)
			assertCleanup()
			f.endedSweep(123, time.Hour)
			assertCleanup()
		})
	}
}

func TestPaneSweepRetriesUnreadableLedgerBeforeFinalLoss(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "reviewer", "")
	putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
	f.shut[pane] = true
	unreadable := filepath.Join(f.a.Jobs, "j", "events", "99999-job.note.json")
	f.a.JobStore = revokingJobStore{JobStore: f.store, onGet: func() error {
		// The ledger becomes unreadable after the sweep's initial fold,
		// just before it checks ownership for the shared write.
		return os.WriteFile(unreadable, []byte("{"), 0600)
	}}
	f.endedSweep(61, time.Hour)
	if err := os.Remove(unreadable); err != nil {
		t.Fatal(err)
	}
	if f.reaped("j") != nil {
		t.Fatal("the sweep reaped a job whose ledger was unreadable during the ownership check")
	}
	if state := str(f.store.record(t, "j"), "state"); state != "spawned" {
		t.Fatalf("shared job state=%q, want spawned", state)
	}

	f.a.JobStore = f.store
	f.endedSweep(62, time.Hour)
	events, err := f.a.events("j")
	if err != nil {
		t.Fatal(err)
	}
	finals := 0
	for _, ev := range sequenceGroups(events) {
		if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
			finals++
		}
		if ev.Kind == "job.reaped" && finals != 1 {
			t.Fatalf("final losses before reap=%d, want 1", finals)
		}
	}
	if finals != 1 || f.reaped("j") == nil {
		t.Fatalf("retry final losses=%d, reap=%v", finals, f.reaped("j"))
	}
}

func TestPaneSweepDoesNotReuseLegacyFinalLossFromAnEarlierAttempt(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42")
	putEvent(t, f.a, "j", "job.lost", map[string]any{"reason": "hub_close", "final": true})
	if err := jobowner.Assign(f.a.Jobs, "j", 2); err != nil {
		t.Fatal(err)
	}
	putEvent(t, f.a, "j", "job.reprompted", nil)
	putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
	f.shut[pane] = true
	f.endedSweep(61, time.Hour)
	got := endReasons(t, f.a, "j")
	if len(got) != 3 || got[2] != paneSweepFinalLossReason || f.reaped("j") == nil {
		t.Fatalf("job.lost reasons=%v, reap=%v", got, f.reaped("j"))
	}
}

func TestPaneSweepKeepsARecordSettledLossPaneUntilCompletion(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42", map[string]any{"cwd": t.TempDir()})
	f.tasks["42"], f.category["42"] = "reviewing", "started"
	f.prChanges["42"] = []PRChange{{Number: 9, State: "open", Head: paneSweepTestHead, Repo: "mgh3326/panewire"}}
	putEvent(t, f.a, "j", eventRecordSettled, map[string]any{"report_sha256": "abc123", "pinned": true})
	putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "decision_unanswered"})
	f.store.records["j"]["state"] = "completed"

	closes := f.endedSweep(61, time.Hour)
	if len(closes) != 0 || len(f.closed()) != 0 || f.reaped("j") != nil {
		t.Fatalf("a record-settled loss closed a live pane before job.completed: closes=%+v closed=%v reap=%v", closes, f.closed(), f.reaped("j"))
	}
}

func TestPaneSweepSettlesANonQuotaLossWhosePaneIsGone(t *testing.T) {
	for _, tc := range []struct {
		name   string
		listed bool
		openPR bool
	}{
		{name: "pane still listed", listed: true},
		{name: "pane gone from both listings"},
		{name: "pane gone with an open PR", openPR: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			pane := f.job("j", "implementer", "42", map[string]any{"cwd": t.TempDir()})
			f.tasks["42"] = "developing"
			if tc.openPR {
				f.prChanges["42"] = []PRChange{{Number: 9, State: "open", Head: paneSweepTestHead, Repo: "mgh3326/panewire"}}
			}
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "decision_unanswered"})
			if !tc.listed {
				f.shut[pane] = true
			}

			closes := f.endedSweep(61, time.Hour)
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			finals, reaps := 0, 0
			for _, ev := range events {
				if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
					finals++
				}
				if ev.Kind == "job.reaped" {
					reaps++
				}
			}
			if tc.listed {
				if len(closes) != 0 || len(f.closed()) != 0 || finals != 0 || reaps != 0 {
					t.Fatalf("a listed pane was settled as gone: closes=%+v closed=%v finals=%d reaps=%d", closes, f.closed(), finals, reaps)
				}
				return
			}
			if len(closes) != 1 || closes[0].Reason != SweepPaneGone || len(f.closed()) != 0 {
				t.Fatalf("the gone pane was not reaped without a close: closes=%+v closed=%v", closes, f.closed())
			}
			if finals != 1 || reaps != 1 {
				t.Fatalf("final losses=%d, reaps=%d; want one of each", finals, reaps)
			}
		})
	}
}

func TestPaneSweepRecordsFinalLossWhenSharedRecordAbsent(t *testing.T) {
	for _, tc := range []struct {
		name  string
		epoch uint64
	}{
		{"epoch 1", 1},
		{"epoch 2", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			seedLedgerQuota(t, f.a, "j", tc.epoch)
			pane := f.job("j", "implementer", "42")
			if tc.epoch > 1 {
				if err := jobowner.Assign(f.a.Jobs, "j", tc.epoch); err != nil {
					t.Fatal(err)
				}
			}
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			f.shut[pane] = true
			delete(f.store.records, "j")

			check := func() {
				t.Helper()
				events, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				finals, reaps := 0, 0
				for _, ev := range sequenceGroups(events) {
					switch {
					case ev.Kind == "job.lost" && payloadBool(ev.Payload, "final"):
						finals++
						epoch, _ := number(ev.Payload, "owner_epoch")
						if reaps != 0 || str(ev.Payload, "reason") != paneSweepFinalLossReason || uint64(epoch) != tc.epoch {
							t.Fatalf("unexpected final loss: %+v", ev.Payload)
						}
					case ev.Kind == "job.reaped":
						reaps++
					}
				}
				if finals != 1 || reaps != 1 {
					t.Fatalf("final losses=%d, reaps=%d; want one of each", finals, reaps)
				}
			}
			f.endedSweep(61, time.Hour)
			check()
			f.endedSweep(62, time.Hour)
			check()

			// Restart after the final loss reached disk but before the reap.
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			for _, ev := range events {
				if ev.Kind == "job.reaped" {
					if err := os.Remove(filepath.Join(f.a.Jobs, "j", "events", ev.name)); err != nil {
						t.Fatal(err)
					}
				}
			}
			f.a = &App{Home: f.a.Home, Jobs: f.a.Jobs, Runner: f.runner, JobStore: f.store,
				Now: f.a.Now, Out: io.Discard, Err: io.Discard, Arbiter: f.a.Arbiter}
			f.sweeper = &TaskPaneSweeper{Grace: 10 * time.Minute, TaskState: f.sweeper.TaskState, PR: f.sweeper.PR}
			f.endedSweep(123, time.Hour)
			check()
		})
	}
}

func TestPaneSweepRecordsFinalLossForEscalatedRecord(t *testing.T) {
	f := newPaneSweepFixture(t)
	seedLedger(t, f.a, "j")
	pane := f.job("j", "implementer", "42")
	putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
	putEvent(t, f.a, "j", "job.lane_registered", map[string]any{"hub_lane": "lane-j", "hub_lane_machine": f.a.machine(), "pane_id": pane})
	f.shut[pane] = true
	f.store.records["j"]["state"] = "escalated"

	assertCleanup := func() {
		t.Helper()
		pools, err := f.a.ledger().QuotaPools(t.Context(), "j")
		if err != nil || len(pools) != 0 {
			t.Fatalf("quota not released: pools=%v err=%v", pools, err)
		}
		removals := 0
		for _, cmd := range f.runner.Calls {
			if cmd.Name == "panewire" && strings.HasPrefix(strings.Join(cmd.Args, " "), "lanes rm lane-j ") {
				removals++
			}
		}
		if removals != 1 {
			t.Fatalf("lane removals=%d, want 1", removals)
		}
		events, err := f.a.events("j")
		if err != nil {
			t.Fatal(err)
		}
		finals, reaps := 0, 0
		for _, ev := range sequenceGroups(events) {
			switch {
			case ev.Kind == "job.lost" && payloadBool(ev.Payload, "final"):
				finals++
				if reaps != 0 || str(ev.Payload, "reason") != paneSweepFinalLossReason {
					t.Fatalf("unexpected final loss: %+v", ev.Payload)
				}
			case ev.Kind == "job.reaped":
				reaps++
			}
		}
		if finals != 1 || reaps != 1 {
			t.Fatalf("final losses=%d, reaps=%d; want one of each", finals, reaps)
		}
	}
	f.endedSweep(61, time.Hour)
	assertCleanup()
	f.endedSweep(62, time.Hour)
	assertCleanup()
}

func TestPaneSweepDoesNotFinalLossACommittedDone(t *testing.T) {
	for _, tc := range []struct {
		name          string
		record        map[string]any
		ledgerSettled bool
	}{
		{"shared result and report pins", map[string]any{"result": "committed result", "report_doc": "reports/j/result.md", "report_sha256": "abc123"}, false},
		{"ledger settled before job completed", map[string]any{"report_doc": "reports/j/result.md", "report_sha256": "abc123"}, true},
		{"completed without done evidence", map[string]any{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			pane := f.job("j", "implementer", "42")
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			if tc.ledgerSettled {
				putEvent(t, f.a, "j", eventRecordSettled, map[string]any{"report_sha256": "abc123", "pinned": true})
			}
			f.shut[pane] = true
			f.store.records["j"]["state"] = "completed"
			for key, value := range tc.record {
				f.store.records["j"][key] = value
			}

			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				return TaskStatus{State: "open", JobID: "j"}, nil
			}
			assertNoFinal := func() {
				t.Helper()
				if got := f.ownerNotices(); len(got) != 0 {
					t.Fatalf("completed job sent notices %v", got)
				}
				events, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				reaps := 0
				for _, ev := range events {
					if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
						t.Fatalf("the sweep published a final loss for a completed record: %+v", ev.Payload)
					}
					if ev.Kind == "job.reaped" {
						reaps++
					}
				}
				if reaps != 1 {
					t.Fatalf("reaps=%d, want 1", reaps)
				}
				record, err := f.store.Get(t.Context(), "j")
				if err != nil || str(record, "state") != "completed" {
					t.Fatalf("shared record changed: record=%v err=%v", record, err)
				}
				for key, value := range tc.record {
					if got, ok := record[key]; !ok || got != value {
						t.Fatalf("shared record field %s=%v, want pinned %v (record=%v)", key, got, value, record)
					}
				}
			}
			f.endedSweep(61, time.Hour)
			assertNoFinal()
			f.endedSweep(62, time.Hour)
			assertNoFinal()
		})
	}
}

func TestPaneSweepDoesNotReuseEarlierAttemptFinalLossAtInitialEpoch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		payload map[string]any
	}{
		{"epochless", map[string]any{}},
		{"explicit owner epoch 1", map[string]any{"owner_epoch": 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			pane := f.job("j", "implementer", "42")
			earlier := map[string]any{"reason": "hub_close", "final": true}
			for key, value := range tc.payload {
				earlier[key] = value
			}
			putEvent(t, f.a, "j", "job.lost", earlier)
			putEvent(t, f.a, "j", "job.reprompted", nil)
			putEvent(t, f.a, "j", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"})
			f.shut[pane] = true

			check := func() {
				t.Helper()
				events, err := f.a.events("j")
				if err != nil {
					t.Fatal(err)
				}
				finals, reaps := 0, 0
				for _, ev := range sequenceGroups(events) {
					switch {
					case ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") && str(ev.Payload, "reason") == paneSweepFinalLossReason:
						finals++
						epoch, _ := number(ev.Payload, "owner_epoch")
						if reaps != 0 || epoch != 1 {
							t.Fatalf("unexpected current-attempt final loss: %+v", ev.Payload)
						}
					case ev.Kind == "job.reaped":
						reaps++
					}
				}
				if finals != 1 || reaps != 1 {
					t.Fatalf("current-attempt final losses=%d, reaps=%d; want one of each", finals, reaps)
				}
			}
			f.endedSweep(61, time.Hour)
			check()
			f.endedSweep(62, time.Hour)
			check()

			// Restart after the current attempt's final loss reached disk but before the reap.
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			for _, ev := range events {
				if ev.Kind == "job.reaped" {
					if err := os.Remove(filepath.Join(f.a.Jobs, "j", "events", ev.name)); err != nil {
						t.Fatal(err)
					}
				}
			}
			f.a = &App{Home: f.a.Home, Jobs: f.a.Jobs, Runner: f.runner, JobStore: f.store,
				Now: f.a.Now, Out: io.Discard, Err: io.Discard, Arbiter: f.a.Arbiter}
			f.sweeper = &TaskPaneSweeper{Grace: 10 * time.Minute, TaskState: f.sweeper.TaskState, PR: f.sweeper.PR}
			f.endedSweep(123, time.Hour)
			check()
		})
	}
}
