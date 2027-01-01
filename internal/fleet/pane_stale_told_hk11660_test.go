package fleet

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 11660: a job pane left without use for a day is listed for its host and
// told once to the job's owner lane (docs/pane-sweep.md, "Panes left without
// use"). Nothing is closed by this step.

// staleStart is the fixture clock every ledger below is seeded at.
var staleStart = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// leftJob seeds a claimed, spawned job whose idle agent carries the job's id.
// The sweep does not judge a builder, so the pass leaves such a job alone.
func (f *paneSweepFixture) leftJob(id, role string) string {
	f.t.Helper()
	pane := "p-" + id
	putEvent(f.t, f.a, id, "job.claim", map[string]any{"owner_lane": "owner", "parent_lane": "parent", "task_id": "7", "role": role})
	putEvent(f.t, f.a, id, "job.spawned", map[string]any{"pane_id": pane, "tab_id": "t-" + pane, "label": id})
	f.status[pane], f.names[pane] = "idle", id
	return pane
}

// stalePass runs what the node's own pass runs at now: the sweep, then the
// stale-pane step.
func (f *paneSweepFixture) stalePass(now time.Time) []StalePane {
	f.t.Helper()
	f.now = now
	if err := f.sweeper.Pass(f.t.Context(), f.a); err != nil {
		f.t.Fatal(err)
	}
	panes, ok := f.sweeper.TellStalePanes(f.t.Context(), f.a)
	if !ok {
		f.t.Fatalf("no list: %s", f.warnings())
	}
	return panes
}

// activity is the time of the job's newest event.
func (f *paneSweepFixture) activity(id string) time.Time {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	var newest time.Time
	for _, ev := range events {
		if ev.Kind != StalePaneToldKind && ev.when.After(newest) {
			newest = ev.when
		}
	}
	return newest
}

func (f *paneSweepFixture) warnings() string { return f.a.Err.(*bytes.Buffer).String() }

// staleRecords are the job's notice records.
func (f *paneSweepFixture) staleRecords(id string) []Event {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	return slices.DeleteFunc(events, func(ev Event) bool { return ev.Kind != StalePaneToldKind })
}

// findings are the stale-pane notices emitted so far.
func (f *paneSweepFixture) findings() [][]string {
	return slices.DeleteFunc(f.ownerNotices(), func(args []string) bool { return emitArg(args, "--type") != "findings" })
}

func emitArg(args []string, flag string) string {
	if i := slices.Index(args, flag); i >= 0 && i+1 < len(args) {
		return args[i+1]
	}
	return ""
}

// wantToldOnce checks one notice to lane, one record and one row, all for id.
func wantToldOnce(t *testing.T, f *paneSweepFixture, panes []StalePane, id, lane, reason string) {
	t.Helper()
	notices := f.findings()
	if len(notices) != 1 || len(panes) != 1 || len(f.staleRecords(id)) != 1 {
		t.Fatalf("%d notices, rows %+v, %d records; warnings %s", len(notices), panes, len(f.staleRecords(id)), f.warnings())
	}
	row := panes[0]
	if row.Job != id || row.Owner != lane || row.Reason != reason || row.ToldAt == nil {
		t.Fatalf("row = %+v, want job %s, lane %s, reason %q, told", row, id, lane, reason)
	}
	args := notices[0]
	text := emitArg(args, "--text")
	// The desk is told about a job with no owner lane, which `jobs close` refuses.
	command := "`panewire jobs close --lane " + lane + " --job " + id + "`"
	offered := lane != stalePaneFallbackLane
	if emitArg(args, "--lane") != lane || emitArg(args, "--kind") != "lane.event" || !strings.Contains(text, "not closed: "+reason+".") ||
		strings.Contains(text, command) != offered || strings.ContainsAny(text, "\r\n") || slices.Contains(args, "--pane") {
		t.Fatalf("notice = %q", args)
	}
	if closed := f.closed(); len(closed) != 0 {
		t.Fatalf("panes closed: %v", closed)
	}
}

// failedWorker seeds a worker whose spawn was recorded as failed: no
// job.spawned, its pane only in job.cleanup_refused, completed, and no task.
func failedWorker(t *testing.T, f *paneSweepFixture) {
	t.Helper()
	putEvent(t, f.a, "w", "job.claim", map[string]any{"owner_lane": "owner", "role": "worker"})
	putEvent(t, f.a, "w", "job.cleanup_refused", map[string]any{"pane_id": "p-w", "label": "w", "reason": "test"})
	putEvent(t, f.a, "w", "job.completed", map[string]any{})
	f.status["p-w"], f.names["p-w"] = "done", "w"
}

func TestStalePaneNamesAJobOfAnotherRole_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	failedWorker(t, f)
	at := f.activity("w").Add(6 * 7 * 24 * time.Hour)

	panes := f.stalePass(at)
	wantToldOnce(t, f, panes, "w", "owner", "failed spawn")
	want := StalePane{Job: "w", Owner: "owner", Role: "worker", Pane: "p-w", LastKind: "job.completed", Reason: "failed spawn"}
	got := panes[0]
	got.LastActivity, got.ToldAt = time.Time{}, nil
	if got != want {
		t.Fatalf("row = %+v, want %+v", got, want)
	}
	if text := emitArg(f.findings()[0], "--text"); !strings.Contains(text, "job w, no task, role worker, ") ||
		!strings.Contains(text, "pane p-w, 1008 hours since the last activity, last event job.completed") {
		t.Fatalf("notice text = %q", text)
	}
}

// A consult that stopped without any end event. Its report name is a
// directory, which the sweep cannot judge, so the sweep does not end it.
func TestStalePaneNamesAJobWithNoEnd_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("c", "consult")
	if err := os.Mkdir(filepath.Join(f.a.Jobs, "c", "report.md"), 0700); err != nil {
		t.Fatal(err)
	}
	panes := f.stalePass(f.activity("c").Add(25 * time.Hour))
	wantToldOnce(t, f, panes, "c", "owner", "no end recorded")
	if j, err := f.a.job("c"); err != nil || j.Terminal || j.Reaped {
		t.Fatalf("job ended: %+v %v", j, err)
	}
}

// taskBoundAuthor seeds a completed author bound to its open task whose PR is
// open: the sweep keeps its pane as task_bound.
func taskBoundAuthor(t *testing.T, f *paneSweepFixture) {
	t.Helper()
	pane := f.job("a", "implementer", "42", map[string]any{"label": "a"})
	f.names[pane] = "a"
	f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		return TaskStatus{State: "developing", JobID: "a"}, nil
	}
	f.prChanges["42"] = []PRChange{{Number: 7, State: "open", Head: paneSweepTestHead}}
	sha := strings.Repeat("1", 64)
	putEvent(t, f.a, "a", eventReportPublished, map[string]any{"report_sha256": sha, "document": reportDocumentKey("a", sha)})
	putEvent(t, f.a, "a", "job.completed", map[string]any{"report_sha256": sha})
}

func TestStalePaneNamesTheSweepsOwnKeepReason_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	taskBoundAuthor(t, f)
	panes := f.stalePass(f.activity("a").Add(25 * time.Hour))
	if !f.infoHas("task pane kept", "job=a", "reason=task_bound") {
		t.Fatalf("sweep did not keep it as task_bound: %q", f.info)
	}
	wantToldOnce(t, f, panes, "a", "owner", "task_bound")
	if panes[0].Task != "42" || !strings.Contains(emitArg(f.findings()[0], "--text"), "job a, task 42, role implementer, ") {
		t.Fatalf("row = %+v, notice %q", panes[0], f.findings()[0])
	}
}

// Each case breaks one condition of the table from a job that is otherwise
// listed: no notice, no record and no row.
func TestStalePaneConditions_hk11660(t *testing.T) {
	quota := func(t *testing.T, f *paneSweepFixture, reset time.Time) {
		// --keep, so that the sweep, which takes an ended job of any role,
		// leaves the lost builder for this step.
		putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "j", "keep": true})
		putEvent(t, f.a, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "some-pool", "reset_at": reset.Format(time.RFC3339)})
	}
	// at is when the pass runs; every break gets it first.
	at := staleStart.Add(48 * time.Hour)
	for _, tc := range []struct {
		name   string
		break_ func(t *testing.T, f *paneSweepFixture)
		listed bool
	}{
		{name: "nothing broken", break_: func(*testing.T, *paneSweepFixture) {}, listed: true},
		{name: "1 reaped", break_: func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.reaped", map[string]any{})
		}},
		{name: "1 reaped before the newest claim", break_: func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.reaped", map[string]any{})
			putEvent(t, f.a, "j", "job.reclaim", map[string]any{"owner_lane": "owner", "role": "builder"})
		}, listed: true},
		{name: "1 lead", break_: func(t *testing.T, f *paneSweepFixture) {
			putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "label": "j", "role": "lead"})
		}},
		{name: "2 no agent of the job's name", break_: func(_ *testing.T, f *paneSweepFixture) { f.names["p-j"] = "someone-else" }},
		{name: "2 two agents of the job's name", break_: func(_ *testing.T, f *paneSweepFixture) {
			f.status["p-2"], f.names["p-2"] = "idle", "j"
		}},
		{name: "2 another pane", break_: func(_ *testing.T, f *paneSweepFixture) {
			f.shut["p-j"] = true
			f.status["p-2"], f.names["p-2"] = "idle", "j"
		}},
		{name: "3 working", break_: func(_ *testing.T, f *paneSweepFixture) { f.status["p-j"] = "working" }},
		{name: "3 blocked", break_: func(_ *testing.T, f *paneSweepFixture) { f.status["p-j"] = "blocked" }},
		{name: "3 done", break_: func(_ *testing.T, f *paneSweepFixture) { f.status["p-j"] = "done" }, listed: true},
		{name: "4 a delivery an hour ago", break_: func(_ *testing.T, f *paneSweepFixture) {
			f.sweeper.PaneDelivered = func(_ context.Context, pane string) (time.Time, bool, error) {
				return at.Add(-time.Hour), pane == "p-j", nil
			}
		}},
		{name: "5 reset ahead", break_: func(t *testing.T, f *paneSweepFixture) { quota(t, f, at.Add(time.Hour)) }},
		{name: "5 reset under a day past", break_: func(t *testing.T, f *paneSweepFixture) { quota(t, f, at.Add(-24*time.Hour+time.Second)) }},
		{name: "5 reset a day past", break_: func(t *testing.T, f *paneSweepFixture) { quota(t, f, at.Add(-24*time.Hour)) }, listed: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.leftJob("j", "builder")
			tc.break_(t, f)
			panes := f.stalePass(at)
			want := 0
			if tc.listed {
				want = 1
			}
			if len(panes) != want || len(f.findings()) != want || len(f.staleRecords("j")) != want {
				t.Fatalf("rows %+v, %d notices, %d records, want %d; %s", panes, len(f.findings()), len(f.staleRecords("j")), want, f.warnings())
			}
		})
	}
}

func TestStalePaneAgeBoundary_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "builder")
	at := f.activity("j")
	if panes := f.stalePass(at.Add(24*time.Hour - time.Second)); len(panes) != 0 || len(f.findings()) != 0 {
		t.Fatalf("listed a second short of a day: %+v", panes)
	}
	wantToldOnce(t, f, f.stalePass(at.Add(24*time.Hour)), "j", "owner", "role not swept")
}

// The pane id is job.spawned's, else job.pane_opened's, else a cleanup
// record's, read from the newest claim.
func TestStalePaneRecordedPane_hk11660(t *testing.T) {
	ev := func(kind, pane string) Event { return Event{Kind: kind, Payload: map[string]any{"pane_id": pane}} }
	for _, tc := range []struct {
		name    string
		events  []Event
		pane    string
		spawned bool
	}{
		{"receipt over the rest", []Event{ev("job.claim", ""), ev(eventPaneOpened, "o"), ev("job.spawned", "s"), ev("job.cleanup_refused", "c")}, "s", true},
		{"opened over cleanup", []Event{ev("job.claim", ""), ev("job.cleanup_pending", "c"), ev(eventPaneOpened, "o")}, "o", false},
		{"cleanup alone", []Event{ev("job.claim", ""), ev("job.cleanup_pending", "c")}, "c", false},
		{"the newest claim's", []Event{ev("job.claim", ""), ev("job.spawned", "old"), ev("job.reclaim", ""), ev("job.cleanup_refused", "c")}, "c", false},
		{"an earlier attempt's when the newest wrote none", []Event{ev("job.claim", ""), ev("job.spawned", "old"), ev("job.reclaim", "")}, "old", true},
		{"none", []Event{ev("job.claim", "")}, "", false},
	} {
		if got := stalePaneRecorded(tc.events); got.pane != tc.pane || got.spawned != tc.spawned {
			t.Errorf("%s: %q %v, want %q %v", tc.name, got.pane, got.spawned, tc.pane, tc.spawned)
		}
	}
}

// A ledger, a journal or a pane list that cannot be read never produces a
// notice.
func TestStalePaneUnreadableEvidence_hk11660(t *testing.T) {
	for _, tc := range []struct {
		name    string
		break_  func(t *testing.T, f *paneSweepFixture)
		ok      bool
		warning string
	}{
		{"ledger", func(t *testing.T, f *paneSweepFixture) {
			if err := os.WriteFile(filepath.Join(f.a.Jobs, "j", "events", "0009-job.spawned.json"), []byte("{"), 0600); err != nil {
				t.Fatal(err)
			}
		}, true, "stale pane of job j not judged"},
		{"journal", func(_ *testing.T, f *paneSweepFixture) {
			f.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) {
				return time.Time{}, false, errors.New("journal down")
			}
		}, true, "stale pane of job j not judged: journal down"},
		{"pane list", func(_ *testing.T, f *paneSweepFixture) {
			base := f.runner.Do
			f.runner.Do = func(c Command) Result {
				if c.Name == "herdr" {
					return Result{Code: 1, Err: "herdr down"}
				}
				return base(c)
			}
		}, false, "stale panes not listed: herdr unreadable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			f.leftJob("j", "builder")
			tc.break_(t, f)
			f.now = staleStart.Add(48 * time.Hour)
			panes, ok := f.sweeper.TellStalePanes(t.Context(), f.a)
			if ok != tc.ok || len(panes) != 0 || len(f.findings()) != 0 {
				t.Fatalf("ok %v, rows %+v, %d notices", ok, panes, len(f.findings()))
			}
			if got := f.warnings(); strings.Count(got, "warning:") != 1 || !strings.Contains(got, tc.warning) {
				t.Fatalf("warnings = %q", got)
			}
		})
	}
}

// restart replaces the sweeper with one that remembers nothing, over the same
// files.
func (f *paneSweepFixture) restart() {
	old := f.sweeper
	f.sweeper = &TaskPaneSweeper{Grace: old.Grace, TaskState: old.TaskState, PR: old.PR, Info: old.Info, PaneDelivered: old.PaneDelivered}
}

func TestStalePaneIsToldOncePerIdleStretch_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "builder")
	first := f.activity("j").Add(24 * time.Hour)
	wantToldOnce(t, f, f.stalePass(first), "j", "owner", "role not swept")
	firstID := emitArg(f.findings()[0], "--event-id")
	wantToldOnce(t, f, f.stalePass(first.Add(5*time.Minute)), "j", "owner", "role not swept")
	f.restart()
	wantToldOnce(t, f, f.stalePass(first.Add(48*time.Hour)), "j", "owner", "role not swept")

	f.now = first.Add(49 * time.Hour)
	putEvent(t, f.a, "j", "job.reprompted", map[string]any{})
	again := f.activity("j")
	if panes := f.stalePass(again.Add(23 * time.Hour)); len(panes) != 0 || len(f.findings()) != 1 {
		t.Fatalf("new activity 23h old: rows %+v", panes)
	}
	panes := f.stalePass(again.Add(24 * time.Hour))
	notices := f.findings()
	if len(panes) != 1 || len(notices) != 2 || len(f.staleRecords("j")) != 2 || emitArg(notices[1], "--event-id") == firstID {
		t.Fatalf("after new activity: rows %+v, notices %q", panes, notices)
	}
}

// A delivery is activity. A journal that later drops that row leaves the pane
// covered by the notice for it.
func TestStalePaneToldForADeliveryStaysTold_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "builder")
	delivered := f.activity("j").Add(time.Hour)
	f.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) { return delivered, true, nil }
	wantToldOnce(t, f, f.stalePass(delivered.Add(24*time.Hour)), "j", "owner", "role not swept")
	if want := "stale-pane-j-" + jsonNumber(t, delivered.Unix()); emitArg(f.findings()[0], "--event-id") != want {
		t.Fatalf("event id = %q, want %q", emitArg(f.findings()[0], "--event-id"), want)
	}
	f.sweeper.PaneDelivered = nil
	wantToldOnce(t, f, f.stalePass(delivered.Add(30*time.Hour)), "j", "owner", "role not swept")
}

func jsonNumber(t *testing.T, n int64) string {
	t.Helper()
	b, err := json.Marshal(n)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// emitAnswers makes every `panewire emit` answer r.
func (f *paneSweepFixture) emitAnswers(r Result) {
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "panewire" && len(c.Args) > 0 && c.Args[0] == "emit" {
			return r
		}
		return base(c)
	}
}

func TestStalePaneFailedEmitRetriesAfterAnHour_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "builder")
	healthy := f.runner.Do
	f.emitAnswers(Result{Code: 1, Err: "emit: event file could not be written"})
	at := f.activity("j").Add(24 * time.Hour)
	for _, step := range []struct {
		after time.Duration
		emits int
	}{{0, 1}, {time.Hour - time.Second, 1}, {time.Hour, 2}} {
		panes := f.stalePass(at.Add(step.after))
		if len(panes) != 1 || panes[0].ToldAt != nil || len(f.findings()) != step.emits || len(f.staleRecords("j")) != 0 {
			t.Fatalf("after %s: rows %+v, %d emits, %d records", step.after, panes, len(f.findings()), len(f.staleRecords("j")))
		}
	}
	f.runner.Do = healthy
	panes := f.stalePass(at.Add(2 * time.Hour))
	if len(panes) != 1 || panes[0].ToldAt == nil || len(f.findings()) != 3 || len(f.staleRecords("j")) != 1 {
		t.Fatalf("healthy emit: rows %+v, %d emits", panes, len(f.findings()))
	}
}

func TestStalePaneDuplicateEmitCountsAsSent_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.leftJob("j", "builder")
	f.emitAnswers(Result{Code: 2, Err: "emit: duplicate event_id\n"})
	panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
	wantToldOnce(t, f, panes, "j", "owner", "role not swept")
	if f.warnings() != "" {
		t.Fatalf("warnings = %q", f.warnings())
	}
}

func TestStalePaneWithNoOwnerLaneTellsTheDesk_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	putEvent(t, f.a, "j", "job.claim", map[string]any{"task_id": "7", "role": "builder"})
	putEvent(t, f.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "label": "j"})
	f.status["p-j"], f.names["p-j"] = "idle", "j"
	panes := f.stalePass(f.activity("j").Add(24 * time.Hour))
	wantToldOnce(t, f, panes, "j", "operator-desk", "role not swept")
}

// A pane the same pass closed is gone from the list read after it.
func TestStalePaneClosedByTheSamePassIsNotListed_hk11660(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("r", "reviewer", "7", map[string]any{"label": "r"})
	f.names[pane] = "r"
	putEvent(t, f.a, "r", "job.completed", map[string]any{})
	panes := f.stalePass(f.activity("r").Add(25 * time.Hour))
	if closed := f.closed(); !slices.Equal(closed, []string{pane}) {
		t.Fatalf("closed %v: %q", closed, f.info)
	}
	if len(panes) != 0 || len(f.findings()) != 0 {
		t.Fatalf("rows %+v, notices %q", panes, f.findings())
	}
}

// The step leaves the count the heartbeat carries as it was.
func TestStalePaneStepLeavesTheEndedPaneCount_hk11660(t *testing.T) {
	for name, seed := range map[string]func(t *testing.T, f *paneSweepFixture){
		"another role": failedWorker,
		"no end": func(t *testing.T, f *paneSweepFixture) {
			f.leftJob("c", "consult")
			if err := os.Mkdir(filepath.Join(f.a.Jobs, "c", "report.md"), 0700); err != nil {
				t.Fatal(err)
			}
		},
		"task bound": taskBoundAuthor,
	} {
		t.Run(name, func(t *testing.T) {
			counts := func(step bool) []int {
				f := newPaneSweepFixture(t)
				seed(t, f)
				var got []int
				f.sweeper.EndedOpen = func(n int) { got = append(got, n) }
				for _, after := range []time.Duration{25 * time.Hour, 26 * time.Hour, 50 * time.Hour} {
					f.now = staleStart.Add(after)
					if err := f.sweeper.Pass(t.Context(), f.a); err != nil {
						t.Fatal(err)
					}
					if step {
						if _, ok := f.sweeper.TellStalePanes(t.Context(), f.a); !ok {
							t.Fatal(f.warnings())
						}
					}
				}
				if step && len(f.findings()) == 0 {
					t.Fatalf("the step told nothing: %s", f.warnings())
				}
				return got
			}
			with, without := counts(true), counts(false)
			if len(without) != 3 || !slices.Equal(with, without) {
				t.Fatalf("ended panes with the step %v, without %v", with, without)
			}
		})
	}
}

// nodeNoteKinds are the node's own notes: each reader below skips them all.
var nodeNoteKinds = []string{StalePaneToldKind, LongRunToldKind}

// told appends the node note kind as the job's newest event, an hour from now.
func told(t *testing.T, a *App, job, kind string) {
	t.Helper()
	if err := a.event(t.Context(), job, kind, map[string]any{"activity_at": a.Now().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
}

func TestStalePaneRecordChangesNoEndOrWatcherState_hk11660(t *testing.T) {
	for name, end := range map[string]map[string]any{
		"live":       nil,
		"completed":  {"kind": "job.completed"},
		"quota stop": {"kind": "job.lost", "reason": "quota_stop", "pool": "some-pool"},
		"reaped":     {"kind": "job.reaped"},
	} {
		for _, kind := range nodeNoteKinds {
			t.Run(name+"/"+kind, func(t *testing.T) {
				f := newPaneSweepFixture(t)
				f.leftJob("j", "implementer")
				if end != nil {
					putEvent(t, f.a, "j", end["kind"].(string), end)
				}
				read := func() (Job, decisionMark, bool, time.Time) {
					j, err := f.a.job("j")
					if err != nil {
						t.Fatal(err)
					}
					_, announced := announcedQuotaStop(j)
					return j, viewLedger(j.Events).decision(), announced, f.sweeper.paneSweepEndAt(j, f.now)
				}
				f.now = staleStart.Add(time.Hour)
				before, mark, announced, endAt := read()
				told(t, f.a, "j", kind)
				after, markAfter, announcedAfter, endAtAfter := read()
				if len(after.Events) != len(before.Events)+1 {
					t.Fatal("no record written")
				}
				before.Events, after.Events = nil, nil
				if x, y := jsonText(t, before), jsonText(t, after); x != y {
					t.Fatalf("job changed:\n%s\n%s", x, y)
				}
				if mark != markAfter || announced != announcedAfter || !endAt.Equal(endAtAfter) {
					t.Fatalf("decision %+v → %+v, announced %v → %v, end %v → %v", mark, markAfter, announced, announcedAfter, endAt, endAtAfter)
				}
			})
		}
	}
}

func jsonText(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The sweep closes a completed job's pane at the same time with or without the
// record.
func TestStalePaneRecordKeepsTheSweepsCloseTime_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		for _, record := range []bool{false, true} {
			f := newPaneSweepFixture(t)
			pane := f.job("r", "reviewer", "7")
			putEvent(t, f.a, "r", "job.completed", map[string]any{})
			end := f.activity("r")
			// A working pane closes only at its deadline, an hour after the end.
			f.status[pane] = "working"
			if record {
				f.now = end.Add(59 * time.Minute)
				told(t, f.a, "r", kind)
			}
			f.passAt(end.Add(time.Hour - time.Second))
			early := f.closed()
			f.passAt(end.Add(time.Hour))
			if len(early) != 0 || !slices.Equal(f.closed(), []string{pane}) {
				t.Fatalf("record %v: closed %v then %v", record, early, f.closed())
			}
		}
	}
}

func (f *paneSweepFixture) passAt(now time.Time) {
	f.t.Helper()
	f.now = now
	if err := f.sweeper.Pass(f.t.Context(), f.a); err != nil {
		f.t.Fatal(err)
	}
}

// A failed spawn is quiet, and so ended by the sweep, whether or not its owner
// was told about its pane.
func TestStalePaneRecordLeavesAFailedSpawnQuiet_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		f := newPaneSweepFixture(t)
		putEvent(t, f.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "task_id": "7", "role": "implementer"})
		putEvent(t, f.a, "j", "job.cleanup_refused", map[string]any{"pane_id": "p-j", "label": "j"})
		f.now = f.activity("j").Add(failedSpawnQuietAge)
		quiet := func() bool {
			j, err := f.a.job("j")
			if err != nil {
				t.Fatal(err)
			}
			failed, ok := failedSpawnOf(j)
			if !ok {
				t.Fatal("not a failed spawn")
			}
			return failed.quiet(f.now)
		}
		if !quiet() {
			t.Fatal("not quiet without the record")
		}
		told(t, f.a, "j", kind)
		if !quiet() {
			t.Fatal("the record ended the quiet")
		}
	}
}

func TestStalePaneRecordKeepsTheJobDirsAge_JobDir_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		for _, record := range []bool{false, true} {
			r := newTTLRig(t)
			r.seedJob("j")
			if record {
				r.now = r.base.Add(72 * time.Hour)
				told(t, r.a, "j", kind)
				r.now = r.base.Add(73 * time.Hour)
			}
			if got := line(r.pass(false), "j"); !strings.Contains(got, "reason=confirmed ") {
				t.Fatalf("record %v: %q", record, got)
			}
		}
	}
}

// `panewire prune` reads the age of the newest event of a live job whose pane
// is gone.
func TestStalePaneRecordKeepsThePruneAge_hk11660(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		for _, record := range []bool{false, true} {
			r := newTTLRig(t)
			putEvent(t, r.a, "j", "job.claim", map[string]any{"owner_lane": "owner", "task_id": "7", "role": "implementer"})
			putEvent(t, r.a, "j", "job.spawned", map[string]any{"pane_id": "p-j", "label": "j"})
			r.now = r.base.Add(48 * time.Hour)
			if record {
				told(t, r.a, "j", kind)
			}
			var out bytes.Buffer
			r.a.Out = &out
			if err := r.a.hygiene(t.Context(), "prune", []string{"--job", "j"}); err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(out.String(), "job=j pane=p-j action=reap reason=stale-pane-absent") {
				t.Fatalf("record %v: %q", record, out.String())
			}
		}
	}
}

func TestStalePaneListingBody_hk11660(t *testing.T) {
	at := time.Date(2026, 3, 2, 3, 4, 5, 0, time.UTC)
	body, err := StalePaneListingBody(nil, "machine-a", at)
	if err != nil || string(body) != `{"v":1,"at":"2026-03-02T03:04:05Z","machine":"machine-a","count":0,"panes":[]}` {
		t.Fatalf("empty body = %s %v", body, err)
	}
	body, err = StalePaneListingBody([]StalePane{{Job: "j", Task: "7", Owner: "owner", Role: "consult", Pane: "p", LastActivity: at, LastKind: "job.spawned", Reason: "no end recorded", ToldAt: &at}}, "machine-a", at)
	want := `{"v":1,"at":"2026-03-02T03:04:05Z","machine":"machine-a","count":1,"panes":[{"job":"j","task":"7","owner_lane":"owner","role":"consult","pane":"p","last_activity":"2026-03-02T03:04:05Z","last_event_kind":"job.spawned","reason":"no end recorded","told_at":"2026-03-02T03:04:05Z"}]}`
	if err != nil || string(body) != want {
		t.Fatalf("body = %s %v", body, err)
	}
	if key := StalePaneListingKey("machine-a"); key != "ops/stale-panes/machine-a" {
		t.Fatalf("key = %s", key)
	}
}
