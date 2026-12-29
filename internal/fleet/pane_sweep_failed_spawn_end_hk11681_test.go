package fleet

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
)

// A failed spawn whose ledger also holds an end (hk 11681), and one that was
// revoked, handed off or lost before any cleanup record (hk 10224, cause 1).

// claimFor seeds the claim of job id for task, "" for none, as claim does.
func (f *failedSpawnFixture) claimFor(id, task string) {
	f.t.Helper()
	ctx := f.t.Context()
	if _, err := f.a.ledger().Claim(ctx, arbiter.Claim{Job: id, Lane: "owner", T: "T1", Role: "implementer", TaskID: task, AgentLabel: "agent-" + id}); err != nil {
		f.t.Fatal(err)
	}
	if _, err := f.a.ledger().RecordQuotaPool(ctx, arbiter.QuotaRun{Job: id, Profile: "cmd-dsflash41", Gate: arbiter.Gate{Pool: "example"}, Epoch: 1}); err != nil {
		f.t.Fatal(err)
	}
	if err := f.store.Claim(ctx, id, task, "test-host"); err != nil {
		f.t.Fatal(err)
	}
}

func (f *failedSpawnFixture) record(id, kind string, payload map[string]any) {
	f.t.Helper()
	if err := f.a.event(f.t.Context(), id, kind, payload); err != nil {
		f.t.Fatal(err)
	}
}

// refusedSpawn is a failed spawn's ledger in the order a real one left it:
// claim, job.pane_opened, job.cleanup_refused, job.cleanup_pending.
func (f *failedSpawnFixture) refusedSpawn(id, task string) string {
	f.t.Helper()
	pane := "p-" + id
	f.claimFor(id, task)
	f.opened(id, pane, "t-"+pane)
	f.cleanup(id, "cleanup_refused", pane)
	f.agentOn(pane, "agent-"+id, "idle")
	return pane
}

// bind makes every task read name holder as the job that holds the task.
func (f *failedSpawnFixture) bind(holder string) {
	f.sweeper.TaskState = func(_ context.Context, task string) (TaskStatus, error) {
		if f.taskErr != nil {
			return TaskStatus{}, f.taskErr
		}
		return TaskStatus{State: f.tasks[task], Category: f.category[task], JobID: holder}, nil
	}
}

func (f *failedSpawnFixture) kinds(id string) map[string]int {
	f.t.Helper()
	events, err := f.a.events(id)
	if err != nil {
		f.t.Fatal(err)
	}
	kinds := map[string]int{}
	for _, ev := range events {
		kinds[ev.Kind]++
	}
	return kinds
}

// wantSweptEnd checks the end of a job whose ledger already held one: the pane
// closed with its screen saved, the hk record brought to the ledger's end, the
// lease released, one job.reaped, and no end event written.
func (f *failedSpawnFixture) wantSweptEnd(id, pane, state, endReason, reaped string, before map[string]int) {
	f.t.Helper()
	if got := f.closed(); !slices.Equal(got, []string{pane}) {
		f.t.Fatalf("closed panes = %v; %q", got, f.info)
	}
	if doc := f.hk.docs[PaneScreenDocKey(id)]; !strings.Contains(doc, "last screen of "+pane) {
		f.t.Fatalf("saved screen = %q", doc)
	}
	rec := f.store.record(f.t, id)
	if str(rec, "state") != state || str(rec, "end_reason") != endReason {
		f.t.Fatalf("hk record = %v, want %s %q", rec, state, endReason)
	}
	got := f.reaped(id)
	if str(got, "reason") != reaped || str(got, "pane_id") != pane {
		f.t.Fatalf("job.reaped = %v, want reason %s", got, reaped)
	}
	after := f.kinds(id)
	for _, kind := range []string{"job.lost", "job.revoked", "job.handed_off", "job.completed", "job.escalate"} {
		if after[kind] != before[kind] {
			f.t.Fatalf("%s written by the sweep: %d, before %d", kind, after[kind], before[kind])
		}
	}
	wantPools(f.t, f.a, id)
}

// wantNothingTwice runs a second pass, then one by a restarted node: neither
// writes an event, an hk record or a notice, and neither closes a pane.
func (f *failedSpawnFixture) wantNothingTwice(id string) {
	f.t.Helper()
	events, closed, mark, notices := f.kinds(id), len(f.closed()), f.mark(), len(f.ownerNotices())
	f.passAt(id, 25*time.Hour)
	f.restart()
	f.passAt(id, 25*time.Hour)
	if got := f.kinds(id); len(got) != len(events) {
		f.t.Fatalf("events after two more passes = %v, before %v", got, events)
	}
	for kind, n := range f.kinds(id) {
		if events[kind] != n {
			f.t.Fatalf("%s written twice: %d, before %d", kind, n, events[kind])
		}
	}
	if f.puts(id, mark) != 0 || len(f.closed()) != closed || len(f.ownerNotices()) != notices {
		f.t.Fatalf("a repeated pass acted again: puts %d, closed %v, notices %q", f.puts(id, mark), f.closed(), f.ownerNotices())
	}
}

// One row per end event of the table in docs/pane-sweep.md ("Failed spawns"),
// each over the same ledger.
func TestFailedSpawnWithAnEndIsSwept_hk11681(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		kind                     string
		payload                  map[string]any
		state, endReason, reaped string
	}{
		{"revoked", "job.revoked", map[string]any{}, "lost", "job_revoked", "job_revoked"},
		{"revoked as abandoned", "job.revoked", map[string]any{"outcome": "abandoned", "reason": "no longer wanted"}, "lost", "job_abandoned", "job_abandoned"},
		{"revoked as completed", "job.revoked", map[string]any{"outcome": "completed"}, "completed", "", "job_completed"},
		{"handed off", "job.handed_off", map[string]any{}, "lost", "job_handed_off", "job_handed_off"},
		{"lost for another reason", "job.lost", map[string]any{"reason": "decision_unanswered"}, "lost", "decision_unanswered", "job_lost"},
		{"lost and final", "job.lost", map[string]any{"reason": "pane_gone", "final": true}, "lost", "pane_gone", "job_lost"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.refusedSpawn("j", "42")
			f.record("j", tc.kind, tc.payload)
			before := f.kinds("j")

			f.passAt("j", 23*time.Hour)
			f.wantKeptEnded("j")

			swept := f.passAt("j", 25*time.Hour)
			f.wantSweptEnd("j", pane, tc.state, tc.endReason, tc.reaped, before)
			if want := []SweptPane{{Job: "j", Pane: pane, Role: "implementer", Reason: tc.reaped}}; !slices.Equal(swept, want) {
				t.Fatalf("swept = %v", swept)
			}
			f.wantNothingTwice("j")
		})
	}
}

// The table's first row: with no end event the rule writes its own, once.
func TestFailedSpawnWithNoEndWritesItsOwn_hk11681(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.refusedSpawn("j", "42")
	f.passAt("j", 25*time.Hour)
	f.wantEnded("j", pane, true)
	if doc := f.hk.docs[PaneScreenDocKey("j")]; !strings.Contains(doc, "last screen of "+pane) {
		t.Fatalf("saved screen = %q", doc)
	}
	f.wantNothingTwice("j")
}

// wantKeptEnded checks that nothing was closed or written.
func (f *failedSpawnFixture) wantKeptEnded(id string) {
	f.t.Helper()
	if got := f.closed(); len(got) != 0 {
		f.t.Fatalf("closed panes = %v", got)
	}
	if rec := f.store.record(f.t, id); str(rec, "state") != "claimed" {
		f.t.Fatalf("hk record = %v", rec)
	}
	if reaped := f.reaped(id); reaped != nil {
		f.t.Fatalf("job.reaped = %v; %q", reaped, f.info)
	}
	wantPools(f.t, f.a, id, "example")
}

// The row of job.completed: the worker ran, so the task decides.
func TestFailedSpawnCompletedIsSweptByItsTask_hk11681(t *testing.T) {
	for _, tc := range []struct {
		name  string
		task  string
		setup func(f *failedSpawnFixture)
		kept  string // "" when the job is swept
	}{
		{name: "task ended", task: "42", setup: func(f *failedSpawnFixture) { f.tasks["42"] = "merged" }},
		{name: "task canceled", task: "42", setup: func(f *failedSpawnFixture) { f.tasks["42"], f.category["42"] = "gone", taskCategoryCanceled }},
		{name: "task names another job", task: "42", setup: func(f *failedSpawnFixture) { f.bind("other") }},
		{name: "no task", task: ""},
		{name: "task open, no binding", task: "42", kept: "task_bound"},
		{name: "task names this job", task: "42", setup: func(f *failedSpawnFixture) { f.bind("j") }, kept: "task_bound"},
		{name: "task names an ancestor", task: "42", setup: func(f *failedSpawnFixture) {
			f.bind("parent")
			f.store.records["j"]["parent_job"] = "parent"
		}, kept: "task_bound"},
		{name: "chain cannot be read", task: "42", setup: func(f *failedSpawnFixture) {
			f.bind("other-root")
			f.store.records["j"]["parent_job"] = "unknown-parent"
		}, kept: "pr_state_unknown"},
		{name: "task unreadable", task: "42", setup: func(f *failedSpawnFixture) { f.taskErr = errors.New("hk down") }, kept: "task_read_failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			pane := f.refusedSpawn("j", tc.task)
			f.record("j", "job.completed", map[string]any{})
			if tc.setup != nil {
				tc.setup(f)
			}
			before := f.kinds("j")

			f.passAt("j", 25*time.Hour)
			if tc.kept != "" {
				f.wantKeptEnded("j")
				if !f.infoHas("failed spawn kept", "job=j", "reason="+tc.kept) {
					t.Fatalf("info lines = %q", f.info)
				}
				return
			}
			f.wantSweptEnd("j", pane, "completed", "", "job_completed", before)
			f.wantNothingTwice("j")
		})
	}
}

// A join or an escalation keeps the job, and a reaped one is not judged.
func TestFailedSpawnEndsTheSweepLeaves_hk11681(t *testing.T) {
	for name, kinds := range map[string][]string{
		"joined":              {"job.joined"},
		"escalated":           {"job.escalate"},
		"completed, joined":   {"job.completed", "job.joined"},
		"reaped":              {"job.revoked", "job.reaped"},
		"reprompted":          {"job.lost", "job.reprompted"},
		"completion not done": {eventRecordSettled},
	} {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.refusedSpawn("j", "42")
			f.tasks["42"] = "merged"
			for _, kind := range kinds {
				f.record("j", kind, map[string]any{})
			}
			events, err := f.a.events("j")
			if err != nil {
				t.Fatal(err)
			}
			if _, taken := failedSpawnOf(Job{ID: "j", Events: events}); taken {
				t.Fatal("taken as a failed spawn")
			}
			mark := f.mark()
			f.passAt("j", 25*time.Hour)
			if got := f.closed(); len(got) != 0 || f.puts("j", mark) != 0 {
				t.Fatalf("closed %v, puts %d", got, f.puts("j", mark))
			}
		})
	}
}

// An owner who revoked or an end that came after an escalation lets the job go.
func TestFailedSpawnRevokedAfterAnEscalationIsSwept_hk11681(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.refusedSpawn("j", "42")
	f.record("j", "job.escalate", map[string]any{})
	f.record("j", "job.revoked", map[string]any{})
	before := f.kinds("j")
	f.passAt("j", 25*time.Hour)
	f.wantSweptEnd("j", pane, "lost", "job_revoked", "job_revoked", before)
}

// What hk already holds as ended is not written again; only the lease and the
// reap are owed. A failed write keeps the job for a later pass.
func TestFailedSpawnWithAnEndRepairsOnlyAnOpenRecord_hk11681(t *testing.T) {
	t.Run("record ended", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		pane := f.refusedSpawn("j", "42")
		f.record("j", "job.revoked", map[string]any{})
		f.store.records["j"]["state"], f.store.records["j"]["end_reason"] = "lost", "revoked by its owner"
		mark := f.mark()
		f.passAt("j", 25*time.Hour)
		if got := f.closed(); !slices.Equal(got, []string{pane}) || f.puts("j", mark) != 0 || f.reaped("j") == nil {
			t.Fatalf("closed %v, puts %d, reaped %v", got, f.puts("j", mark), f.reaped("j"))
		}
		wantPools(t, f.a, "j")
	})
	t.Run("write fails", func(t *testing.T) {
		f := newFailedSpawnFixture(t)
		f.refusedSpawn("j", "42")
		f.record("j", "job.revoked", map[string]any{})
		f.store.putErr = errors.New("hk down")
		f.passAt("j", 25*time.Hour)
		if f.reaped("j") != nil || !f.infoHas("failed spawn kept", "job=j", "reason=hk_write_failed") {
			t.Fatalf("reaped %v, info %q", f.reaped("j"), f.info)
		}
		wantPools(t, f.a, "j", "example")
		f.store.putErr = nil
		f.passAt("j", 25*time.Hour)
		if rec := f.store.record(t, "j"); str(rec, "state") != "lost" || f.reaped("j") == nil {
			t.Fatalf("record %v, reaped %v", rec, f.reaped("j"))
		}
		wantPools(t, f.a, "j")
	})
}

// openedOnly is a launch revoked, handed off or lost before job.spawned that
// wrote no cleanup record: the pane and label are job.pane_opened's (or
// job.brief_submitting's), the label else the claim's.
func TestFailedSpawnEndedWithNoCleanupRecord_hk11681(t *testing.T) {
	seed := func(t *testing.T, kind string, payload map[string]any) *failedSpawnFixture {
		f := newFailedSpawnFixture(t)
		f.claimFor("j", "42")
		f.record("j", kind, payload)
		f.agentOn("p-j", "agent-j", "idle")
		return f
	}
	for name, opened := range map[string]struct {
		kind    string
		payload map[string]any
	}{
		"job.pane_opened":      {eventPaneOpened, map[string]any{"pane_id": "p-j", "tab_id": "t-p-j", "label": "agent-j"}},
		"job.brief_submitting": {eventBriefSubmitting, map[string]any{"pane_id": "p-j", "tab_id": "t-p-j"}},
	} {
		t.Run(name, func(t *testing.T) {
			for _, end := range []struct{ kind, reason string }{{"job.revoked", "job_revoked"}, {"job.handed_off", "job_handed_off"}, {"job.lost", "job_lost"}} {
				t.Run(end.kind, func(t *testing.T) {
					f := seed(t, opened.kind, opened.payload)
					f.record("j", end.kind, map[string]any{})
					before := f.kinds("j")
					f.passAt("j", 25*time.Hour)
					f.wantSweptEnd("j", "p-j", "lost", end.reason, end.reason, before)
					f.wantNothingTwice("j")
				})
			}
			// The same ledger with no end may still be starting.
			t.Run("no end", func(t *testing.T) {
				f := seed(t, opened.kind, opened.payload)
				f.passAt("j", 25*time.Hour)
				f.wantKeptEnded("j")
				if f.infoHas("failed spawn") {
					t.Fatalf("judged: %q", f.info)
				}
			})
			// Nor does a completion without a cleanup record.
			t.Run("completed", func(t *testing.T) {
				f := seed(t, opened.kind, opened.payload)
				f.record("j", "job.completed", map[string]any{})
				f.tasks["42"] = "merged"
				f.passAt("j", 25*time.Hour)
				f.wantKeptEnded("j")
			})
		})
	}
}

// With no record that names a pane, the table's "no pane_id recorded" rows
// decide: the job ends without a close, unless the label is still carried.
func TestFailedSpawnRevokedWithNoPaneRecorded_hk11681(t *testing.T) {
	for _, carried := range []bool{false, true} {
		t.Run(map[bool]string{false: "label not carried", true: "label carried"}[carried], func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.claimFor("j", "42")
			f.record("j", "job.revoked", map[string]any{})
			if carried {
				f.agentOn("p-9", "agent-j", "idle")
			}
			f.passAt("j", 25*time.Hour)
			if got := f.closed(); len(got) != 0 {
				t.Fatalf("closed %v", got)
			}
			if carried {
				f.wantKeptEnded("j")
				return
			}
			rec := f.store.record(t, "j")
			if str(rec, "state") != "lost" || str(rec, "end_reason") != "job_revoked" || str(f.reaped("j"), "reason") != "job_revoked" || len(f.lost("j")) != 0 {
				t.Fatalf("record %v, reaped %v, lost %v", rec, f.reaped("j"), f.lost("j"))
			}
			wantPools(t, f.a, "j")
		})
	}
}

// The task is asked again after the screen save and the settle: its binding can
// come back to the worker meanwhile.
func TestFailedSpawnCompletedAsksTheTaskAgainBeforeTheClose_hk11681(t *testing.T) {
	for name, change := range map[string]func(f *failedSpawnFixture){
		"bound to this job": func(f *failedSpawnFixture) { f.bind("j") },
		"unreadable":        func(f *failedSpawnFixture) { f.taskErr = errors.New("hk down") },
	} {
		t.Run(name, func(t *testing.T) {
			f := newFailedSpawnFixture(t)
			f.refusedSpawn("j", "42")
			f.record("j", "job.completed", map[string]any{})
			f.bind("other")
			f.a.Sleep = func(context.Context, time.Duration) error {
				change(f)
				return nil
			}
			f.passAt("j", 25*time.Hour)
			f.wantKeptEnded("j")
		})
	}
}

// A job.lost that names no reason does not take an older one's.
func TestFailedSpawnRecordTakesOnlyTheNewestLossReason_hk11681(t *testing.T) {
	f := newFailedSpawnFixture(t)
	pane := f.refusedSpawn("j", "42")
	f.record("j", "job.lost", map[string]any{"reason": "quota_stop"})
	f.record("j", "job.reprompted", map[string]any{})
	f.record("j", "job.lost", map[string]any{})
	before := f.kinds("j")
	f.passAt("j", 25*time.Hour)
	f.wantSweptEnd("j", pane, "lost", "job_lost", "job_lost", before)
}
