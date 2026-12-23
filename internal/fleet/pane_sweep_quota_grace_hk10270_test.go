package fleet

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func sweepQuotaPassAt(t *testing.T, f *paneSweepFixture, at time.Time) {
	t.Helper()
	f.now = at
	if err := f.sweeper.Pass(t.Context(), f.a); err != nil {
		t.Fatal(err)
	}
}

func sweepQuotaStopPayload(pane string) map[string]any {
	return map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "pool-a"}
}

func sweepFinalLosses(t *testing.T, f *paneSweepFixture, job string) int {
	t.Helper()
	events, err := f.a.events(job)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	for _, ev := range events {
		if ev.Kind == "job.lost" && payloadBool(ev.Payload, "final") {
			count++
		}
	}
	return count
}

func putEventWithUnreadableTime(t *testing.T, a *App, job, kind string, payload map[string]any, mtime time.Time) {
	t.Helper()
	dir := filepath.Join(a.Jobs, job, "events")
	files, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	name := fmt.Sprintf("%05d-%s.json", len(files)+1, kind)
	body, err := json.Marshal(map[string]any{"kind": kind, "payload": payload, "created_at": "not a time"})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

// An implementer that waited out a quota reset keeps one full sweep grace
// after the hand-over announcement: idle time before the announcement does not
// count against it (hk 10270).
func TestPaneSweepQuotaStopRestartsAnImplementersIdleGrace_hk10270(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42")
	start := f.now
	sweepQuotaPassAt(t, f, start)

	announced := start.Add(35 * time.Minute)
	putEventAt(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), announced)
	sweepQuotaPassAt(t, f, announced.Add(20*time.Second))
	if got := f.closed(); len(got) != 0 {
		t.Fatalf("pane closed 20s after the quota-stop announcement: %v", got)
	}
	if f.reaped("j") != nil {
		t.Fatal("the quota-stopped job was reaped inside its post-announcement grace")
	}
	if got := sweepFinalLosses(t, f, "j"); got != 0 {
		t.Fatalf("final job.lost records inside the grace = %d, want 0", got)
	}
	if !f.infoHas("task pane kept", "job=j", "reason=grace", "idle_seconds=20") {
		t.Fatalf("info lines = %q", f.info)
	}

	sweepQuotaPassAt(t, f, announced.Add(f.sweeper.Grace+time.Second))
	if got := f.closed(); len(got) != 1 || got[0] != pane {
		t.Fatalf("closed = %v after one full grace, want %s", got, pane)
	}
	if f.reaped("j") == nil {
		t.Fatal("the swept quota-stopped job was not reaped")
	}
}

// A successor owns the task as soon as job.replaced stands, so even an
// announced quota stop closes on the first pass that finds the pane not working.
func TestPaneSweepQuotaStopReplacedClosesOnTheFirstIdlePass_hk10270(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42")
	start := f.now
	sweepQuotaPassAt(t, f, start)

	announced := start.Add(35 * time.Minute)
	putEventAt(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), announced)
	putEventAt(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "succ-j", "task_id": "42"}, announced.Add(time.Second))
	sweepQuotaPassAt(t, f, announced.Add(20*time.Second))
	if got := f.closed(); len(got) != 1 || got[0] != pane {
		t.Fatalf("closed = %v, want the replaced pane %s on the first idle pass", got, pane)
	}
	if f.reaped("j") == nil {
		t.Fatal("the replaced job was not reaped")
	}
}

// Every end other than an implementer's own announced quota stop keeps the
// base rule: idle time before the end counts toward the grace. A task-derived
// end stays task-derived even when the implementer's record also announces a
// quota stop.
func TestPaneSweepUnchangedEndsKeepTheBaseIdleGrace_hk10270(t *testing.T) {
	for _, tc := range []struct {
		name       string
		role, task string
		endKind    string
		endPayload func(pane string) map[string]any
		taskEnded  bool
	}{
		{name: "revoked implementer", role: "implementer", task: "42", endKind: "job.revoked", endPayload: func(string) map[string]any { return map[string]any{} }},
		{name: "completed reviewer", role: "reviewer", endKind: "job.completed", endPayload: func(string) map[string]any { return map[string]any{} }},
		{name: "lost consult", role: "consult", endKind: "job.lost", endPayload: func(pane string) map[string]any {
			return map[string]any{"pane_id": pane, "reason": "host_gone"}
		}},
		{name: "implementer task ended", role: "implementer", task: "42", taskEnded: true},
		{name: "implementer task ended after quota stop", role: "implementer", task: "42", endKind: "job.lost", endPayload: sweepQuotaStopPayload, taskEnded: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			pane := f.job("j", tc.role, tc.task)
			start := f.now
			// A first end admits every role to the sweep, so this pass records the
			// pane's idle sighting; the reprompt below is never seen live before the
			// final end, so that sighting still stands when the pass judges it.
			putEventAt(t, f.a, "j", "job.revoked", map[string]any{}, start)
			sweepQuotaPassAt(t, f, start)

			ended := start.Add(35 * time.Minute)
			if tc.taskEnded {
				f.tasks[tc.task] = "merged"
			}
			putEventAt(t, f.a, "j", "job.reprompted", map[string]any{"pane_id": pane, "reason": "test_revive"}, ended.Add(-time.Nanosecond))
			if tc.endKind != "" {
				putEventAt(t, f.a, "j", tc.endKind, tc.endPayload(pane), ended)
			}
			sweepQuotaPassAt(t, f, ended.Add(20*time.Second))
			if got := f.closed(); len(got) != 1 || got[0] != pane {
				t.Fatalf("closed = %v, want %s on the base idle grace; info = %q", got, pane, f.info)
			}
			if f.reaped("j") == nil {
				t.Fatal("the ended job was not reaped")
			}
		})
	}
}

// The post-announcement grace is only the early close: the deadline from the
// job's end still closes the pane when the configured grace is longer.
func TestPaneSweepQuotaStopDeadlineBeatsALongerGrace_hk10270(t *testing.T) {
	f := newPaneSweepFixture(t)
	f.sweeper.Grace = 2 * time.Hour
	pane := f.job("j", "implementer", "42")
	start := f.now
	sweepQuotaPassAt(t, f, start)

	announced := start.Add(35 * time.Minute)
	putEventAt(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), announced)
	sweepQuotaPassAt(t, f, announced.Add(paneSweepOwnerAge+time.Second))
	if got := f.closed(); len(got) != 1 || got[0] != pane {
		t.Fatalf("closed = %v past the deadline, want %s", got, pane)
	}
	if f.reaped("j") == nil {
		t.Fatal("the deadline-close job was not reaped")
	}
}

// A quota-stop event whose own timestamp cannot be read is now for the grace
// on every pass, so only the close deadline ends the pane.
func TestPaneSweepQuotaStopWithUnreadableEventTimeWaitsForTheDeadline_hk10270(t *testing.T) {
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42")
	start := f.now
	sweepQuotaPassAt(t, f, start)

	announced := start.Add(35 * time.Minute)
	putEventWithUnreadableTime(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), announced)
	sweepQuotaPassAt(t, f, announced.Add(f.sweeper.Grace+time.Second))
	if got := f.closed(); len(got) != 0 {
		t.Fatalf("pane with an unreadable quota-stop time closed after the nominal grace: %v", got)
	}
	if f.reaped("j") != nil {
		t.Fatal("the quota-stopped job was reaped before its deadline")
	}
	if !f.infoHas("task pane kept", "job=j", "reason=grace", "idle_seconds=0") {
		t.Fatalf("info lines = %q", f.info)
	}

	sweepQuotaPassAt(t, f, announced.Add(paneSweepOwnerAge+time.Second))
	if got := f.closed(); len(got) != 1 || got[0] != pane {
		t.Fatalf("closed = %v past the deadline, want %s", got, pane)
	}
	if f.reaped("j") == nil {
		t.Fatal("the deadline-close job was not reaped")
	}
}
