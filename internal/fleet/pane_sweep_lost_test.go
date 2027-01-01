package fleet

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/jobowner"
)

func lostCloseFixture(t *testing.T) *paneSweepFixture {
	t.Helper()
	f := newPaneSweepFixture(t)
	pane := f.job("j", "implementer", "42", map[string]any{"cwd": "/work/topic"})
	if err := jobowner.Assign(f.a.Jobs, "j", 7); err != nil {
		t.Fatal(err)
	}
	f.tasks["42"] = "open"
	f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		return TaskStatus{State: f.tasks["42"], JobID: "j"}, f.taskErr
	}
	putEventAt(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), f.now)
	in := HubCloseIntent{RequestID: "req", Attempt: viewLedger(mustLoadJob(t, f.a, "j").Events).Attempt, Pane: pane, Label: f.names[pane], EndReason: "quota_stop"}
	if err := f.a.recordHubCloseIntent(t.Context(), "j", in); err != nil {
		t.Fatal(err)
	}
	putEvent(t, f.a, "j", hubCloseCancelKind, map[string]any{"request_id": in.RequestID})
	return f
}

func TestPaneSweepLostClose(t *testing.T) {
	f := lostCloseFixture(t)
	f.at(0)
	f.at(61)
	f.at(62)
	if !slices.Equal(f.closed(), []string{"p-j"}) || sweepFinalLosses(t, f, "j") != 1 || str(f.reaped("j"), "reason") != "job_lost" {
		t.Fatalf("closed %v reap %v warnings %s", f.closed(), f.reaped("j"), f.warnings())
	}
	got := f.ownerNotices()
	if len(got) != 1 {
		t.Fatalf("want one lost close, got %v", got)
	}
	for flag, want := range map[string]string{"--kind": "lane.event", "--type": "blocked", "--lane": "owner", "--event-id": "lost-close-j-7"} {
		if emitArg(got[0], flag) != want {
			t.Fatalf("%s want %s in %v", flag, want, got)
		}
	}
	host, _ := os.Hostname()
	body := emitArg(got[0], "--text")
	for _, field := range []string{"job j", "task 42", host, "quota_stop", "/work/topic", "kept", PaneScreenDocKey("j"), "no successor", "still open under", "pushed branch", "--parent-job j"} {
		if !strings.Contains(body, field) {
			t.Errorf("missing %q in %q", field, body)
		}
	}
}

func TestPaneSweepLostCloseEligibility(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		role, reason, record   string
		status                 TaskStatus
		replaced, noTask, want bool
	}{
		{name: "no job named", want: true},
		{name: "ledger successor", replaced: true},
		{name: "handover", record: "quota_stop handed_over_to=next"},
		{name: "replacement", record: "quota_stop replaced_by=next"},
		{name: "ended", status: TaskStatus{State: "merged"}},
		{name: "canceled", status: TaskStatus{Category: taskCategoryCanceled}},
		{name: "another job", status: TaskStatus{JobID: "next"}},
		{name: "reviewer", role: "reviewer"},
		{name: "consult", role: "consult"},
		{name: "no task", noTask: true},
		{name: "completed", reason: "job_completed"},
		{name: "revoked", reason: "job_revoked"},
		{name: "handed off", reason: "job_handed_off"},
		{name: "replaced", reason: "job_replaced"},
		{name: "rebound", reason: paneSweepTaskRebound},
		{name: "silent", reason: paneSweepSilentReason},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newPaneSweepFixture(t)
			task := "42"
			if tc.noTask {
				task = ""
			}
			pane := f.job("j", "implementer", task, map[string]any{"role": tc.role})
			putEvent(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane))
			if tc.replaced {
				putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "next"})
			}
			if tc.record != "" {
				f.store.records["j"]["state"] = "lost"
				f.store.records["j"]["end_reason"] = tc.record
			}
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) { return tc.status, nil }
			j := mustLoadJob(t, f.a, "j")
			end := paneSweepJobEnd(j, "")
			if tc.reason != "" {
				end.reason = tc.reason
			}
			f.sweeper.reapSweptPaneHeld(t.Context(), f.a, j, j, task, end, jobSession{}, false, f.now)
			if f.reaped("j") == nil {
				t.Fatalf("missing reap: %s", f.warnings())
			}
			var blocked int
			for _, args := range f.ownerNotices() {
				if emitArg(args, "--type") == "blocked" {
					blocked++
				}
			}
			if blocked > 1 || (blocked == 1) != tc.want {
				t.Fatalf("blocked notices %d, want notice %v: %v", blocked, tc.want, f.ownerNotices())
			}
		})
	}
}

func TestPaneSweepLostCloseReadFailure(t *testing.T) {
	f := lostCloseFixture(t)
	f.taskErr = errors.New("unavailable")
	f.shut["p-j"] = true
	f.endedSweep(61, time.Hour)
	got := f.ownerNotices()
	if len(got) != 1 || !strings.Contains(emitArg(got[0], "--text"), "could not be read") {
		t.Fatalf("notices %v, reap %v", got, f.reaped("j"))
	}
}

func TestPaneSweepLostCloseSendFailure(t *testing.T) {
	f := lostCloseFixture(t)
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "panewire" && emitArg(c.Args, "--type") == "blocked" {
			return Result{Code: 1, Err: "offline"}
		}
		return base(c)
	}
	f.at(0)
	f.at(61)
	f.at(62)
	if !slices.Equal(f.closed(), []string{"p-j"}) || sweepFinalLosses(t, f, "j") != 1 || str(f.reaped("j"), "reason") != "job_lost" || strings.Count(f.warnings(), "lost close notice not sent") != 1 {
		t.Fatalf("closed %v reap %v warnings %s", f.closed(), f.reaped("j"), f.warnings())
	}
}

func TestPaneSweepLostCloseRetry(t *testing.T) {
	f := lostCloseFixture(t)
	f.at(0)
	f.at(61)
	// Model a stop after emit but before the reap reached disk.
	for _, ev := range mustLoadJob(t, f.a, "j").Events {
		if ev.Kind == "job.reaped" {
			if err := os.Remove(filepath.Join(f.a.Jobs, "j", "events", ev.name)); err != nil {
				t.Fatal(err)
			}
		}
	}
	base := f.runner.Do
	f.runner.Do = func(c Command) Result {
		if c.Name == "panewire" && emitArg(c.Args, "--type") == "blocked" {
			return Result{Code: 1, Err: "emit: duplicate event_id"}
		}
		return base(c)
	}
	f.endedSweep(123, time.Hour)
	got := f.ownerNotices()
	if len(got) != 2 || emitArg(got[0], "--event-id") != "lost-close-j-7" || emitArg(got[1], "--event-id") != "lost-close-j-7" || strings.Contains(f.warnings(), "lost close notice not sent") || f.reaped("j") == nil {
		t.Fatalf("notices %v warnings %s", got, f.warnings())
	}
}

func TestPaneSweepLostCloseSharedSuccessor(t *testing.T) {
	for _, tc := range []struct {
		name, state, endReason string
	}{
		{"confirmed handover then timeout", "lost", "quota_stop handed_over_to=next"},
		{"completed at settlement", "completed", ""},
		{"unverified shared job", "lost", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := lostCloseFixture(t)
			// Leave only the mark and settlement reads before the notice.
			f.sweeper.settledFailures = map[string]bool{"j": true}
			rec := f.store.records["j"]
			rec["state"], rec["end_reason"] = tc.state, tc.endReason
			gets := 0
			f.a.JobStore = revokingJobStore{JobStore: f.store, onGet: func() error {
				gets++
				if gets > 2 {
					return context.DeadlineExceeded
				}
				return nil
			}}
			j := mustLoadJob(t, f.a, "j")
			f.sweeper.reapSweptPaneHeld(t.Context(), f.a, j, j, j.Task, paneSweepJobEnd(j, ""), jobSession{}, false, f.now)
			if gets < 2 || f.reaped("j") == nil || len(f.ownerNotices()) != 0 {
				t.Fatalf("gets %d reap %v notices %v", gets, f.reaped("j"), f.ownerNotices())
			}
			if (tc.endReason != "" || tc.state == "completed") && (gets != 2 || sweepFinalLosses(t, f, "j") != 0) {
				t.Fatalf("settled job should need no further lookup: gets %d", gets)
			}
		})
	}
}

func TestPaneSweepLostCloseRecoveredScreen(t *testing.T) {
	f := lostCloseFixture(t)
	// Stop the reap at settlement, after the close and its durable intent.
	f.onPaneRead(func() { f.store.getErr = context.DeadlineExceeded })
	f.at(0)
	f.at(61)
	if len(f.closed()) != 1 || f.reaped("j") != nil || len(f.ownerNotices()) != 0 {
		t.Fatalf("closed %v reap %v notices %v", f.closed(), f.reaped("j"), f.ownerNotices())
	}
	f.store.getErr = nil
	f.restart()
	f.endedSweep(123, time.Hour)
	got := f.ownerNotices()
	if len(got) != 1 || !strings.Contains(emitArg(got[0], "--text"), PaneScreenDocKey("j")) {
		t.Fatalf("recovered notice %v warnings %s", got, f.warnings())
	}
}

func TestPaneSweepLostCloseJobCheckout(t *testing.T) {
	f := newPaneSweepFixture(t)
	g := newSweepGitFake(t)
	f.withGit(g)
	cwd := g.worktree(t, "j-checkout")
	pane := f.job("j", "implementer", "42", map[string]any{"cwd": cwd})
	f.tasks["42"] = "open"
	putEventAt(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane), f.now)
	f.at(0)
	f.at(61)
	got := f.ownerNotices()
	patch := filepath.Join(f.a.Jobs, "j", AbandonedWorktreeFile)
	if _, err := os.Stat(patch); err != nil {
		t.Fatalf("checkout cleanup did not save the advertised patch: %v", err)
	}
	if len(got) != 1 {
		t.Fatalf("notices %v, warnings %s", got, f.warnings())
	}
	body := emitArg(got[0], "--text")
	if strings.Contains(body, "worktree (kept)") || !strings.Contains(body, "last working directory: "+cwd) || !strings.Contains(body, patch) {
		t.Fatalf("checkout notice %q", body)
	}
}

func TestPaneSweepLostCloseNewTerminalDuringScreenRead(t *testing.T) {
	for _, kind := range []string{"job.revoked", "job.completed"} {
		t.Run(kind, func(t *testing.T) {
			f := lostCloseFixture(t)
			f.onPaneRead(func() { putEvent(t, f.a, "j", kind, nil) })
			f.at(0)
			f.at(61)
			if j := mustLoadJob(t, f.a, "j"); j.Ended != kind || len(f.ownerNotices()) != 0 {
				t.Fatalf("end %s reaped %v notices %v", j.Ended, j.Reaped, f.ownerNotices())
			}
		})
	}
}

func TestPaneSweepLostCloseGrant(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state, node string
		epoch, want int
	}{
		{"current grant", "lost", "node-a", 7, 1},
		{"new node", "spawned", "node-b", 7, 0},
		{"new epoch on same node", "spawned", "node-a", 8, 0},
		{"completed after settlement", "completed", "node-a", 7, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := lostCloseFixture(t)
			f.a.JobOwnerNode = "node-a"
			f.sweeper.settledFailures = map[string]bool{"j": true}
			rec := f.store.records["j"]
			rec["state"] = "lost"
			gets := 0
			f.a.JobStore = revokingJobStore{JobStore: f.store, onGet: func() error {
				gets++
				// Change the shared record after settlement, before emit.
				if gets == 3 {
					rec["state"] = tc.state
					rec["owner_node"], rec["owner_epoch"] = tc.node, tc.epoch
				}
				return nil
			}}
			j := mustLoadJob(t, f.a, "j")
			f.sweeper.reapSweptPaneHeld(t.Context(), f.a, j, j, j.Task, paneSweepJobEnd(j, ""), jobSession{}, false, f.now)
			if gets != 3 || f.reaped("j") == nil || len(f.ownerNotices()) != tc.want {
				t.Fatalf("reap %v notices %v warnings %s", f.reaped("j"), f.ownerNotices(), f.warnings())
			}
		})
	}
}

func TestPaneSweepLostCloseRecoveredReason(t *testing.T) {
	f := lostCloseFixture(t)
	j := mustLoadJob(t, f.a, "j")
	f.shut[j.Pane] = true
	if err := f.a.recordPaneSweepEndIntent(t.Context(), j, paneSweepJobEnd(j, "open")); err != nil {
		t.Fatal(err)
	}
	if err := f.a.recordPaneSweepFinalLoss(t.Context(), j); err != nil {
		t.Fatal(err)
	}
	f.restart()
	f.endedSweep(123, time.Hour)
	got := f.ownerNotices()
	if len(got) != 1 || !strings.Contains(emitArg(got[0], "--text"), "quota_stop") || strings.Contains(emitArg(got[0], "--text"), paneSweepFinalLossReason) {
		t.Fatalf("first recovered notice %v", got)
	}
}
