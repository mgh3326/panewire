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

// lostCloseFixture is a lost implementer with an open task whose pane the next
// due pass closes. seed runs before the job's events, so a ledger claim it
// writes does not revive the lost job.
func lostCloseFixture(t *testing.T, seed ...func(*paneSweepFixture)) *paneSweepFixture {
	t.Helper()
	f := newPaneSweepFixture(t)
	for _, before := range seed {
		before(f)
	}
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
		unknown                bool
	}{
		{name: "confirmed handover then timeout", state: "lost", endReason: "quota_stop handed_over_to=next"},
		{name: "completed at settlement", state: "completed"},
		{name: "unverified shared job", state: "lost", unknown: true},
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
			if gets < 2 || (f.reaped("j") == nil) != tc.unknown || len(f.ownerNotices()) != 0 {
				t.Fatalf("gets %d reap %v notices %v", gets, f.reaped("j"), f.ownerNotices())
			}
			if tc.unknown {
				if strings.Count(f.warnings(), "\n") != 1 || !strings.Contains(f.warnings(), "not judged") {
					t.Fatalf("want one warning, got %q", f.warnings())
				}
				f.a.JobStore = f.store
				f.shut[j.Pane] = true
				f.endedSweep(123, time.Hour)
				got := f.ownerNotices()
				if f.reaped("j") == nil || len(got) != 1 || !strings.Contains(emitArg(got[0], "--text"), "quota_stop") {
					t.Fatalf("reap %v notices %v warnings %s", f.reaped("j"), got, f.warnings())
				}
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

// lostCloseFaults make the notice's facts unreadable until mended.
var lostCloseFaults = []struct {
	name  string
	apply func(*testing.T, *paneSweepFixture) (mend func())
}{
	{"shared job unreadable", func(_ *testing.T, f *paneSweepFixture) func() {
		f.a.JobStore = revokingJobStore{JobStore: f.store, onGet: func() error { return context.DeadlineExceeded }}
		return func() { f.a.JobStore = f.store }
	}},
	{"invalid owner fields", func(_ *testing.T, f *paneSweepFixture) func() {
		rec := f.store.records["j"]
		rec["owner_node"] = "node-a"
		return func() { delete(rec, "owner_node") }
	}},
	{"unreadable ledger", func(t *testing.T, f *paneSweepFixture) func() {
		path := filepath.Join(f.a.Jobs, "j", "events", "99999-job.note.json")
		if err := os.WriteFile(path, []byte("{"), 0600); err != nil {
			t.Fatal(err)
		}
		return func() {
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
		}
	}},
}

// A shared job or ledger the sweep cannot read leaves the close unjudged: no
// notice, no job.reaped, the quota lease and the lane kept, and a later pass
// that can read them tells the owner once.
func TestPaneSweepLostCloseUnknown(t *testing.T) {
	for _, fault := range lostCloseFaults {
		for _, recorded := range []bool{false, true} {
			name := fault.name
			if recorded {
				name += " after the final loss"
			}
			t.Run(name, func(t *testing.T) {
				f := lostCloseFixture(t, func(f *paneSweepFixture) { seedLedgerQuota(t, f.a, "j", 7) })
				putEvent(t, f.a, "j", "job.lane_registered", map[string]any{"hub_lane": "lane-j", "hub_lane_machine": f.a.machine(), "pane_id": "p-j"})
				if recorded {
					// A sweep that stopped after the final loss: the pane is
					// gone, and the end intent, the hk state and the final
					// loss were written in that order.
					j := mustLoadJob(t, f.a, "j")
					end := paneSweepJobEnd(j, "")
					end.screenAt = PaneScreenDocKey("j")
					if err := f.a.recordPaneSweepEndIntent(t.Context(), j, end); err != nil {
						t.Fatal(err)
					}
					f.store.records["j"]["state"] = "lost"
					if err := f.a.recordPaneSweepFinalLoss(t.Context(), j); err != nil {
						t.Fatal(err)
					}
					f.shut["p-j"] = true
				}
				// The fault starts at the task read that follows the close.
				var mend func()
				read := f.sweeper.TaskState
				f.sweeper.TaskState = func(ctx context.Context, task string) (TaskStatus, error) {
					if mend == nil && f.shut["p-j"] {
						mend = fault.apply(t, f)
					}
					return read(ctx, task)
				}
				laneRemovals := func() (n int) {
					for _, c := range f.runner.Calls {
						if c.Name == "panewire" && strings.HasPrefix(strings.Join(c.Args, " "), "lanes rm lane-j ") {
							n++
						}
					}
					return n
				}
				pools := func() int {
					got, err := f.a.ledger().QuotaPools(t.Context(), "j")
					if err != nil {
						t.Fatal(err)
					}
					return len(got)
				}
				reaps := func() (n int) {
					// Not f.reaped: the ledger may be unreadable here.
					files, err := filepath.Glob(filepath.Join(f.a.Jobs, "j", "events", "*job.reaped*"))
					if err != nil {
						t.Fatal(err)
					}
					return len(files)
				}
				held := func() {
					t.Helper()
					if mend == nil || reaps() != 0 || len(f.ownerNotices()) != 0 || pools() != 1 || laneRemovals() != 0 {
						t.Fatalf("fault %v reaps %d pools %d lane removals %d notices %v warnings %s",
							mend != nil, reaps(), pools(), laneRemovals(), f.ownerNotices(), f.warnings())
					}
				}

				if recorded {
					j := mustLoadJob(t, f.a, "j")
					end, ok := paneSweepEndIntent(j)
					if !ok {
						t.Fatal("no end intent")
					}
					f.sweeper.reapSweptPaneHeld(t.Context(), f.a, j, j, j.Task, end, jobSession{}, false, f.now)
				} else {
					f.at(0)
					f.at(61)
				}
				held()
				// The store's once-per-process fencing note is not about this close.
				warned := slices.DeleteFunc(strings.Split(strings.TrimSpace(f.warnings()), "\n"), func(line string) bool {
					return strings.Contains(line, "job owner fencing unavailable")
				})
				if (!recorded && !slices.Equal(f.closed(), []string{"p-j"})) || len(warned) != 1 || !strings.Contains(warned[0], "not judged") {
					t.Fatalf("closed %v warnings %q", f.closed(), f.warnings())
				}
				f.endedSweep(123, time.Hour)
				held()

				mend()
				f.restart()
				f.endedSweep(185, time.Hour)
				f.endedSweep(247, time.Hour)
				got := f.ownerNotices()
				if len(got) != 1 || emitArg(got[0], "--event-id") != "lost-close-j-7" {
					t.Fatalf("notices %v warnings %s", got, f.warnings())
				}
				body := emitArg(got[0], "--text")
				if !strings.Contains(body, PaneScreenDocKey("j")) || !strings.Contains(body, "quota_stop") || strings.Contains(body, paneSweepFinalLossReason) {
					t.Fatalf("notice %q", body)
				}
				if reaps() != 1 || pools() != 0 || laneRemovals() != 1 || sweepFinalLosses(t, f, "j") != 1 {
					t.Fatalf("reaps %d pools %d lane removals %d warnings %s", reaps(), pools(), laneRemovals(), f.warnings())
				}
			})
		}
	}
}

// What is recorded while the task read runs outranks that read's failure, and
// a "no" from the ledger outranks a shared job that cannot be read.
func TestPaneSweepLostCloseRecordedDuringTaskRead(t *testing.T) {
	replaced := func(t *testing.T, f *paneSweepFixture) {
		putEvent(t, f.a, "j", "job.replaced", map[string]any{"replaced_by": "next"})
	}
	completed := func(t *testing.T, f *paneSweepFixture) { putEvent(t, f.a, "j", "job.completed", nil) }
	newEpoch := func(t *testing.T, f *paneSweepFixture) {
		if err := jobowner.Assign(f.a.Jobs, "j", 8); err != nil {
			t.Fatal(err)
		}
	}
	handedOver := func(_ *testing.T, f *paneSweepFixture) {
		f.store.records["j"]["end_reason"] = "handed_over_to=next"
	}
	for _, tc := range []struct {
		name   string
		record func(*testing.T, *paneSweepFixture)
		outage bool
	}{
		{"replaced", replaced, false},
		{"completed", completed, false},
		{"handed over", handedOver, false},
		{"new owner epoch", newEpoch, false},
		{"replaced with the shared job unreadable", replaced, true},
		{"completed with the shared job unreadable", completed, true},
		{"new owner epoch with the shared job unreadable", newEpoch, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := lostCloseFixture(t)
			recorded := false
			f.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
				if !f.shut["p-j"] {
					return TaskStatus{State: "open", JobID: "j"}, nil
				}
				recorded = true
				tc.record(t, f)
				if tc.outage {
					f.a.JobStore = revokingJobStore{JobStore: f.store, onGet: func() error { return context.DeadlineExceeded }}
				}
				return TaskStatus{}, errors.New("unavailable")
			}
			f.at(0)
			f.at(61)
			var blocked int
			for _, args := range f.ownerNotices() {
				if emitArg(args, "--type") == "blocked" {
					blocked++
				}
			}
			if !recorded || blocked != 0 || f.reaped("j") == nil {
				t.Fatalf("recorded %v reap %v notices %v warnings %s", recorded, f.reaped("j"), f.ownerNotices(), f.warnings())
			}
		})
	}
}

// emit keeps a long lane.event whole, so the notice does not cut it: a long
// checkout path and the patch path both arrive as they are on disk.
func TestPaneSweepLostCloseLongCheckoutPath(t *testing.T) {
	f := newPaneSweepFixture(t)
	cwd := "/work/two  spaces/" + strings.Repeat("directory/", 188) + checkoutWorktreeName("j")
	pane := f.job("j", "implementer", "42", map[string]any{"cwd": cwd})
	f.tasks["42"] = "open"
	putEvent(t, f.a, "j", "job.lost", sweepQuotaStopPayload(pane))
	j := mustLoadJob(t, f.a, "j")
	f.sweeper.reapSweptPaneHeld(t.Context(), f.a, j, j, j.Task, paneSweepJobEnd(j, ""), jobSession{}, false, f.now)
	got := f.ownerNotices()
	if len(got) != 1 {
		t.Fatalf("notices %v warnings %s", got, f.warnings())
	}
	body := emitArg(got[0], "--text")
	patch := filepath.Join(f.a.Jobs, "j", AbandonedWorktreeFile)
	if len(cwd) < 1900 || !strings.Contains(body, "last working directory: "+cwd+";") || !strings.HasSuffix(body, patch) {
		t.Fatalf("checkout path of %d bytes, notice of %d bytes: %q", len(cwd), len(body), body)
	}
}

// herdr gives a closed pane's id out again. The owed reap of an unjudged close
// does not wait for that id to be free, and closes nothing under it.
func TestPaneSweepLostCloseUnknownReusedPane(t *testing.T) {
	for _, occupant := range []string{"another agent", "a shell"} {
		for _, fault := range lostCloseFaults {
			t.Run(fault.name+", then "+occupant, func(t *testing.T) {
				f := lostCloseFixture(t, func(f *paneSweepFixture) { seedLedgerQuota(t, f.a, "j", 7) })
				var mend func()
				read := f.sweeper.TaskState
				f.sweeper.TaskState = func(ctx context.Context, task string) (TaskStatus, error) {
					if mend == nil && f.shut["p-j"] {
						mend = fault.apply(t, f)
					}
					return read(ctx, task)
				}
				f.at(0)
				f.at(61)
				if mend == nil || len(f.ownerNotices()) != 0 {
					t.Fatalf("fault %v notices %v", mend != nil, f.ownerNotices())
				}

				f.shut["p-j"] = false
				f.names["p-j"], f.sessions["p-j"] = "someone-else", `{"kind":"id","value":"other"}`
				if occupant == "a shell" {
					base := f.runner.Do
					f.runner.Do = func(c Command) Result {
						if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
							return Result{Out: `{"result":{"agents":[]}}`}
						}
						return base(c)
					}
				}
				f.endedSweep(123, time.Hour)
				if len(f.ownerNotices()) != 0 {
					t.Fatalf("told while unreadable: %v", f.ownerNotices())
				}
				mend()
				f.restart()
				f.endedSweep(185, time.Hour)
				f.endedSweep(247, time.Hour)

				got := f.ownerNotices()
				if len(got) != 1 || emitArg(got[0], "--event-id") != "lost-close-j-7" || !strings.Contains(emitArg(got[0], "--text"), "quota_stop") {
					t.Fatalf("notices %v reap %v warnings %s", got, f.reaped("j"), f.warnings())
				}
				pools, err := f.a.ledger().QuotaPools(t.Context(), "j")
				if err != nil {
					t.Fatal(err)
				}
				if f.reaped("j") == nil || len(pools) != 0 || !slices.Equal(f.closed(), []string{"p-j"}) {
					t.Fatalf("reap %v pools %v closed %v", f.reaped("j"), pools, f.closed())
				}
			})
		}
	}
}
