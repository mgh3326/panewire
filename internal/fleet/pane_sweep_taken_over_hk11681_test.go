package fleet

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
)

// An implementer whose task another job took over without a job.replaced
// (hk 11681, docs/pane-sweep.md "Task taken over").

type takenOver struct {
	*paneSweepFixture
	pane   string
	cwd    string
	bound  string
	unread bool
	// delivered is the newest delivery the journals show, zero for none.
	delivered time.Time
}

// newTakenOver is the real case: job j spawned, lost to a quota stop,
// re-prompted when the stop ended and idle since, while its task names job k.
func newTakenOver(t *testing.T, spawned map[string]any) *takenOver {
	t.Helper()
	r := &takenOver{paneSweepFixture: newPaneSweepFixture(t), bound: "k"}
	git := newSweepGitFake(t)
	r.withGit(git)
	r.cwd = git.worktree(t, "j")
	ctx := t.Context()
	if _, err := r.a.ledger().Claim(ctx, arbiter.Claim{Job: "j", Lane: "owner", T: "T1", Role: "implementer", TaskID: "42", AgentLabel: "agent-j"}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.a.ledger().RecordQuotaPool(ctx, arbiter.QuotaRun{Job: "j", Profile: "cmd-dsflash41", Gate: arbiter.Gate{Pool: "example"}, Epoch: 1}); err != nil {
		t.Fatal(err)
	}
	r.pane = "p-j"
	receipt := map[string]any{"pane_id": r.pane, "tab_id": "t-" + r.pane, "label": "agent-j", "cwd": r.cwd,
		"harness_session": map[string]any{"kind": "omp", "id": "sess-j"}}
	for key, value := range spawned {
		receipt[key] = value
	}
	putEvent(t, r.a, "j", "job.spawned", receipt)
	if err := r.store.Claim(ctx, "j", "42", "test-host"); err != nil {
		t.Fatal(err)
	}
	r.store.records["j"]["state"] = "spawned"
	r.status[r.pane], r.names[r.pane] = "idle", "agent-j"
	r.sessions[r.pane] = `{"value":"sess-j"}`
	r.cwds[r.pane] = r.cwd
	r.sweeper.TaskState = func(context.Context, string) (TaskStatus, error) {
		if r.unread {
			return TaskStatus{}, errors.New("hk down")
		}
		return TaskStatus{State: "developing", JobID: r.bound}, nil
	}
	r.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) {
		return r.delivered, !r.delivered.IsZero(), nil
	}
	return r
}

func (r *takenOver) resumed() {
	r.t.Helper()
	reset := r.now.Add(time.Hour).Format(time.RFC3339)
	putEvent(r.t, r.a, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "example", "reset_at": reset})
	putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{"reason": "quota_stop_resumed"})
}

func (r *takenOver) wantKept(reason string) {
	r.t.Helper()
	if got := r.closed(); len(got) != 0 || r.reaped("j") != nil || len(r.ownerNotices()) != 0 {
		r.t.Fatalf("closed %v, reaped %v, notices %q", got, r.reaped("j"), r.ownerNotices())
	}
	if rec := r.store.record(r.t, "j"); str(rec, "state") != "spawned" {
		r.t.Fatalf("hk record = %v", rec)
	}
	wantPools(r.t, r.a, "j", "example")
	if reason != "" && !r.infoHas("task pane kept", "job=j", "reason="+reason) {
		r.t.Fatalf("info lines = %q", r.info)
	}
}

func (r *takenOver) wantClosed() {
	r.t.Helper()
	if got := r.closed(); !slices.Equal(got, []string{r.pane}) {
		r.t.Fatalf("closed %v; %q", got, r.info)
	}
	if doc := r.hk.docs[PaneScreenDocKey("j")]; !strings.Contains(doc, "last screen of "+r.pane) {
		r.t.Fatalf("saved screen = %q", doc)
	}
	rec := r.store.record(r.t, "j")
	if str(rec, "state") != "lost" || str(rec, "end_reason") != paneSweepTaskRebound {
		r.t.Fatalf("hk record = %v", rec)
	}
	if reaped := r.reaped("j"); str(reaped, "reason") != paneSweepTaskRebound {
		r.t.Fatalf("job.reaped = %v", reaped)
	}
	wantPools(r.t, r.a, "j")
	r.wantWorktreeKept()
	notices := r.ownerNotices()
	if len(notices) != 1 {
		r.t.Fatalf("notices = %q, want one", notices)
	}
	text := emitArg(notices[0], "--text")
	if emitArg(notices[0], "--lane") != "owner" || emitArg(notices[0], "--type") != "info" ||
		emitArg(notices[0], "--event-id") != "rebound-close-j" ||
		!strings.HasPrefix(text, "[panewire] closed j (task taken over by k) on ") {
		r.t.Fatalf("notice = %q", notices[0])
	}
}

func (r *takenOver) wantWorktreeKept() {
	r.t.Helper()
	for _, c := range r.runner.Calls {
		if c.Name == "git" && slices.Contains(c.Args, "remove") {
			r.t.Fatalf("worktree removed: %v", c.Args)
		}
	}
	if !r.infoHas("task worktree kept", "job=j", "reason="+paneSweepTaskRebound) {
		r.t.Fatalf("info lines = %q", r.info)
	}
}

func (r *takenOver) wantNothingTwice() {
	r.t.Helper()
	events, err := r.a.events("j")
	if err != nil {
		r.t.Fatal(err)
	}
	r.store.mu.Lock()
	calls := len(r.store.calls)
	r.store.mu.Unlock()
	closed, notices := len(r.closed()), len(r.ownerNotices())
	r.at(120)
	r.restart()
	r.at(180)
	after, err := r.a.events("j")
	if err != nil {
		r.t.Fatal(err)
	}
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if len(after) != len(events) || len(r.closed()) != closed || len(r.ownerNotices()) != notices ||
		slices.Contains(r.store.calls[calls:], "put j") {
		r.t.Fatalf("a repeated pass acted again: events %d→%d, closed %v, notices %q, calls %v",
			len(events), len(after), r.closed(), r.ownerNotices(), r.store.calls[calls:])
	}
}

func TestPaneSweepClosesATakenOverImplementer_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	r.resumed()
	r.at(61)
	r.wantClosed()
	if !r.infoHas("task pane closed", "job=j", "reason="+paneSweepTaskRebound) {
		t.Fatalf("info lines = %q", r.info)
	}
	r.wantNothingTwice()
}

// A job.lost that does not close a pane is taken over the same way.
func TestPaneSweepClosesATakenOverLostImplementer_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	putEvent(t, r.a, "j", "job.lost", map[string]any{"reason": "decision_unanswered"})
	r.at(61)
	r.wantClosed()
	r.wantNothingTwice()
}

func TestPaneSweepKeepsAnImplementerNotTakenOver_hk11681(t *testing.T) {
	for _, tc := range []struct {
		name    string
		minute  int
		spawned map[string]any
		setup   func(r *takenOver)
		reason  string
	}{
		{name: "ancestor binding", minute: 61, setup: func(r *takenOver) {
			r.bound = "parent"
			r.store.records["j"]["parent_job"] = "parent"
		}},
		{name: "chain cannot be read", minute: 61, setup: func(r *takenOver) {
			r.store.records["j"]["parent_job"] = "unknown-parent"
		}, reason: "pr_state_unknown"},
		{name: "unread task", minute: 61, setup: func(r *takenOver) { r.unread = true }, reason: "task_read_failed"},
		{name: "empty binding", minute: 61, setup: func(r *takenOver) { r.bound = "" }},
		{name: "bound to itself", minute: 61, setup: func(r *takenOver) { r.bound = "j" }},
		{name: "working", minute: 61, setup: func(r *takenOver) { r.status[r.pane] = "working" }},
		{name: "blocked", minute: 61, setup: func(r *takenOver) { r.status[r.pane] = "blocked" }},
		{name: "open question", minute: 61, setup: func(r *takenOver) { r.askQuestion(r.pane, r.now.Add(time.Minute)) }},
		{name: "event 59 minutes old", minute: 59},
		{name: "delivery 59 minutes old", minute: 120, setup: func(r *takenOver) { r.delivered = r.now.Add(61 * time.Minute) }},
		{name: "no delivery journals", minute: 61, setup: func(r *takenOver) { r.sweeper.PaneDelivered = nil }},
		{name: "keep", minute: 61, spawned: map[string]any{"keep": true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newTakenOver(t, tc.spawned)
			r.resumed()
			if tc.setup != nil {
				tc.setup(r)
			}
			r.at(tc.minute)
			r.wantKept(tc.reason)
		})
	}
}

// A note of the node is no activity.
func TestPaneSweepTakenOverIgnoresTheStaleNoticeRecord_hk11681(t *testing.T) {
	for _, kind := range nodeNoteKinds {
		r := newTakenOver(t, nil)
		r.resumed()
		r.now = r.now.Add(time.Hour)
		putEvent(t, r.a, "j", kind, map[string]any{})
		r.at(61)
		r.wantClosed()
	}
}

// What changes between the decision and the close keeps the pane.
func TestPaneSweepTakenOverChecksAgainBeforeTheClose_hk11681(t *testing.T) {
	for name, change := range map[string]func(r *takenOver){
		"a prompt delivered": func(r *takenOver) { r.delivered = r.now },
		"a question asked":   func(r *takenOver) { r.askQuestion(r.pane, r.now) },
		"the pane working":   func(r *takenOver) { r.status[r.pane] = "working" },
		"a re-prompt":        func(r *takenOver) { putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{}) },
		"the binding back":   func(r *takenOver) { r.bound = "j" },
		"the binding moved":  func(r *takenOver) { r.bound = "m" },
	} {
		t.Run(name, func(t *testing.T) {
			r := newTakenOver(t, nil)
			r.resumed()
			// The screen is read between the decision and the close.
			base := r.runner.Do
			r.runner.Do = func(c Command) Result {
				if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ") {
					change(r)
				}
				return base(c)
			}
			r.at(61)
			r.wantKept("")
			if !r.infoHas("task pane kept", "job=j") {
				t.Fatalf("info lines = %q", r.info)
			}
		})
	}
}

// A close whose reap is still owed is finished from its recorded end, with the
// worktree kept.
func TestPaneSweepFinishesATakenOverClose_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	r.resumed()
	j, err := r.a.job("j")
	if err != nil {
		t.Fatal(err)
	}
	if err := r.a.recordPaneSweepEndIntent(t.Context(), j, paneSweepTakenOverEnd("developing", "k")); err != nil {
		t.Fatal(err)
	}
	r.shut[r.pane] = true
	r.at(5)
	if len(r.closed()) != 0 || str(r.reaped("j"), "reason") != paneSweepTaskRebound {
		t.Fatalf("closed %v, reaped %v; %q", r.closed(), r.reaped("j"), r.info)
	}
	r.wantWorktreeKept()
	notices := r.ownerNotices()
	if len(notices) != 1 || !strings.Contains(emitArg(notices[0], "--text"), "(task taken over by k)") {
		t.Fatalf("notices = %q", notices)
	}
}

// The rows are read again after the hk reads, which take long enough for the
// worker to take up work that no record and no delivery shows.
func TestPaneSweepTakenOverSeesAPaneThatWentToWork_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	r.resumed()
	base, reads := r.sweeper.TaskState, 0
	r.sweeper.TaskState = func(ctx context.Context, task string) (TaskStatus, error) {
		// The second read is the one right before the close.
		if reads++; reads == 2 {
			r.status[r.pane] = "working"
		}
		return base(ctx, task)
	}
	r.at(61)
	r.wantKept("job_changed")
}

// An ended task keeps the rules for ended tasks, also in a state the sweep
// writes no end for.
func TestPaneSweepTakenOverLeavesAnEndedTaskAlone_hk11681(t *testing.T) {
	for _, state := range []string{"deployed", "completed", "duplicate", "canceled"} {
		for _, from := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s from read %d", state, from), func(t *testing.T) {
				r := newTakenOver(t, nil)
				r.resumed()
				base, reads := r.sweeper.TaskState, 0
				r.sweeper.TaskState = func(ctx context.Context, task string) (TaskStatus, error) {
					status, err := base(ctx, task)
					if reads++; reads >= from {
						status.State = state
					}
					return status, err
				}
				r.at(61)
				r.wantKept("")
			})
		}
	}
}

// A node stopped as the pane closed: herdr's answer is lost, so only what was
// written before the close can finish the reap.
func TestPaneSweepFinishesATakeoverCutAtTheClose_hk11681(t *testing.T) {
	cut := func(t *testing.T) *takenOver {
		t.Helper()
		r := newTakenOver(t, nil)
		r.resumed()
		base := r.runner.Do
		r.runner.Do = func(c Command) Result {
			res := base(c)
			if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
				res.Code = 1
			}
			return res
		}
		r.at(61)
		if got := r.closed(); !slices.Equal(got, []string{r.pane}) || r.reaped("j") != nil {
			t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
		}
		r.restart()
		return r
	}
	t.Run("the next pass finishes", func(t *testing.T) {
		r := cut(t)
		r.at(65)
		r.wantClosed()
		r.wantNothingTwice()
	})
	t.Run("the task is back with the job", func(t *testing.T) {
		r := cut(t)
		r.bound = "j"
		r.at(65)
		if r.reaped("j") != nil || len(r.ownerNotices()) != 0 {
			t.Fatalf("reaped %v, notices %q", r.reaped("j"), r.ownerNotices())
		}
		wantPools(t, r.a, "j", "example")
	})
}

// A reaped job is never written again, so a takeover whose hk write fails stays
// unreaped, and holds its lease, until the write succeeds.
func TestPaneSweepRetriesATakeoverRecordHKRefused_hk11681(t *testing.T) {
	for name, lost := range map[string]bool{"live": false, "lost": true} {
		t.Run(name, func(t *testing.T) {
			r := newTakenOver(t, nil)
			if lost {
				putEvent(t, r.a, "j", "job.lost", map[string]any{"reason": "decision_unanswered"})
			} else {
				r.resumed()
			}
			r.store.putErr = errors.New("hk down")
			r.at(61)
			if got := r.closed(); !slices.Equal(got, []string{r.pane}) || r.reaped("j") != nil {
				t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
			}
			wantPools(t, r.a, "j", "example")
			r.restart()
			r.at(65)
			if r.reaped("j") != nil {
				t.Fatalf("reaped with the write still failing: %v", r.reaped("j"))
			}
			r.store.putErr = nil
			r.at(70)
			r.wantClosed()
			r.wantNothingTwice()
		})
	}
}

// No delivery may start between the last delivery read and the close, so the
// pane is held across both; a pane that cannot be held keeps.
func TestPaneSweepTakenOverHoldsThePaneThroughTheClose_hk11681(t *testing.T) {
	t.Run("held", func(t *testing.T) {
		r := newTakenOver(t, nil)
		r.resumed()
		held, lastRead, atClose := false, false, false
		r.sweeper.PaneHold = func(string) (func(), bool) {
			held = true
			return func() { held = false }, true
		}
		delivered := r.sweeper.PaneDelivered
		r.sweeper.PaneDelivered = func(ctx context.Context, pane string) (time.Time, bool, error) {
			lastRead = held
			return delivered(ctx, pane)
		}
		base := r.runner.Do
		r.runner.Do = func(c Command) Result {
			if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
				atClose = held
			}
			return base(c)
		}
		r.at(61)
		r.wantClosed()
		if !lastRead || !atClose || held {
			t.Fatalf("held at the last delivery read %t, at the close %t, still held %t", lastRead, atClose, held)
		}
	})
	t.Run("a delivery is being typed", func(t *testing.T) {
		r := newTakenOver(t, nil)
		r.resumed()
		r.sweeper.PaneHold = func(string) (func(), bool) { return nil, false }
		r.at(61)
		r.wantKept("job_changed")
	})
}

// cutTakeover is a takeover whose pane closed and whose reap is still owed,
// seen by a restarted sweeper: herdr's answer to the close is lost.
func cutTakeover(t *testing.T, lost bool) *takenOver {
	t.Helper()
	r := newTakenOver(t, nil)
	if lost {
		putEvent(t, r.a, "j", "job.lost", map[string]any{"reason": "decision_unanswered"})
	} else {
		r.resumed()
	}
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		res := base(c)
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			res.Code = 1
		}
		return res
	}
	r.at(61)
	if got := r.closed(); !slices.Equal(got, []string{r.pane}) || r.reaped("j") != nil {
		t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
	}
	r.runner.Do = base
	r.restart()
	return r
}

func (r *takenOver) wantNotTakenOver() {
	r.t.Helper()
	if r.reaped("j") != nil || len(r.ownerNotices()) != 0 {
		r.t.Fatalf("reaped %v, notices %q; %q", r.reaped("j"), r.ownerNotices(), r.info)
	}
	if rec := r.store.record(r.t, "j"); str(rec, "state") != "spawned" {
		r.t.Fatalf("hk record = %v", rec)
	}
	wantPools(r.t, r.a, "j", "example")
}

// The task is read again under the end lock: the binding can move while the
// pass reads herdr.
func TestPaneSweepFinishingATakeoverAsksTheTaskLast_hk11681(t *testing.T) {
	r := cutTakeover(t, false)
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "pane list" {
			r.bound = "j"
		}
		return base(c)
	}
	r.at(65)
	r.wantNotTakenOver()
}

// A recorded close is not finished for an ancestor that holds the task now.
func TestPaneSweepDoesNotFinishATakeoverForAnAncestor_hk11681(t *testing.T) {
	r := cutTakeover(t, false)
	r.bound = "parent"
	r.store.records["j"]["parent_job"] = "parent"
	r.at(65)
	r.wantNotTakenOver()
}

// A lost job's takeover is not replaced by its loss while the task cannot be
// read: that end would remove the worktree.
func TestPaneSweepKeepsATakeoverIntentOverAnUnreadTask_hk11681(t *testing.T) {
	r := cutTakeover(t, true)
	r.unread = true
	r.at(130)
	if r.reaped("j") != nil || len(r.ownerNotices()) != 0 {
		t.Fatalf("reaped %v, notices %q; %q", r.reaped("j"), r.ownerNotices(), r.info)
	}
	wantPools(t, r.a, "j", "example")
	r.unread = false
	r.at(135)
	r.wantClosed()
	r.wantNothingTwice()
}

// A close that did not happen leaves no intent: a pane that goes away later,
// for another reason, is not that close.
func TestPaneSweepWithdrawsTheIntentOfARefusedClose_hk11681(t *testing.T) {
	for name, refuse := range map[string]func(r *takenOver){
		"a delivery being typed": func(r *takenOver) {
			r.sweeper.PaneHold = func(string) (func(), bool) { return nil, false }
		},
		"a question asked under the lock": func(r *takenOver) {
			r.sweeper.PaneHold = func(string) (func(), bool) {
				r.askQuestion(r.pane, r.now)
				return func() {}, true
			}
		},
		"herdr refuses the close": func(r *takenOver) {
			base := r.runner.Do
			r.runner.Do = func(c Command) Result {
				if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
					return Result{Code: 1, Out: `{"error":{"code":"close_refused"}}`}
				}
				return base(c)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newTakenOver(t, nil)
			r.resumed()
			refuse(r)
			r.at(61)
			if r.reaped("j") != nil {
				t.Fatalf("reaped %v", r.reaped("j"))
			}
			// The pane goes away by itself.
			r.shut[r.pane] = true
			r.at(65)
			r.wantNotTakenOver()
		})
	}
}

// A close herdr gave no answer to may still land, so its intent stays, and the
// takeover is finished once the pane is gone.
func TestPaneSweepKeepsTheIntentOfAnUnansweredClose_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	r.resumed()
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			return Result{Code: -1, Err: "timed out"}
		}
		return base(c)
	}
	r.at(61)
	if r.reaped("j") != nil {
		t.Fatalf("reaped %v", r.reaped("j"))
	}
	// The close lands late.
	r.runner.Do = base
	r.shut[r.pane] = true
	r.at(65)
	if str(r.reaped("j"), "reason") != paneSweepTaskRebound {
		t.Fatalf("reaped %v; %q", r.reaped("j"), r.info)
	}
	r.wantWorktreeKept()
}

// A refused close is tried again an hour later, not on the next pass.
func TestPaneSweepWaitsBeforeTryingARefusedCloseAgain_hk11681(t *testing.T) {
	r := newTakenOver(t, nil)
	r.resumed()
	tries := 0
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			tries++
			return Result{Code: 1, Out: `{"error":{"code":"close_refused"}}`}
		}
		return base(c)
	}
	r.at(61)
	r.at(65)
	if tries != 1 {
		t.Fatalf("close tried %d times within the hour", tries)
	}
}
