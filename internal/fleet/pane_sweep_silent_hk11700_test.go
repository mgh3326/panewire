package fleet

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/arbiter"
)

// A silent or lost implementer whose open task names it closes 48 hours after
// its last activity (hk 11700, docs/pane-sweep.md "Silent jobs").

const hour = time.Hour

type silentRig struct {
	*paneSweepFixture
	pane, cwd    string
	state, bound string
	unread       bool
	// delivered is the newest delivery the journals show, zero for none.
	delivered time.Time
	start     time.Time
}

// newSilent is a live implementer j, idle since its spawn, whose open task 42
// names it. The ledger clock is the fixture's, so ages are exact.
func newSilent(t *testing.T, spawned map[string]any) *silentRig {
	t.Helper()
	r := &silentRig{paneSweepFixture: newPaneSweepFixture(t), state: "developing", bound: "j", pane: "p-j"}
	r.a.Arbiter = &arbiter.Store{DB: arbiter.StatePath(filepath.Join(r.a.Home, ".local", "share")), Inbox: r.a.Jobs, Now: func() time.Time { return r.a.Now() }}
	r.start = r.now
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
		return TaskStatus{State: r.state, JobID: r.bound}, nil
	}
	r.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) {
		return r.delivered, !r.delivered.IsZero(), nil
	}
	return r
}

// decisionUnanswered is the ledger a watcher leaves when nobody answers, with
// the hk record it wrote.
func (r *silentRig) decisionUnanswered() {
	r.t.Helper()
	putEvent(r.t, r.a, "j", "job.waiting_decision", map[string]any{"event_id": "q1"})
	putEvent(r.t, r.a, "j", "job.decision_resumed", map[string]any{"event_id": "q1"})
	putEvent(r.t, r.a, "j", "job.waiting_decision", map[string]any{"event_id": "q2"})
	putEvent(r.t, r.a, "j", "job.lost", map[string]any{"pane_id": r.pane, "reason": "decision_unanswered"})
	r.store.records["j"]["state"] = "lost"
}

// run moves the clock d past the job's activity at from and runs one pass.
func (r *silentRig) run(from time.Time, d time.Duration) { r.passAt(from.Add(d)) }

// warn runs the node's own pass, with its stale step, a day after the job's
// newest activity, and returns that activity.
func (r *silentRig) warn() time.Time {
	r.t.Helper()
	at := r.activity("j")
	r.stalePass(at.Add(24 * hour))
	if len(r.staleRecords("j")) == 0 || len(r.closed()) != 0 {
		r.t.Fatalf("records %v, closed %v; %q %s", r.staleRecords("j"), r.closed(), r.info, r.warnings())
	}
	return at
}

func (r *silentRig) notices(prefix string) [][]string {
	return slices.DeleteFunc(r.findings(), func(args []string) bool { return !strings.HasPrefix(emitArg(args, "--event-id"), prefix) })
}

func (r *silentRig) ledgerEvents(kind string) []Event {
	r.t.Helper()
	events, err := r.a.events("j")
	if err != nil {
		r.t.Fatal(err)
	}
	return slices.DeleteFunc(events, func(ev Event) bool { return ev.Kind != kind })
}

func (r *silentRig) wantClosed(activity time.Time, endReason string) {
	r.t.Helper()
	if got := r.closed(); !slices.Equal(got, []string{r.pane}) {
		r.t.Fatalf("closed %v; %q %s", got, r.info, r.warnings())
	}
	if doc := r.hk.docs[PaneScreenDocKey("j")]; !strings.Contains(doc, "last screen of "+r.pane) {
		r.t.Fatalf("saved screen = %q", doc)
	}
	if reaped := r.reaped("j"); str(reaped, "reason") != paneSweepSilentReason {
		r.t.Fatalf("job.reaped = %v", reaped)
	}
	wantPools(r.t, r.a, "j")
	r.wantWorktreeNotRemoved()
	losses := r.ledgerEvents("job.lost")
	if len(losses) != 1 || str(losses[0].Payload, "reason") != endReason {
		r.t.Fatalf("job.lost records = %+v, want one %s", losses, endReason)
	}
	notices := r.notices("silent-close-")
	if len(notices) != 1 {
		r.t.Fatalf("notices = %q, want one", notices)
	}
	text := emitArg(notices[0], "--text")
	if emitArg(notices[0], "--lane") != "owner" || emitArg(notices[0], "--type") != "findings" || strings.ContainsAny(text, "\r\n") ||
		emitArg(notices[0], "--event-id") != fmt.Sprintf("silent-close-j-%d", activity.Unix()) {
		r.t.Fatalf("notice = %q", notices[0])
	}
	for _, want := range []string{"silent job j, task 42, on ", " hours of silence, last event ", "last screen: hk doc " + PaneScreenDocKey("j"),
		"worktree (kept): " + r.cwd, "harness omp, session sess-j", "the task is still open with no job working on it"} {
		if !strings.Contains(text, want) {
			r.t.Fatalf("notice text %q lacks %q", text, want)
		}
	}
}

func (r *silentRig) wantWorktreeNotRemoved() {
	r.t.Helper()
	for _, c := range r.runner.Calls {
		if c.Name == "git" && slices.Contains(c.Args, "remove") {
			r.t.Fatalf("worktree removed: %v", c.Args)
		}
	}
}

// wantNotSilent checks that the rule closed nothing.
func (r *silentRig) wantNotSilent() {
	r.t.Helper()
	if reaped := r.reaped("j"); str(reaped, "reason") == paneSweepSilentReason {
		r.t.Fatalf("closed as silent; %q", r.info)
	}
	if notices := r.notices("silent-close-"); len(notices) != 0 {
		r.t.Fatalf("notices = %q", notices)
	}
}

func (r *silentRig) wantKept() {
	r.t.Helper()
	if got := r.closed(); len(got) != 0 || r.reaped("j") != nil {
		r.t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
	}
	r.wantNotSilent()
}

func (r *silentRig) wantNothingTwice() {
	r.t.Helper()
	events, err := r.a.events("j")
	if err != nil {
		r.t.Fatal(err)
	}
	r.store.mu.Lock()
	calls := len(r.store.calls)
	r.store.mu.Unlock()
	closed, notices := len(r.closed()), len(r.findings())
	r.passAt(r.now.Add(time.Hour))
	r.restart()
	r.stalePass(r.now.Add(100 * hour))
	after, err := r.a.events("j")
	if err != nil {
		r.t.Fatal(err)
	}
	r.store.mu.Lock()
	defer r.store.mu.Unlock()
	if len(after) != len(events) || len(r.closed()) != closed || len(r.findings()) != notices ||
		slices.Contains(r.store.calls[calls:], "put j") {
		r.t.Fatalf("a repeated pass acted again: events %d→%d, closed %v, notices %q, calls %v",
			len(events), len(after), r.closed(), r.findings(), r.store.calls[calls:])
	}
}

// Acceptance 1.
func TestSilentPaneClosesAfterAnUnansweredDecision_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	r.decisionUnanswered()
	at := r.warn()
	r.run(at, 48*hour-time.Second)
	r.wantKept()
	r.run(at, 48*hour)
	r.wantClosed(at, "decision_unanswered")
	if text := emitArg(r.notices("silent-close-")[0], "--text"); !strings.Contains(text, "48 hours of silence, last event job.lost, earlier job.lost: decision_unanswered;") {
		t.Fatalf("notice = %q", text)
	}
	// The watcher's record keeps its own end; the reap adds only usage fields.
	if rec := r.store.record(t, "j"); str(rec, "state") != "lost" || str(rec, "end_reason") != "" {
		t.Fatalf("hk job record = %v", rec)
	}
	for _, req := range r.hk.Requests() {
		if req.Method != "GET" && strings.HasPrefix(req.Path, "/v1/tasks") {
			t.Fatalf("the hk task was written: %s %s", req.Method, req.Path)
		}
	}
	r.wantNothingTwice()
}

// Acceptance 2.
func TestSilentPaneClosesALiveJobAsLost_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	r.run(at, 48*hour-time.Second)
	r.wantKept()
	r.run(at, 48*hour)
	r.wantClosed(at, paneSweepSilentReason)
	rec := r.store.record(t, "j")
	if str(rec, "state") != "lost" || str(rec, "end_reason") != paneSweepSilentReason {
		t.Fatalf("hk record = %v", rec)
	}
	lost := r.ledgerEvents("job.lost")[0].Payload
	if str(lost, "owner_lane") != "owner" || str(lost, "agent_label") != "agent-j" || !payloadBool(lost, "final") {
		t.Fatalf("job.lost = %v", lost)
	}
	if text := emitArg(r.notices("silent-close-")[0], "--text"); strings.Contains(text, "earlier job.lost") {
		t.Fatalf("notice = %q", text)
	}
	r.wantNothingTwice()
}

// Acceptance 3: each case breaks one row of the table on a job that otherwise
// closes 48 hours after its activity.
func TestSilentPaneKeeps_hk11700(t *testing.T) {
	quotaStop := func(r *silentRig, reset time.Duration) {
		putEvent(r.t, r.a, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "example", "reset_at": r.start.Add(reset).Format(time.RFC3339)})
		putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{"reason": "quota_stop_resumed"})
	}
	for _, tc := range []struct {
		name    string
		spawned map[string]any
		before  func(r *silentRig) // before the notice
		after   func(r *silentRig) // between the notice and the close
		reason  string             // the logged keep reason, "" when none is owed
		closes  bool               // the case still closes as silent
	}{
		{name: "nothing broken", closes: true},
		{name: "1 keep", spawned: map[string]any{"keep": true}},
		{name: "1 another role", spawned: map[string]any{"role": "builder"}},
		{name: "1 reaped", after: func(r *silentRig) { putEvent(r.t, r.a, "j", "job.reaped", map[string]any{"reason": "other"}) }},
		{name: "1 replaced", after: func(r *silentRig) { putEvent(r.t, r.a, "j", "job.replaced", map[string]any{"replaced_by": "k"}) }},
		{name: "2 task unread", after: func(r *silentRig) { r.unread = true }, reason: "task_read_failed"},
		{name: "2 task ended", after: func(r *silentRig) { r.state = "deployed" }},
		{name: "2 task reviewing", after: func(r *silentRig) { r.state = "reviewing" }},
		{name: "2 task names nobody", after: func(r *silentRig) { r.bound = "" }},
		{name: "2 task names another job", after: func(r *silentRig) { r.bound = "k" }},
		{name: "3 open PR", after: func(r *silentRig) { r.prChanges["42"] = []PRChange{{Number: 7, State: "open"}} }, reason: "open_pr"},
		{name: "3 merged PR only", after: func(r *silentRig) { r.prChanges["42"] = []PRChange{{Number: 7, State: "merged"}} }, closes: true},
		{name: "3 PR unread", after: func(r *silentRig) { r.prErr = errors.New("hk down") }, reason: "pr_state_unknown"},
		{name: "3 joined", before: func(r *silentRig) {
			putEvent(r.t, r.a, "j", "job.joined", map[string]any{"pr": "7"})
			putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{})
		}, reason: "task_bound"},
		{name: "6 reset ahead", before: func(r *silentRig) { quotaStop(r, 100*hour) }},
		{name: "6 reset under 48h past", before: func(r *silentRig) { quotaStop(r, time.Second) }},
		{name: "6 reset 48h past", before: func(r *silentRig) { quotaStop(r, 0) }, closes: true},
		{name: "7 working", after: func(r *silentRig) { r.status[r.pane] = "working" }},
		{name: "7 blocked", after: func(r *silentRig) { r.status[r.pane] = "blocked" }},
		{name: "7 done", after: func(r *silentRig) { r.status[r.pane] = "done" }, closes: true},
		{name: "7 renamed", after: func(r *silentRig) { r.names[r.pane] = "someone" }},
		{name: "7 another session", after: func(r *silentRig) { r.sessions[r.pane] = `{"value":"other"}` }},
		{name: "journal unreadable", after: func(r *silentRig) {
			r.sweeper.PaneDelivered = func(context.Context, string) (time.Time, bool, error) {
				return time.Time{}, false, errors.New("journal down")
			}
		}},
		{name: "no journals", after: func(r *silentRig) { r.sweeper.PaneDelivered = nil }},
		{name: "ledger unreadable", after: func(r *silentRig) {
			if err := os.WriteFile(filepath.Join(r.a.Jobs, "j", "events", "9999-job.spawned.json"), []byte("{"), 0600); err != nil {
				r.t.Fatal(err)
			}
		}},
		// An open question does not hold the pane.
		{name: "open question", after: func(r *silentRig) { r.askQuestion(r.pane, r.now) }, closes: true},
		{name: "long run record", after: func(r *silentRig) { putEvent(r.t, r.a, "j", LongRunToldKind, map[string]any{}) }, closes: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newSilent(t, tc.spawned)
			if tc.before != nil {
				tc.before(r)
			}
			// The notice is written by hand, so that each case changes only
			// the close: the stale step tells no --keep or working job apart.
			at := r.activity("j")
			r.now = at.Add(23 * hour)
			putEvent(t, r.a, "j", StalePaneToldKind, map[string]any{"activity_at": at.Format(time.RFC3339Nano), "close_at": at.Add(48 * hour).Format(time.RFC3339)})
			if tc.after != nil {
				tc.after(r)
			}
			r.run(at, 48*hour)
			if tc.name == "ledger unreadable" {
				// The sweep's own reads fail too, so only the pane is checked.
				if got := r.closed(); len(got) != 0 {
					t.Fatalf("closed %v on an unreadable ledger", got)
				}
				return
			}
			if tc.closes {
				if str(r.reaped("j"), "reason") != paneSweepSilentReason {
					t.Fatalf("not closed: %q %s", r.info, r.warnings())
				}
				return
			}
			r.wantNotSilent()
			if tc.reason != "" && !r.infoHas("task pane kept", "job=j", "reason="+tc.reason) {
				t.Fatalf("info lines = %q", r.info)
			}
		})
	}
}

// Acceptance 3, row 5: no notice for this activity, and one not yet a day old.
func TestSilentPaneNeedsADayOldNotice_hk11700(t *testing.T) {
	t.Run("never told", func(t *testing.T) {
		r := newSilent(t, nil)
		r.run(r.activity("j"), 500*hour)
		r.wantKept()
	})
	t.Run("the notice failed", func(t *testing.T) {
		r := newSilent(t, nil)
		r.emitAnswers(Result{Code: 1, Err: "emit: event file could not be written"})
		at := r.activity("j")
		for _, after := range []time.Duration{24 * hour, 48 * hour, 100 * hour} {
			r.stalePass(at.Add(after))
		}
		if len(r.closed()) != 0 || r.reaped("j") != nil {
			t.Fatalf("closed %v without a recorded notice", r.closed())
		}
	})
	t.Run("told for an older activity", func(t *testing.T) {
		r := newSilent(t, nil)
		r.warn()
		r.now = r.now.Add(time.Hour)
		putEvent(t, r.a, "j", "job.reprompted", map[string]any{})
		r.run(r.activity("j"), 48*hour)
		r.wantKept()
	})
	t.Run("23h59m old", func(t *testing.T) {
		r := newSilent(t, nil)
		at := r.activity("j")
		// A host that slept: the notice is late.
		r.stalePass(at.Add(72 * hour))
		r.run(at, 96*hour-time.Minute)
		r.wantKept()
		r.run(at, 96*hour)
		r.wantClosed(at, paneSweepSilentReason)
	})
}

// Acceptance 4: a prompt delivered between the decision and the close keeps
// the pane, and the next notice and close count from it.
func TestSilentPaneRestartsOnADeliveryBeforeTheClose_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		// The screen is read between the decision and the close.
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ") {
			r.delivered = r.now
		}
		return base(c)
	}
	r.run(at, 48*hour)
	r.wantKept()
	if !r.infoHas("task pane kept", "job=j", "reason=job_changed") {
		t.Fatalf("info lines = %q", r.info)
	}
	if intents := r.ledgerEvents(paneSweepEndIntentKind); len(intents) != 2 || !payloadBool(intents[1].Payload, "cancelled") {
		t.Fatalf("intents = %+v, want one withdrawn", intents)
	}
	r.runner.Do = base
	delivered := r.delivered
	r.stalePass(delivered.Add(24 * hour))
	stale := r.notices("stale-pane-")
	if len(stale) != 2 || emitArg(stale[1], "--event-id") != fmt.Sprintf("stale-pane-j-%d-close", delivered.Unix()) ||
		!strings.Contains(emitArg(stale[1], "--text"), "closes this pane at "+delivered.Add(48*hour).UTC().Format(time.RFC3339)) {
		t.Fatalf("notices = %q", stale)
	}
	r.run(delivered, 48*hour-time.Second)
	r.wantKept()
	r.run(delivered, 48*hour)
	r.wantClosed(delivered, paneSweepSilentReason)
}

// Conditions 4 and 7 are judged again under the locks.
func TestSilentPaneChecksAgainBeforeTheClose_hk11700(t *testing.T) {
	for name, change := range map[string]func(r *silentRig){
		"the pane working": func(r *silentRig) { r.status[r.pane] = "working" },
		"a re-prompt":      func(r *silentRig) { putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{}) },
		"a completion":     func(r *silentRig) { putEvent(r.t, r.a, "j", "job.completed", map[string]any{}) },
		"the binding gone": func(r *silentRig) { r.bound = "" },
		"the pane held": func(r *silentRig) {
			r.sweeper.PaneHold = func(string) (func(), bool) { return nil, false }
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSilent(t, nil)
			at := r.warn()
			base := r.runner.Do
			r.runner.Do = func(c Command) Result {
				if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane read ") {
					change(r)
				}
				return base(c)
			}
			r.run(at, 48*hour)
			r.wantKept()
			if !r.infoHas("task pane kept", "job=j") {
				t.Fatalf("info lines = %q", r.info)
			}
			if held, err := os.ReadDir(silentWorktreeHoldDir(r.a, r.cwd)); err == nil && len(held) != 0 {
				t.Fatalf("a kept pane left a worktree hold: %v", held)
			}
		})
	}
}

// A close herdr refuses leaves no intent and no hold: a pane that goes away
// later is not that close.
func TestSilentPaneWithdrawsARefusedClose_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			return Result{Code: 1, Out: `{"error":{"code":"close_refused"}}`}
		}
		return base(c)
	}
	r.run(at, 48*hour)
	if r.reaped("j") != nil {
		t.Fatalf("reaped %v", r.reaped("j"))
	}
	if held, err := os.ReadDir(silentWorktreeHoldDir(r.a, r.cwd)); err != nil || len(held) != 0 {
		t.Fatalf("hold after a refused close = %v, %v", held, err)
	}
	r.shut[r.pane] = true
	r.run(at, 49*hour)
	r.wantNotSilent()
}

// cutClose warns, then closes at 48 hours with herdr's answer lost: the pane is
// gone, the reap is still owed and the node restarts.
func (r *silentRig) cutClose() time.Time {
	r.t.Helper()
	at := r.warn()
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		res := base(c)
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			res.Code = 1
		}
		return res
	}
	r.run(at, 48*hour)
	if got := r.closed(); !slices.Equal(got, []string{r.pane}) || r.reaped("j") != nil {
		r.t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
	}
	r.runner.Do = base
	r.restart()
	return at
}

func (r *silentRig) wantHeld() {
	r.t.Helper()
	held, err := os.ReadDir(silentWorktreeHoldDir(r.a, r.cwd))
	if err != nil || len(held) != 1 || held[0].Name() != "j.json" {
		r.t.Fatalf("worktree hold = %v, %v", held, err)
	}
}

// A node stopped between the end intent and the hold writes the hold before it
// finishes the reap, and does not reap while it cannot.
func TestSilentPaneRecoveryHoldsTheWorktree_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.cutClose()
	holds := filepath.Dir(silentWorktreeHoldDir(r.a, r.cwd))
	if err := os.RemoveAll(holds); err != nil {
		t.Fatal(err)
	}
	// A file where the directory belongs: the hold cannot be written.
	if err := os.WriteFile(holds, nil, 0600); err != nil {
		t.Fatal(err)
	}
	r.run(at, 49*hour)
	if r.reaped("j") != nil {
		t.Fatalf("reaped without a worktree hold: %v", r.reaped("j"))
	}
	if err := os.Remove(holds); err != nil {
		t.Fatal(err)
	}
	r.run(at, 50*hour)
	r.wantClosed(at, paneSweepSilentReason)
	r.wantHeld()
}

// A used pane id now lists another agent: that does not show the close failed,
// so the intent and the hold stay, and the reap finishes once the pane is gone.
func TestSilentPaneKeepsTheHoldWhenAnotherAgentHasThePane_hk11700(t *testing.T) {
	for name, tc := range map[string]struct {
		spawned map[string]any
		take    func(r *silentRig)
	}{
		"another session": {take: func(r *silentRig) { r.sessions[r.pane] = `{"value":"other"}` }},
		"no session recorded": {spawned: map[string]any{"harness_session": nil},
			take: func(r *silentRig) { r.names[r.pane] = "someone" }},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSilent(t, tc.spawned)
			at := r.cutClose()
			delete(r.shut, r.pane)
			tc.take(r)
			r.run(at, 49*hour)
			if intents := r.ledgerEvents(paneSweepEndIntentKind); len(intents) != 1 {
				t.Fatalf("intent withdrawn: %+v", intents)
			}
			r.wantHeld()
			r.shut[r.pane] = true
			r.run(at, 50*hour)
			if str(r.reaped("j"), "reason") != paneSweepSilentReason {
				t.Fatalf("job.reaped = %v; %q", r.reaped("j"), r.info)
			}
			r.wantHeld()
		})
	}
}

// An escalated job closes like any other and keeps that end: no job.lost, and
// its hk record stays or becomes escalated.
func TestSilentPaneGivesAnEscalatedJobNoSecondEnd_hk11700(t *testing.T) {
	for name, record := range map[string]string{
		"hk has the escalation": "escalated",
		"hk missed the write":   "spawned",
	} {
		t.Run(name, func(t *testing.T) {
			r := newSilent(t, nil)
			putEvent(t, r.a, "j", "job.escalate", map[string]any{"pane_id": r.pane})
			r.store.records["j"]["state"] = record
			at := r.warn()
			r.run(at, 48*hour)
			if got := r.closed(); !slices.Equal(got, []string{r.pane}) || str(r.reaped("j"), "reason") != paneSweepSilentReason {
				t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
			}
			if losses := r.ledgerEvents("job.lost"); len(losses) != 0 {
				t.Fatalf("an escalated job got a second end: %+v", losses)
			}
			if rec := r.store.record(t, "j"); str(rec, "state") != "escalated" {
				t.Fatalf("hk record = %v", rec)
			}
		})
	}
}

// A node stopped between the notice and job.reaped must still have sent it.
func TestSilentPaneSendsTheNoticeBeforeTheReapRecord_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	base := r.runner.Do
	sent := 0
	r.runner.Do = func(c Command) Result {
		if c.Name == "panewire" && strings.HasPrefix(emitArg(c.Args, "--event-id"), "silent-close-") {
			sent++
			if reaped := r.reaped("j"); reaped != nil {
				t.Errorf("notice sent after job.reaped: %v", reaped)
			}
		}
		return base(c)
	}
	r.run(at, 48*hour)
	if sent != 1 || r.reaped("j") == nil {
		t.Fatalf("notices %d, reaped %v", sent, r.reaped("j"))
	}
}

// The notice says of the task only what the read showed.
func TestSilentPaneNoticeStatesTheTaskItRead_hk11700(t *testing.T) {
	for want, set := range map[string]func(r *silentRig){
		"the task has ended":               func(r *silentRig) { r.state = "done" },
		"the task state could not be read": func(r *silentRig) { r.unread = true },
	} {
		r := newSilent(t, nil)
		set(r)
		r.sweeper.announceSilentClose(t.Context(), r.a, Job{ID: "j", Receipt: map[string]any{}}, "42",
			paneSweepEnd{silentActivity: r.start, silentKind: "job.spawned"})
		notices := r.notices("silent-close-")
		if len(notices) != 1 || !strings.HasSuffix(emitArg(notices[0], "--text"), want) {
			t.Fatalf("notices = %q, want the text to end %q", notices, want)
		}
	}
}

// Only a notice that named the close time warns of it. A job told without one,
// by an older release or while the rule did not cover it, is told once more and
// closes a day after that.
func TestSilentPaneIsWarnedBeforeItCloses_hk11700(t *testing.T) {
	for name, unwarned := range map[string]func(r *silentRig, at time.Time){
		"told by an older release": func(r *silentRig, at time.Time) {
			r.now = at.Add(23 * hour)
			putEvent(r.t, r.a, "j", StalePaneToldKind, map[string]any{"activity_at": at.Format(time.RFC3339Nano),
				"event_id": fmt.Sprintf("stale-pane-j-%d", at.Unix())})
		},
		"told while the task was reviewing": func(r *silentRig, at time.Time) {
			r.state = "reviewing"
			r.stalePass(at.Add(24 * hour))
			r.state = "developing"
		},
	} {
		t.Run(name, func(t *testing.T) {
			r := newSilent(t, nil)
			at := r.activity("j")
			unwarned(r, at)
			r.run(at, 72*hour)
			r.wantKept()
			r.stalePass(at.Add(72 * hour))
			notices := r.notices("stale-pane-")
			if len(notices) == 0 {
				t.Fatalf("no notice; %q %s", r.info, r.warnings())
			}
			last := notices[len(notices)-1]
			if emitArg(last, "--event-id") != fmt.Sprintf("stale-pane-j-%d-close", at.Unix()) ||
				!strings.Contains(emitArg(last, "--text"), "closes this pane at "+at.Add(96*hour).UTC().Format(time.RFC3339)) {
				t.Fatalf("notices = %q", notices)
			}
			r.run(at, 96*hour-time.Second)
			r.wantKept()
			r.stalePass(at.Add(96*hour - time.Second))
			if again := r.notices("stale-pane-"); len(again) != len(notices) {
				t.Fatalf("warned twice: %q", again)
			}
			r.run(at, 96*hour)
			r.wantClosed(at, paneSweepSilentReason)
		})
	}
}

// A close herdr never answered and that did not land is withdrawn by the next
// pass that finds the pane, so a later hand close is not finished as silent.
func TestSilentPaneForgetsACloseThatDidNotLand_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			return Result{Code: 1, Err: "no answer"}
		}
		return base(c)
	}
	r.run(at, 48*hour)
	r.runner.Do = base
	// A prompt restarts the time, and then someone closes the pane by hand.
	r.delivered = r.now
	r.run(at, 49*hour)
	r.shut[r.pane] = true
	r.run(at, 50*hour)
	r.wantNotSilent()
}

// Acceptance 6: a node stopped as the pane closed, or an hk write that fails,
// is finished later with one close, one end and one notice.
func TestSilentPaneFinishesAnInterruptedClose_hk11700(t *testing.T) {
	cut := func(t *testing.T, lost bool) (*silentRig, time.Time) {
		t.Helper()
		r := newSilent(t, nil)
		if lost {
			r.decisionUnanswered()
		}
		return r, r.cutClose()
	}
	for name, lost := range map[string]bool{"live": false, "lost": true} {
		t.Run(name, func(t *testing.T) {
			r, at := cut(t, lost)
			r.run(at, 49*hour)
			reason := paneSweepSilentReason
			if lost {
				reason = "decision_unanswered"
			}
			r.wantClosed(at, reason)
			r.wantNothingTwice()
		})
	}
	// The watcher saw the pane gone before the sweep came back: the job keeps
	// that end, and the worktree is still the task's.
	t.Run("the watcher ended it first", func(t *testing.T) {
		r, at := cut(t, false)
		putEvent(t, r.a, "j", "job.lost", map[string]any{"pane_id": r.pane, "reason": "pane_gone"})
		r.run(at, 49*hour)
		r.wantClosed(at, "pane_gone")
	})
	t.Run("hk refuses the write", func(t *testing.T) {
		r := newSilent(t, nil)
		at := r.warn()
		r.store.putErr = errors.New("hk down")
		r.run(at, 48*hour)
		if got := r.closed(); !slices.Equal(got, []string{r.pane}) || r.reaped("j") != nil {
			t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
		}
		wantPools(t, r.a, "j", "example")
		r.store.putErr = nil
		r.restart()
		r.run(at, 49*hour)
		r.wantClosed(at, paneSweepSilentReason)
		r.wantNothingTwice()
	})
}

// Acceptance 6: a failed close notice does not repeat the close.
func TestSilentPaneFailedNoticeDoesNotRepeatTheClose_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	at := r.warn()
	base := r.runner.Do
	r.emitAnswers(Result{Code: 1, Err: "emit: event file could not be written"})
	r.run(at, 48*hour)
	if got := r.closed(); !slices.Equal(got, []string{r.pane}) || str(r.reaped("j"), "reason") != paneSweepSilentReason {
		t.Fatalf("closed %v, reaped %v; %q", got, r.reaped("j"), r.info)
	}
	if !strings.Contains(r.warnings(), "silent close notice not sent for job j") {
		t.Fatalf("warnings = %q", r.warnings())
	}
	r.runner.Do = base
	r.wantNothingTwice()
}

func TestSilentPaneNoticeGoesToTheDeskWithoutAnOwner_hk11700(t *testing.T) {
	r := newSilent(t, nil)
	a := r.a
	s := r.sweeper
	s.announceSilentClose(t.Context(), a, Job{ID: "j", Receipt: map[string]any{}}, "42",
		paneSweepEnd{silentActivity: r.start, silentKind: "job.spawned"})
	notices := r.notices("silent-close-")
	if len(notices) != 1 || emitArg(notices[0], "--lane") != "operator-desk" ||
		!strings.Contains(emitArg(notices[0], "--text"), "last screen: not recorded; worktree (kept): none recorded; harness not recorded, session not recorded") {
		t.Fatalf("notices = %q", notices)
	}
}

// Item 5: the day's notice says when the sweep closes the pane, only for a job
// the rule will close.
func TestStalePaneSaysWhenTheSilentRuleCloses_hk11700(t *testing.T) {
	sentence := func(at time.Time) string {
		return ". The sweep closes this pane at " + at.UTC().Format(time.RFC3339) + "; a prompt to the pane restarts the time"
	}
	for _, tc := range []struct {
		name    string
		told    time.Duration // when the notice goes out, after the activity
		spawned map[string]any
		setup   func(r *silentRig)
		closeAt time.Duration // 0: no sentence
		unread  bool
	}{
		{name: "live", told: 24 * hour, closeAt: 48 * hour},
		{name: "lost", told: 24 * hour, setup: func(r *silentRig) { r.decisionUnanswered() }, closeAt: 48 * hour},
		{name: "a late notice", told: 72 * hour, closeAt: 96 * hour},
		{name: "a quota reset", told: 48 * hour, setup: func(r *silentRig) {
			putEvent(r.t, r.a, "j", "job.lost", map[string]any{"reason": "quota_stop", "pool": "example", "reset_at": r.start.Add(hour).Format(time.RFC3339)})
			putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{})
			r.delivered = r.start.Add(-time.Hour)
		}, closeAt: 72 * hour},
		{name: "keep", told: 24 * hour, spawned: map[string]any{"keep": true}},
		{name: "open PR", told: 24 * hour, setup: func(r *silentRig) { r.prChanges["42"] = []PRChange{{Number: 7, State: "open"}} }},
		{name: "reviewing", told: 24 * hour, setup: func(r *silentRig) { r.state = "reviewing" }},
		{name: "task names nobody", told: 24 * hour, setup: func(r *silentRig) { r.bound = "" }},
		{name: "another role", told: 24 * hour, spawned: map[string]any{"role": "builder"}},
		{name: "PR unread", told: 24 * hour, setup: func(r *silentRig) { r.prErr = errors.New("hk down") }, closeAt: 48 * hour, unread: true},
		{name: "joined, task unread", told: 24 * hour, setup: func(r *silentRig) {
			putEvent(r.t, r.a, "j", "job.joined", map[string]any{"pr": "7"})
			putEvent(r.t, r.a, "j", "job.reprompted", map[string]any{})
			r.unread = true
		}},
		{name: "task unread", told: 24 * hour, setup: func(r *silentRig) { r.unread = true }, closeAt: 48 * hour, unread: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := newSilent(t, tc.spawned)
			if tc.setup != nil {
				tc.setup(r)
			}
			at := r.activity("j")
			r.stalePass(at.Add(tc.told))
			notices := r.notices("stale-pane-")
			if len(notices) != 1 {
				t.Fatalf("notices = %q; %q %s", notices, r.info, r.warnings())
			}
			text := emitArg(notices[0], "--text")
			switch {
			case tc.closeAt == 0:
				if strings.Contains(text, "closes this pane at") {
					t.Fatalf("notice = %q", text)
				}
			case tc.unread:
				want := "hk could not be read; if its task is open, not reviewing, names this job and has no open PR, the sweep closes this pane at " + at.Add(tc.closeAt).UTC().Format(time.RFC3339)
				if !strings.Contains(text, want) {
					t.Fatalf("notice = %q, want %q", text, want)
				}
			default:
				if !strings.HasSuffix(text, sentence(at.Add(tc.closeAt))) {
					t.Fatalf("notice = %q, want %q", text, sentence(at.Add(tc.closeAt)))
				}
				// The stated time is the time it closes.
				r.run(at, tc.closeAt-time.Second)
				r.wantKept()
				r.run(at, tc.closeAt)
				if str(r.reaped("j"), "reason") != paneSweepSilentReason {
					t.Fatalf("not closed at the stated time: %q", r.info)
				}
			}
		})
	}
}

// silentHost is a silent job whose worktree is a real git worktree with an
// uncommitted file and an unpushed commit, under the node's work root.
type silentHost struct {
	*silentRig
	clone, head string
}

func newSilentHost(t *testing.T, name string) *silentHost {
	t.Helper()
	requireSparseGit(t)
	workRoot, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	workRoot = filepath.Join(workRoot, "work")
	if err := os.MkdirAll(workRoot, 0700); err != nil {
		t.Fatal(err)
	}
	sparseSweepCheckout(t, workRoot, "seed")
	clone := filepath.Join(workRoot, "repo")
	cwd := filepath.Join(workRoot, name)
	sparseGit(t, clone, "", "worktree", "add", "-q", "-b", "wk/silent", cwd, "HEAD")
	if err := os.WriteFile(filepath.Join(cwd, "committed.txt"), []byte("unpushed\n"), 0600); err != nil {
		t.Fatal(err)
	}
	sparseGit(t, cwd, "", "add", "committed.txt")
	sparseGit(t, cwd, "", "commit", "-q", "-m", "unpushed")
	if err := os.WriteFile(filepath.Join(cwd, "uncommitted.txt"), []byte("uncommitted\n"), 0600); err != nil {
		t.Fatal(err)
	}
	r := newSilent(t, map[string]any{"cwd": cwd})
	r.cwd = cwd
	r.cwds[r.pane] = cwd
	realGitRunner(r.paneSweepFixture)
	r.sweeper.WorkRoot = workRoot
	return &silentHost{silentRig: r, clone: clone, head: sparseGit(t, cwd, "", "rev-parse", "HEAD")}
}

// daily is the node's checkout sweep over the work root.
func (h *silentHost) daily(owner CheckoutOrphan) string {
	h.t.Helper()
	sweep := &CheckoutSweep{WorkRoot: h.sweeper.WorkRoot, TaskState: h.sweeper.TaskState, OrphanRecords: h.store,
		OrphanPatches: filepath.Join(filepath.Dir(h.a.Jobs), "orphan-checkouts"),
		OrphanOwner: func(dir string) CheckoutOrphan {
			if dir != h.cwd {
				return CheckoutOrphan{}
			}
			return owner
		}}
	rows, err := sweep.Pass(h.t.Context(), h.a)
	if err != nil {
		h.t.Fatal(err)
	}
	for _, row := range rows {
		if row.Path == h.cwd {
			return row.Outcome + " " + row.Reason
		}
	}
	return "not listed"
}

func (h *silentHost) wantWork() {
	h.t.Helper()
	for _, name := range []string{"committed.txt", "uncommitted.txt"} {
		if _, err := os.Stat(filepath.Join(h.cwd, name)); err != nil {
			h.t.Fatalf("%s: %v; %q", name, err, h.info)
		}
	}
	if got := sparseGit(h.t, h.clone, "", "rev-parse", "refs/heads/wk/silent"); got != h.head {
		h.t.Fatalf("branch head %s, want %s", got, h.head)
	}
}

// Acceptance 5: the worktree stays after the close, after later passes and
// after the daily checkout sweep while the task is open, also once the job
// directory is gone.
func TestSilentPaneKeepsTheWorktreeWhileTheTaskIsOpen_hk11700(t *testing.T) {
	for name, verdict := range map[string]struct {
		open, ended string
	}{
		// A job-owned checkout: only the hold keeps it.
		checkoutWorktreeName("j"): {open: "kept task_open_kept", ended: "removed "},
		// A requester's worktree is never a *-checkout the daily sweep lists.
		"design-tree": {open: "not listed", ended: "not listed"},
	} {
		t.Run(name, func(t *testing.T) {
			h := newSilentHost(t, name)
			at := h.warn()
			h.run(at, 48*hour)
			if got := h.closed(); !slices.Equal(got, []string{h.pane}) || str(h.reaped("j"), "reason") != paneSweepSilentReason {
				t.Fatalf("closed %v, reaped %v; %q", got, h.reaped("j"), h.info)
			}
			h.wantWork()
			h.run(at, 200*hour)
			h.wantWork()
			if got := h.daily(CheckoutOrphan{}); got != verdict.open {
				t.Fatalf("daily sweep = %q, want %q", got, verdict.open)
			}
			h.wantWork()
			// Another job that ran in the same worktree and was given up takes
			// nothing either.
			h.a.Config.Sweep = nil
			h.sweeper.sweepWorktree(t.Context(), h.a, Job{ID: "k", Receipt: map[string]any{"cwd": h.cwd}}, paneSweepEnd{state: "lost", reason: "job_abandoned", discard: true})
			h.wantWork()
			// The job directory is deleted at job end; hk holds the job lost.
			if err := os.RemoveAll(filepath.Join(h.a.Jobs, "j")); err != nil {
				t.Fatal(err)
			}
			orphan := CheckoutOrphan{Job: "j", Panes: []string{h.pane}, Labels: []string{"agent-j"}}
			if got := h.daily(orphan); got != verdict.open {
				t.Fatalf("daily sweep of the orphan = %q, want %q", got, verdict.open)
			}
			h.wantWork()
			h.unread = true
			if got := h.daily(orphan); got != verdict.open {
				t.Fatalf("daily sweep with hk down = %q, want %q", got, verdict.open)
			}
			h.unread, h.state = false, "deployed"
			if got := h.daily(orphan); got != verdict.ended {
				t.Fatalf("daily sweep of an ended task = %q, want %q", got, verdict.ended)
			}
		})
	}
}
