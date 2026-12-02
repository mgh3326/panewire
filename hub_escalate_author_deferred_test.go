package panewire

import (
	"context"
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// deferClock is the hub's clock for the deferred-step tests. It moves only when
// a test advances it, so the 24 h window is exact.
type deferClock struct {
	mu  sync.Mutex
	now time.Time
}

func newDeferClock() *deferClock { return &deferClock{now: time.Now().UTC()} }

func (c *deferClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *deferClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// deferFixture is the escalate fixture with the hub's clock under test control.
func deferFixture(t *testing.T) (*escalateFixture, *deferClock) {
	t.Helper()
	f := newEscalateFixture(t, "pw-task-42")
	clock := newDeferClock()
	f.hub.now = clock.Now
	return f, clock
}

// update changes the fixture's node state under the lock the node reads it with.
func (f *escalateFixture) update(change func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	change()
}

// runDeferCall runs one hub call in the background. When placed is set, it
// completes the successor's placement once the hub has claimed it. It returns
// the call's answer, and fails the test when the call does not finish.
func (f *escalateFixture) runDeferCall(t *testing.T, placed *hubSpawnOutcome, call func(context.Context) (hubEscalateAuthorResult, error)) hubEscalateAuthorResult {
	t.Helper()
	type answer struct {
		result hubEscalateAuthorResult
		err    error
	}
	done := make(chan answer, 1)
	go func() {
		result, err := call(context.Background())
		done <- answer{result, err}
	}()
	if placed != nil {
		next, _, _ := escalateAuthorJob(f.job)
		var successor hubSpawnTask
		eventually(t, 3*time.Second, "the successor to be claimed", func() bool {
			var err error
			successor, err = f.hub.inbox.store.latestLadderSpawnForJob(t.Context(), next)
			return err == nil && successor.Status != "staged"
		})
		if _, err := f.hub.inbox.store.completeSpawn(t.Context(), successor, *placed, time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatal(got.err)
		}
		return got.result
	case <-time.After(5 * time.Second):
		t.Fatal("the hub call did not finish")
	}
	return hubEscalateAuthorResult{}
}

// call is one escalate-author call for the fixture's request, round 5 unless round is set.
func (f *escalateFixture) call(t *testing.T, round int) hubEscalateAuthorResult {
	t.Helper()
	request := f.request()
	if round != 0 {
		request.Round = round
	}
	return f.runDeferCall(t, nil, func(ctx context.Context) (hubEscalateAuthorResult, error) {
		return f.hub.escalateAuthor(ctx, request)
	})
}

// sweep is one pass of the hub's owed-step sweep.
func (f *escalateFixture) sweep(t *testing.T, placed *hubSpawnOutcome) hubEscalateAuthorResult {
	t.Helper()
	return f.runDeferCall(t, placed, func(ctx context.Context) (hubEscalateAuthorResult, error) {
		f.hub.resumeDeferredLadderSteps(ctx)
		return hubEscalateAuthorResult{}, nil
	})
}

// owed reads the stored owed step of the fixture's PR.
func (f *escalateFixture) owed(t *testing.T) (ladderDeferral, bool) {
	t.Helper()
	deferral, found, err := f.hub.inbox.store.ladderDeferralFor(t.Context(), "42", "mgh3326/panewire#77")
	if err != nil {
		t.Fatal(err)
	}
	return deferral, found
}

// queuedPrompts counts the commit-and-push prompts the node was sent.
func (f *escalateFixture) queuedPrompts() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	count := 0
	for _, text := range f.relays {
		if strings.Contains(text, "commit and push your work") {
			count++
		}
	}
	return count
}

// A busy author owes the step: rc 124 deferred with the reason and the window's
// end, no refusal event, and no pane or worktree action.
func TestEscalateAuthorDeferredBusyAnswersDeferredWithoutEvent(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	f.take()
	result := f.call(t, 0)
	if result.Code != "deferred" || result.Reason != "busy" {
		t.Fatalf("a busy author must owe the step: %+v", result)
	}
	if want := clock.Now().Truncate(time.Millisecond).Add(24 * time.Hour).Format(time.RFC3339Nano); result.ExpiresAt != want {
		t.Fatalf("expires_at = %q, want %q (24 h after the first call)", result.ExpiresAt, want)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a deferred call files no event, got %q", texts)
	}
	ops := commandOps(f.take())
	if slices.Contains(ops, "pane.ladder_close") || slices.Contains(ops, "job.mark_lost") || slices.Contains(ops, "worktree.inspect") {
		t.Fatalf("a busy author must not be touched, node ops %v", ops)
	}
	deferral, found := f.owed(t)
	if !found || deferral.State != ladderDeferralWaiting || deferral.Reason != "busy" {
		t.Fatalf("the owed step is not stored: found=%v %+v", found, deferral)
	}
}

// A repeat call for the same step keeps its one window: the first call time and
// the expires_at it was answered with do not move.
func TestEscalateAuthorDeferredRepeatCallKeepsOneWindow(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	before, _ := f.owed(t)
	clock.Advance(time.Hour)
	second := f.call(t, 0)
	after, _ := f.owed(t)
	if second.Code != "deferred" || second.ExpiresAt != first.ExpiresAt {
		t.Fatalf("a repeat call must keep its window: first %+v, second %+v", first, second)
	}
	if after.FirstMS != before.FirstMS {
		t.Fatalf("the first call time moved: %d -> %d", before.FirstMS, after.FirstMS)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a repeat call files no event, got %q", texts)
	}
}

// A clean idle leaves a pane-dependent owed step pending with its original
// window while new owed closes are gated (hk 7934).
func TestEscalateAuthorDeferredStaysPendingWhenThePaneIsIdle(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	original, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.sweep(t, nil)
	if row, found := f.owed(t); !found || row.State != ladderDeferralWaiting || row.FirstMS != original.FirstMS {
		t.Fatalf("idle sweep changed the owed row: %+v (found=%v)", row, found)
	}
	if retry := f.call(t, 0); retry.Code != "pending" {
		t.Fatalf("the clean retry must stay pending: %+v", retry)
	}
}

// A dirty or unpushed author at idle is prompted once to commit and push; a
// second dirty idle sends no second prompt, and nothing is closed over the work.
func TestEscalateAuthorDeferredDirtyOrUnpushedPromptsOnce(t *testing.T) {
	cases := []struct {
		name, outcome, reason string
	}{
		{"dirty", nodeOutcomeDirty, "dirty"},
		{"unpushed", nodePrepareBranchElsewhere, "unpushed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := deferFixture(t)
			f.update(func() { f.prepareOutcome = tc.outcome })
			result := f.call(t, 0)
			if result.Code != "deferred" || result.Reason != tc.reason {
				t.Fatalf("want deferred %s, got %+v", tc.reason, result)
			}
			// The prompt is queued through the relay path when the first dirty
			// idle is seen (the call above).
			eventually(t, 2*time.Second, "the commit-and-push prompt", func() bool { return f.queuedPrompts() == 1 })
			f.take()
			// A second dirty idle: the sweep runs the step again. The tree is
			// still dirty, so the step stays owed and is never closed.
			f.sweep(t, nil)
			if deferral, found := f.owed(t); !found || deferral.State != ladderDeferralWaiting || deferral.Reason != tc.reason {
				t.Fatalf("a dirty author keeps the step owed: found=%v %+v", found, deferral)
			}
			if ops := commandOps(f.take()); slices.Contains(ops, "pane.ladder_close") {
				t.Fatalf("a dirty tree must never be closed, node ops %v", ops)
			}
			time.Sleep(100 * time.Millisecond) // proves nothing more arrives: a second idle queues no second prompt
			if n := f.queuedPrompts(); n != 1 {
				t.Fatalf("want exactly one commit-and-push prompt across two dirty idles, got %d", n)
			}
			if deferral, _ := f.owed(t); !deferral.Prompted {
				t.Fatal("the prompt is not recorded on the owed step")
			}
		})
	}
}

// A question on screen, or a pane that changed before the close, keeps the step owed.
func TestEscalateAuthorDeferredCloseOnPromptOrChangedPaneStaysOwed(t *testing.T) {
	cases := []struct {
		name, refusal, reason string
	}{
		{"question open", nodePaneQuestionOpen, "waiting"},
		{"pane changed", nodePaneChanged, "pane_changed"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := deferFixture(t)
			f.update(func() { f.closeRefusal = tc.refusal })
			result := f.call(t, 0)
			if result.Code != "deferred" || result.Reason != tc.reason || result.AuthorEnded {
				t.Fatalf("want deferred %s before the close, got %+v", tc.reason, result)
			}
			next, _, _ := escalateAuthorJob(f.job)
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
				t.Fatal("the refused close must release the staged successor")
			}
			if texts := f.infoTexts(); len(texts) != 0 {
				t.Fatalf("a deferred close files no event, got %q", texts)
			}
		})
	}
}

// After 24 h the owed step ends with one owner event, deferred_expired, and
// rc 2; a retry answers the same code without another event.
func TestEscalateAuthorDeferredExpiresAfter24Hours(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	f.call(t, 0)
	clock.Advance(24*time.Hour - time.Minute)
	f.sweep(t, nil)
	if deferral, found := f.owed(t); !found || deferral.State != ladderDeferralWaiting {
		t.Fatalf("the step must stay owed inside its window: found=%v %+v", found, deferral)
	}
	clock.Advance(time.Minute)
	f.sweep(t, nil)
	f.awaitInfo(t, "deferred_expired", "busy")
	first := f.call(t, 0)
	if first.Code != "deferred_expired" || first.AuthorEnded {
		t.Fatalf("an expired step answers rc 2 deferred_expired, got %+v", first)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a retry after the end files no second event, got %q", texts)
	}
	if again := f.call(t, 0); again.Code != "deferred_expired" {
		t.Fatalf("a retry answers the same code: %+v", again)
	}
}

// Each final code ends the owed step once: the rc 2 answer, one owner event,
// and the same answer on every retry.
func TestEscalateAuthorDeferredFinalCodes(t *testing.T) {
	cases := []struct {
		name  string
		setup func(f *escalateFixture)
		code  string
	}{
		{"task closed", func(f *escalateFixture) { f.taskState = "completed" }, "task_closed"},
		{"PR closed", func(f *escalateFixture) { f.hkPRState = "closed" }, "task_closed"},
		{"task rebound", func(f *escalateFixture) { f.taskBound = "pw-other-job" }, "job_mismatch"},
		{"author job ended", func(f *escalateFixture) { f.endHolder("quota_stop pool=claude") }, "job_not_live"},
		{"author pane gone", func(f *escalateFixture) { f.paneAbsent = true }, "job_not_live"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := deferFixture(t)
			f.update(func() { f.paneStatus = "working" })
			if result := f.call(t, 0); result.Code != "deferred" {
				t.Fatalf("setup: want a deferred step, got %+v", result)
			}
			f.update(func() { tc.setup(f) })
			f.sweep(t, nil)
			f.awaitInfo(t, tc.code)
			for range 2 {
				got := f.call(t, 0)
				if got.Code != tc.code || got.AuthorEnded {
					t.Fatalf("want rc 2 %s on every call, got %+v", tc.code, got)
				}
			}
			if texts := f.infoTexts(); len(texts) != 0 {
				t.Fatalf("the final code is filed once, got %q", texts)
			}
		})
	}
}

// A later round replaces the owed request and keeps its window; an earlier
// round is refused with deferred_superseded and its event.
func TestEscalateAuthorDeferredLaterRoundSupersedesAndEarlierIsRefused(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	first := f.call(t, 0)
	before, _ := f.owed(t)
	later := f.call(t, 6)
	if later.Code != "deferred" || later.ExpiresAt != first.ExpiresAt {
		t.Fatalf("a later round keeps the window: %+v", later)
	}
	deferral, _ := f.owed(t)
	if deferral.Round != 6 || deferral.FirstMS != before.FirstMS {
		t.Fatalf("the later round must replace the owed round and keep its first call: %+v", deferral)
	}
	earlier := f.call(t, 5)
	if earlier.Code != "deferred_superseded" || earlier.AuthorEnded {
		t.Fatalf("an earlier round is refused: %+v", earlier)
	}
	f.awaitInfo(t, "deferred_superseded")
}

// The 124 answer over HTTP carries the code, the reason and expires_at.
func TestEscalateAuthorDeferredAnswerCarriesExpiresAtOverHTTP(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	request := f.request()
	body := map[string]any{"task": request.Task, "job": request.Job, "pr": request.PR, "round": request.Round, "findings": request.Findings, "grade": request.Grade, "from_profile": request.FromProfile, "from_effort": request.FromEffort, "profile": request.Profile, "effort": request.Effort, "step": request.Step, "consult_seat": request.ConsultSeat}
	status, _, raw := t14HTTP(t, "POST", f.server.URL+"/v1/jobs/escalate-author", t14OperatorToken, body)
	var got hubEscalateAuthorResult
	if status != 200 || json.Unmarshal(raw, &got) != nil {
		t.Fatalf("HTTP %d: %s", status, raw)
	}
	if got.Code != "deferred" || got.Reason != "busy" {
		t.Fatalf("want code deferred reason busy, got %s", raw)
	}
	if want := clock.Now().Truncate(time.Millisecond).Add(24 * time.Hour).Format(time.RFC3339Nano); got.ExpiresAt != want {
		t.Fatalf("expires_at = %q, want %q", got.ExpiresAt, want)
	}
}

// The owed step is a stored row, so it survives a restart: a reopened inbox
// reads the same request, reason, first call time and prompt flag.
func TestEscalateAuthorDeferredRowSurvivesARestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	store, err := openLaneInboxStoreTimed(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.ensureSpawnTasks(); err != nil {
		t.Fatal(err)
	}
	request := hubEscalateAuthorRequest{Task: "42", Job: "pw-task-42", PR: "mgh3326/panewire#77", Round: 5, Findings: "[]", Grade: "A"}
	owed := ladderDeferral{TaskID: "42", PR: "mgh3326/panewire#77", Job: "pw-task-42", Round: 5, Request: request, State: ladderDeferralWaiting, Reason: "dirty", FirstMS: 1000, LastMS: 2000, PromptMS: 1500}
	if err := store.putLadderDeferral(t.Context(), owed); err != nil {
		t.Fatal(err)
	}
	if err := store.markLadderPrompted(t.Context(), "42", "mgh3326/panewire#77", 5); err != nil {
		t.Fatal(err)
	}
	if err := store.close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := openLaneInboxStoreTimed(t, path)
	if err != nil {
		t.Fatal(err)
	}
	if err := reopened.ensureSpawnTasks(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reopened.close() })
	got, found, err := reopened.ladderDeferralFor(t.Context(), "42", "mgh3326/panewire#77")
	if err != nil || !found {
		t.Fatalf("the owed step did not survive a restart: found=%v err=%v", found, err)
	}
	if got.Reason != "dirty" || !got.Prompted || got.FirstMS != 1000 || got.Request.Round != 5 || got.Request.Findings != "[]" {
		t.Fatalf("the restarted row differs: %+v", got)
	}
	pending, err := reopened.openLadderDeferrals(t.Context())
	if err != nil || len(pending) != 1 {
		t.Fatalf("the sweep must find the owed step after a restart: %d %v", len(pending), err)
	}
}

// claimOwedSuccessor claims the successor of the fixture's owed step as the
// ladder step names it, without settling its placement: the stage has gone
// through, the author is lost, and the successor is not placed yet.
func (f *escalateFixture) claimOwedSuccessor(t *testing.T) string {
	t.Helper()
	next, _, _ := escalateAuthorJob(f.job)
	successor, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), next)
	if err != nil {
		t.Fatal(err)
	}
	successor.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	if _, _, err := f.hub.inbox.store.claimSpawn(t.Context(), successor, next, "parent", time.Now()); err != nil {
		t.Fatal(err)
	}
	f.endHolder(fleet.LadderStepEndReason(5, next))
	return next
}

// The owed step's successor is claimed and the task is already rebound to it,
// but its placement has not settled: the owed step answers pending and ends
// nothing (a job_mismatch here would end a step that landed).
func TestEscalateAuthorDeferredPendingLandingIsNotJobMismatch(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	next := f.claimOwedSuccessor(t)
	f.update(func() { f.paneStatus = ""; f.taskBound = next })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	result, err := f.hub.escalateAuthor(ctx, f.request())
	if err != nil || result.Code != "pending" || result.Job != "" {
		t.Fatalf("a claimed successor is pending, not ended: err=%v %+v", err, result)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a pending landing files no end event, got %q", texts)
	}
	if deferral, found := f.owed(t); !found || deferral.State != ladderDeferralWaiting {
		t.Fatalf("the owed step must survive a pending landing: found=%v %+v", found, deferral)
	}
}

// The window is not a reason to end a step whose successor was already staged:
// past 24 h the step still answers its placement, and nothing lapses.
func TestEscalateAuthorDeferredStagedSuccessorPastTheWindowIsNotLapsed(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	next := f.claimOwedSuccessor(t)
	f.update(func() { f.paneStatus = ""; f.taskBound = next })
	clock.Advance(25 * time.Hour)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	result, err := f.hub.escalateAuthor(ctx, f.request())
	if err != nil || result.Code == "deferred_expired" || result.Code == "job_mismatch" {
		t.Fatalf("a placed or placing step must not lapse past its window: err=%v %+v", err, result)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("no lapse event for a step in progress, got %q", texts)
	}
}

// An ended step answers only its own job, or a PR-level code: a call naming
// another job of the chain starts that job's own step.
func TestEscalateAuthorDeferredEndedRowAnswersOnlyItsJob(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	f.update(func() { f.taskBound = "pw-other-job" })
	f.sweep(t, nil)
	f.awaitInfo(t, "job_mismatch")
	// The same job's retry still answers its end while the row stands.
	if again := f.call(t, 0); again.Code != "job_mismatch" {
		t.Fatalf("the same job's retry still answers its end: %+v", again)
	}
	// A job the task does not name is refused against the live binding, and the
	// ended row stays: a stale call cannot drop the answer its own job keeps.
	other := f.request()
	other.Job = "pw-task-42-q1"
	if result, err := f.hub.escalateAuthor(t.Context(), other); err != nil || result.Code != "job_mismatch" {
		t.Fatalf("a job the task does not name is refused: err=%v %+v", err, result)
	}
	if deferral, found := f.owed(t); !found || deferral.State != ladderDeferralEnded {
		t.Fatalf("a refused stale call must keep the ended row: found=%v %+v", found, deferral)
	}
	// Once the task names that job, it runs its own step and the ended row is dropped.
	f.update(func() { f.taskBound = other.Job })
	if result, err := f.hub.escalateAuthor(t.Context(), other); err != nil || result.Code == "job_mismatch" {
		t.Fatalf("the job the task names runs its own step: err=%v %+v", err, result)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the ended row must be dropped for the job the task names")
	}
}

// A refusal on the owed path ends the owed step with its code and keeps its
// row, so its first call time (and window) is not restarted by a later deferral.
func TestEscalateAuthorDeferredRefusalKeepsTheWindow(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	before, _ := f.owed(t)
	f.update(func() { f.paneStatus = ""; f.prepareOutcome = nodeOutcomeGitFailed })
	f.sweep(t, nil)
	deferral, found := f.owed(t)
	if !found || deferral.State != ladderDeferralEnded || deferral.FinalCode != "worktree_unreadable" {
		t.Fatalf("a refusal ends the owed step with its code and keeps the row: found=%v %+v", found, deferral)
	}
	if deferral.FirstMS != before.FirstMS {
		t.Fatalf("the first call time moved: %d -> %d", before.FirstMS, deferral.FirstMS)
	}
	if again := f.call(t, 0); again.Code != "worktree_unreadable" {
		t.Fatalf("a retry answers the same code: %+v", again)
	}
}

// A caller naming another job than the owed step, with a higher round, is
// refused against the live binding before anything is stored: the owed step is
// neither replaced nor ended.
func TestEscalateAuthorDeferredStaleCallerLeavesTheOwedStep(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	stale := f.request()
	stale.Round = 6
	stale.Job = "pw-task-42-q1"
	result, err := f.hub.escalateAuthor(t.Context(), stale)
	if err != nil || result.Code != "job_mismatch" {
		t.Fatalf("a wrong-job caller is refused: err=%v %+v", err, result)
	}
	deferral, found := f.owed(t)
	if !found || deferral.State != ladderDeferralWaiting || deferral.Round != 5 || deferral.Job != f.job {
		t.Fatalf("a wrong-job caller must not replace or end the owed step: found=%v %+v", found, deferral)
	}
}

// A commit-and-push line queued less than ladderPromptInFlight ago is not queued
// again; once that window has passed, a dirty idle queues it again.
func TestEscalateAuthorDeferredPromptInFlightIsNotQueuedAgain(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.prepareOutcome = nodeOutcomeDirty })
	now := clock.Now()
	if err := f.hub.inbox.store.putLadderDeferral(t.Context(), ladderDeferral{
		TaskID: "42", PR: "mgh3326/panewire#77", Job: f.job, Round: 5, Request: f.request(),
		State: ladderDeferralWaiting, Reason: "dirty", FirstMS: now.UnixMilli(), LastMS: now.UnixMilli(), PromptMS: now.UnixMilli(),
	}); err != nil {
		t.Fatal(err)
	}
	f.sweep(t, nil)
	time.Sleep(100 * time.Millisecond) // proves nothing is queued while the line is in flight
	if n := f.queuedPrompts(); n != 0 {
		t.Fatalf("a line in flight must not be queued again, got %d", n)
	}
	clock.Advance(ladderPromptInFlight + time.Second)
	f.sweep(t, nil)
	eventually(t, 2*time.Second, "the commit-and-push line after the window", func() bool { return f.queuedPrompts() == 1 })
}

func TestEscalateAuthorDeferredExpiredStage(t *testing.T) {
	for _, mode := range []string{"call", "sweep", "window", "window_unknown_call", "window_unknown_sweep"} {
		t.Run(mode, func(t *testing.T) {
			f, clock := deferFixture(t)
			clock.Advance(clock.Now().Truncate(time.Second).Add(500 * time.Millisecond).Sub(clock.Now()))
			f.update(func() { f.paneStatus = "working" })
			first := f.call(t, 0)
			if first.Code != "deferred" {
				t.Fatalf("setup: want a deferred step, got %+v", first)
			}
			before, _ := f.owed(t)
			f.update(func() { f.paneStatus = "" })
			next, _, _ := escalateAuthorJob(f.job)
			request := f.request()
			holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
			if err != nil {
				t.Fatal(err)
			}
			successor, err := escalateAuthorSubmission(holder.Request, request, next)
			if err != nil {
				t.Fatal(err)
			}
			successor.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: request.Round, PR: request.PR, Profile: request.Profile, Effort: request.Effort}
			stage, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), successor, next, "parent", clock.Now(), holder.Request.RequestID, "42:implementer", "staged", "")
			if err != nil {
				t.Fatal(err)
			}
			if strings.HasPrefix(mode, "window") {
				deadline, err := time.Parse(time.RFC3339, first.ExpiresAt)
				if err != nil {
					t.Fatal(err)
				}
				clock.Advance(deadline.Sub(clock.Now()))
			} else {
				clock.Advance(stage.Deadline.Sub(clock.Now()) + time.Second)
			}

			switch mode {
			case "sweep":
				f.update(func() { f.taskFailAfter, f.taskReads = 1, 1 })
				f.hub.expireStagedLadderSteps(t.Context())
				f.sweep(t, nil)
				f.update(func() { f.taskFailAfter = 0 })
			case "window", "window_unknown_call", "window_unknown_sweep":
				if mode != "window" {
					f.update(func() { f.panesUnknown = true })
				}
				if mode == "window_unknown_sweep" {
					f.hub.expireStagedLadderSteps(t.Context())
					if row, found := f.owed(t); !found || row.State != ladderDeferralEnded || row.FinalCode != deferredExpiredCode {
						t.Fatalf("the sweep must settle the expired window despite the unknown pane, got %+v", row)
					}
				}
				if got := f.call(t, 0); got.Code != "deferred_expired" || got.AuthorEnded {
					t.Fatalf("at the window end, want deferred_expired, got %+v", got)
				}
			default:
				if got := f.call(t, 0); got.Code != "deferred" || got.Reason != "stage_expired" || got.ExpiresAt != first.ExpiresAt || got.AuthorEnded {
					t.Fatalf("want deferred stage_expired with expires_at %s, got %+v", first.ExpiresAt, got)
				}
			}

			_, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer")
			if err != nil || job != f.job {
				t.Fatalf("role must be restored to %s, got %q err=%v", f.job, job, err)
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
				t.Fatal("the expired stage remains")
			}
			if strings.HasPrefix(mode, "window") {
				f.sweep(t, nil)
				if got := f.call(t, 0); got.Code != "deferred_expired" {
					t.Fatalf("a clean idle after expiry must stay expired, got %+v", got)
				}
				return
			}
			after, found := f.owed(t)
			if !found || after.State != ladderDeferralWaiting || after.Reason != "stage_expired" || after.FirstMS != before.FirstMS {
				t.Fatalf("want the original window with reason stage_expired, got %+v", after)
			}
			if texts := f.infoTexts(); len(texts) != 0 {
				t.Fatalf("stage expiry files no final event, got %q", texts)
			}

			f.sweep(t, nil)
			if got := f.call(t, 0); got.Code != "pending" {
				t.Fatalf("the next clean idle must stay pending while a close is needed: %+v", got)
			}
			restaged, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
			if err != nil || restaged.Status != "staged" || stagedLadderClose(restaged) != nil {
				t.Fatalf("want an unbound restaged successor, got %+v err=%v", restaged, err)
			}
		})
	}
}

func TestEscalateAuthorDeferredExpiryRollsBackIfReasonWriteFails(t *testing.T) {
	f, clock := deferFixture(t)
	f.completeAuthorRecord(t)
	f.update(func() { f.paneStatus = "working" })
	if got := f.call(t, 0); got.Code != deferredCode {
		t.Fatalf("setup: want a deferred step, got %+v", got)
	}
	before, _ := f.owed(t)
	f.stageCompletedSuccessor(t, false)
	f.update(func() { f.paneStatus = "" })
	clock.Advance(10 * time.Minute)
	db := f.hub.inbox.store.db
	if _, err := db.Exec(`CREATE TRIGGER reject_expiry_reason BEFORE UPDATE ON ladder_deferred_steps WHEN NEW.reason = 'stage_expired' BEGIN SELECT RAISE(ABORT, 'expiry write failed'); END`); err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatal("the deferral update must fail")
	}
	next := f.job + "-l1"
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err != nil || stage.Status != "staged" {
		t.Fatalf("stage withdrawal must roll back, got %q err=%v", stage.Status, err)
	}
	if _, err := db.Exec(`DROP TRIGGER reject_expiry_reason`); err != nil {
		t.Fatal(err)
	}
	if got := f.call(t, 0); got.Code != deferredCode || got.Reason != "stage_expired" {
		t.Fatalf("retry must settle the expiry, got %+v", got)
	}
	if after, found := f.owed(t); !found || after.FirstMS != before.FirstMS || after.Reason != "stage_expired" {
		t.Fatalf("retry must persist stage_expired within the original window, got %+v", after)
	}
}

func TestEscalateAuthorStagedHeadMoved(t *testing.T) {
	for _, mode := range []string{"owed", "non-owed"} {
		t.Run(mode, func(t *testing.T) {
			f, clock := deferFixture(t)
			var first hubEscalateAuthorResult
			var original ladderDeferral
			if mode == "owed" {
				f.update(func() { f.paneStatus = "working" })
				first = f.call(t, 0)
				if first.Code != "deferred" {
					t.Fatalf("want step owed initially, got %+v", first)
				}
				original, _ = f.owed(t)
				f.update(func() { f.paneStatus = "" })
			}
			request := f.request()
			holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
			if err != nil {
				t.Fatal(err)
			}
			next := f.job + "-l1"
			successor, err := escalateAuthorSubmission(holder.Request, request, next)
			if err != nil {
				t.Fatal(err)
			}
			successor.Repository.Checkout.Sha = strings.Repeat("a", 40)
			successor.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: request.Round, PR: request.PR}
			if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), successor, next, "parent", clock.Now(), holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
				t.Fatal(err)
			}
			// The node now reports b... as the clean pushed head.
			got, commands := f.escalate(t, nil)
			if mode == "owed" {
				if got.Code != "deferred" || got.Reason != "head_moved" || got.ExpiresAt != first.ExpiresAt || got.AuthorEnded {
					t.Fatalf("want deferred head_moved with expires_at %s, got %+v", first.ExpiresAt, got)
				}
				row, found := f.owed(t)
				if !found || row.FirstMS != original.FirstMS || row.State != ladderDeferralWaiting || row.Reason != "head_moved" {
					t.Fatalf("want original owed window with head_moved, got %+v", row)
				}
			} else if got.Code != "worktree_unreadable" || got.Reason != "the staged checkout changed" || got.ExpiresAt != "" || got.AuthorEnded {
				t.Fatalf("want final worktree_unreadable, got %+v", got)
			}
			if ops := commandOps(commands); !slices.Equal(ops, []string{"agents.list", "worktree.inspect"}) {
				t.Fatalf("only the pane and checkout may be inspected: %v", ops)
			}
			_, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer")
			if err != nil || job != f.job {
				t.Fatalf("want role restored to %s, got %q err=%v", f.job, job, err)
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
				t.Fatal("the stale stage remains")
			}
			if mode == "owed" {
				f.sweep(t, nil)
				if got := f.call(t, 0); got.Code != "pending" {
					t.Fatalf("the next clean idle must stay pending while a close is needed: %+v", got)
				}
				restaged, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
				if err != nil || stagedLadderClose(restaged) != nil || restaged.Request.Repository.Checkout.Sha != strings.Repeat("b", 40) {
					t.Fatalf("want unbound successor pinned to new head, got %+v, err=%v", restaged, err)
				}
			}
		})
	}
}
