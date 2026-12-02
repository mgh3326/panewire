package panewire

import (
	"context"
	"errors"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A hand-over that moves the task to the caller ends the owed step of the old
// holder (job_mismatch, one event) and the caller runs its own step: the call is
// not answered from the old holder's row.
func TestEscalateAuthorDeferredHandOverGetsItsOwnStep(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	holder := f.job + "-q1"
	f.update(func() { f.paneStatus = ""; f.taskBound = holder })
	caller := f.request()
	caller.Job = holder
	result, err := f.hub.escalateAuthor(t.Context(), caller)
	if err != nil || result.Code == "job_mismatch" || result.Code == "deferred" {
		t.Fatalf("the new holder must run its own step, not be answered from the old row: err=%v %+v", err, result)
	}
	f.awaitInfo(t, "job_mismatch")
	if _, found := f.owed(t); found {
		t.Fatal("the old holder's ended row must be dropped for the new holder's step")
	}
}

// After the window of the old holder has lapsed, the task's new holder still
// gets its own step: deferred_expired answers the job it ended for, not the PR.
func TestEscalateAuthorDeferredExpiredRowDoesNotAnswerTheNewHolder(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	clock.Advance(escalateDeferWindow)
	f.sweep(t, nil)
	f.awaitInfo(t, "deferred_expired")
	holder := f.job + "-q1"
	f.update(func() { f.taskBound = holder })
	caller := f.request()
	caller.Job = holder
	result, err := f.hub.escalateAuthor(t.Context(), caller)
	if err != nil || result.Code == "deferred_expired" {
		t.Fatalf("an expired row must not answer the new holder: err=%v %+v", err, result)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the expired row of the old holder must be dropped")
	}
}

// An ended step whose owner notice is owed is sent by the next sweep, once, and
// then answers its code. This is the restart between the end and the notice: the
// row holds the final code, and nothing else has been sent.
func TestEscalateAuthorDeferredNoticeOwedAfterARestartIsSentOnce(t *testing.T) {
	f, _ := deferFixture(t)
	request := f.request()
	notice := ladderDeferral{
		TaskID: "42", PR: "mgh3326/panewire#77", Job: f.job, Round: 5, Request: request,
		State: ladderDeferralNotice, FinalCode: "job_mismatch", Reason: "the task is rebound to pw-other-job",
		FirstMS: f.hub.now().UnixMilli(), LastMS: f.hub.now().UnixMilli(),
	}
	if err := f.hub.inbox.store.putLadderDeferral(t.Context(), notice); err != nil {
		t.Fatal(err)
	}
	// infoTexts drains the design lane's events, so the count is kept here.
	events := 0
	f.sweep(t, nil)
	eventually(t, 2*time.Second, "the owed notice", func() bool {
		events += len(f.infoTexts())
		return events >= 1
	})
	deferral, found := f.owed(t)
	if !found || deferral.State != ladderDeferralEnded || deferral.FinalCode != "job_mismatch" {
		t.Fatalf("the notice is recorded and the step ends: found=%v %+v", found, deferral)
	}
	f.sweep(t, nil)
	if again := f.call(t, 0); again.Code != "job_mismatch" {
		t.Fatalf("a retry answers the stored code: %+v", again)
	}
	events += len(f.infoTexts())
	if events != 1 {
		t.Fatalf("the owed notice is sent once, got %d events", events)
	}
}

// A later round while the owed step's successor is placing attaches to that
// step: the stored round is kept and the step answers its own placement.
func TestEscalateAuthorDeferredLaterRoundAttachesToAPlacingStep(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	next := f.claimOwedSuccessor(t)
	f.update(func() { f.paneStatus = ""; f.taskBound = next })
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	later := f.request()
	later.Round = 6
	result, err := f.hub.escalateAuthor(ctx, later)
	if err != nil || result.Code != "pending" {
		t.Fatalf("a later round answers the placing step as pending: err=%v %+v", err, result)
	}
	deferral, found := f.owed(t)
	if !found || deferral.Round != 5 || deferral.Request.Round != 5 {
		t.Fatalf("the placing step keeps its round: found=%v %+v", found, deferral)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a later round must not file a refusal for the placing step, got %q", texts)
	}
}

// The quota gate refusing the computed rung for now defers the step with reason
// placement: no close, no event, the stage withdrawn. The sweep plans the same
// rung again and lands it once the gate admits it.
func TestEscalateAuthorDeferredQuotaPlacementRefusalDefers(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "" })
	admit := f.hub.ladderPlan
	f.hub.ladderPlan = func(context.Context, fleet.Submission) error {
		return errors.New("account_busy_near_weekly_limit account=acct job=pw-task-42")
	}
	result := f.call(t, 0)
	if result.Code != "deferred" || result.Reason != deferReasonPlacement || result.AuthorEnded {
		t.Fatalf("a quota-gate placement refusal defers the step: %+v", result)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a deferred placement files no event, got %q", texts)
	}
	next, _, _ := escalateAuthorJob(f.job)
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
		t.Fatal("the deferred placement must withdraw its staged successor")
	}
	if deferral, found := f.owed(t); !found || deferral.State != ladderDeferralWaiting || deferral.Reason != deferReasonPlacement {
		t.Fatalf("the owed step is stored with reason placement: found=%v %+v", found, deferral)
	}
	f.hub.ladderPlan = admit
	f.sweep(t, nil)
	retry := f.call(t, 0)
	if retry.Code != "pending" {
		t.Fatalf("the admitted rung stays pending while it needs a close: %+v", retry)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil || stage.Status != "staged" || stagedLadderClose(stage) != nil {
		t.Fatalf("want the same rung restaged without a binding, got %+v err=%v", stage, err)
	}
}

// A placement refusal that is not the quota gate's stays final, as before.
func TestEscalateAuthorPlacementRefusalOtherThanTheGateStaysFinal(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "" })
	f.hub.ladderPlan = func(context.Context, fleet.Submission) error {
		return errors.New("no candidate seat is admitted for this rung")
	}
	result := f.call(t, 0)
	if result.Code == "deferred" || result.Code == "" {
		t.Fatalf("a non-transient placement refusal must not defer: %+v", result)
	}
}

// A sweep that listed an owed step and then finds it gone (landed or ended by a
// call meanwhile) runs nothing from its listed copy: no new deferral is created.
func TestEscalateAuthorDeferredSweepReadsTheRowUnderTheLock(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	if err := f.hub.inbox.store.deleteLadderDeferral(t.Context(), "42", "mgh3326/panewire#77"); err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	if err := f.hub.resumeLadderDeferral(t.Context(), "42", "mgh3326/panewire#77"); err != nil {
		t.Fatal(err)
	}
	if _, found := f.owed(t); found {
		t.Fatal("a sweep must not re-create a step that was already gone")
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a gone step files no event, got %q", texts)
	}
}

// A hand-over that finds the task closed ends the owed step as task_closed, and
// that end is the one every later call gets: the row is kept with its final
// code, the caller does not start a step of its own, and no second event is filed.
func TestEscalateAuthorDeferredTaskClosedHandOverKeepsItsEnd(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(*escalateFixture)
	}{
		{name: "task closed", close: func(f *escalateFixture) { f.taskState = "completed" }},
		{name: "PR closed", close: func(f *escalateFixture) { f.hkPRState = "closed" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, _ := deferFixture(t)
			f.update(func() { f.paneStatus = "working" })
			if result := f.call(t, 0); result.Code != "deferred" {
				t.Fatalf("setup: want a deferred step, got %+v", result)
			}
			holder := f.job + "-q1"
			f.update(func() { f.paneStatus = ""; f.taskBound = holder; tc.close(f) })
			caller := f.request()
			caller.Job = holder
			result, err := f.hub.escalateAuthor(t.Context(), caller)
			if err != nil || result.Code != "task_closed" {
				t.Fatalf("the closure answers task_closed: err=%v %+v", err, result)
			}
			deferral, found := f.owed(t)
			if !found || deferral.State != ladderDeferralEnded || deferral.FinalCode != "task_closed" {
				t.Fatalf("the end must be kept with its final code: found=%v %+v", found, deferral)
			}
			var texts []string
			eventually(t, 2*time.Second, "the task_closed event", func() bool {
				texts = append(texts, f.infoTexts()...)
				return len(texts) >= 1
			})
			if again := f.call(t, 0); again.Code != "task_closed" {
				t.Fatalf("a retry answers the kept end: %+v", again)
			}
			texts = append(texts, f.infoTexts()...)
			if len(texts) != 1 {
				t.Fatalf("the end is filed once, got %q", texts)
			}
		})
	}
}

// The stored reason is bounded to the width of the MySQL column that holds it,
// and the migration that widens that column is the one the bound names.
func TestLadderDeferredReasonIsBoundedToTheMySQLColumn(t *testing.T) {
	raw, err := hubMySQLMigrations.ReadFile("hub_mysql_migrations/0051_ladder_deferred_reason_width.sql")
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`MODIFY reason VARCHAR\((\d+)\)`).FindSubmatch(raw)
	if match == nil {
		t.Fatal("migration 0051 must widen ladder_deferred_steps.reason")
	}
	width, err := strconv.Atoi(string(match[1]))
	if err != nil || width < ladderDeferralReasonLimit {
		t.Fatalf("the MySQL reason column is %s, the bound is %d", match[1], ladderDeferralReasonLimit)
	}

	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != "deferred" {
		t.Fatalf("setup: want a deferred step, got %+v", result)
	}
	deferral, _ := f.owed(t)
	long := strings.Repeat("é", 2000)
	if _, err := f.hub.endLadderDeferral(t.Context(), deferral, "job_mismatch", long); err != nil {
		t.Fatal(err)
	}
	got, found := f.owed(t)
	if !found || len(got.Reason) > ladderDeferralReasonLimit || !utf8.ValidString(got.Reason) {
		t.Fatalf("the stored reason must be bounded and valid UTF-8: found=%v len=%d", found, len(got.Reason))
	}
}
