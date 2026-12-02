package panewire

import (
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"
)

// Crash and retry points of a bound settlement (hk 7982; consult-7934-ss
// "Contract / PR B" item 3). The release, the role and the owed or notice row
// commit together: a crash before the commit leaves every one of them as it was
// and a retry settles the same way; a crash after it leaves a durable result
// whose logical event is still owed, and a retry delivers it once.

var errSimulatedCrash = errors.New("simulated crash")

func crashOnce(hook *func() error) {
	fired := false
	*hook = func() error {
		if fired {
			return nil
		}
		fired = true
		return errSimulatedCrash
	}
}

// committedOwedStage is an owed step whose close binding is committed: a base
// binding (no cutoff, no scope) over the stage of a busy author's deferred step,
// with the owed row still waiting.
func committedOwedStage(t *testing.T, job string) (*ladderCloseFixture, *deferClock, ladderDeferral, string) {
	t.Helper()
	f := newLadderCloseFixture(t, job, true)
	f.extend(true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != deferredCode {
		t.Fatalf("setup: %+v", result)
	}
	row, _ := f.owed(t)
	id := f.stageUnboundSuccessor(t, clock.Now())
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), id, f.baseBinding(t)); err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneStatus = "" })
	clock.Advance(10 * time.Minute)
	f.take()
	return f, clock, row, id
}

// A crash inside the release transaction leaves the stage, the role and the
// owed row as they were, with no event; the retry releases once.
func TestBoundSettlementCrashBeforeTheReleaseCommitLeavesEverythingAsItWas(t *testing.T) {
	f, _, row, id := committedOwedStage(t, "pw-task-7982-crash-before")
	f.fenceAnswer = nodeLadderFenced
	crashOnce(&f.hub.ladderInCommit)
	if result, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatalf("the crash must surface: %+v", result)
	}
	stage, err := f.hub.inbox.store.spawnTask(t.Context(), id)
	if err != nil || stage.Status != "staged" || stagedLadderClose(stage) == nil {
		t.Fatalf("the stage must be untouched: %+v err=%v", stage, err)
	}
	if got, found := f.owed(t); !found || got != row {
		t.Fatalf("the owed row must be untouched: %+v found=%v want %+v", got, found, row)
	}
	if got := outcomeOf(t, f); got.role != f.job+"-l1" || len(got.events) != 0 {
		t.Fatalf("the role stays with the stage and nothing was filed: %v", got)
	}
	f.take()
	result, err := f.hub.escalateAuthor(t.Context(), f.request())
	if err != nil || result.Code != "pane_not_closed" {
		t.Fatalf("the retry settles: %+v err=%v", result, err)
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || !slices.Equal(got.events, []string{"preflight:pane_not_closed"}) {
		t.Fatalf("one release, the author's role back and one event: %v", got)
	}
}

// A crash after the release is durable and before its notice is delivered
// leaves the owed row as a notice row; the next sweep delivers the one event
// and a second sweep delivers nothing more.
func TestBoundSettlementCrashBeforeNoticeDeliveryIsRetriedOnce(t *testing.T) {
	f, _, row, id := committedOwedStage(t, "pw-task-7982-crash-after")
	f.fenceAnswer = nodeLadderFenced
	crashOnce(&f.hub.ladderAfterCommit)
	if result, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatalf("the crash must surface: %+v", result)
	}
	if _, err := f.hub.inbox.store.spawnTask(t.Context(), id); err == nil {
		t.Fatal("the release was durable: the stage must be gone")
	}
	notice, found := f.owed(t)
	if !found || notice.State != ladderDeferralNotice || notice.FirstMS != row.FirstMS || notice.FinalCode != "pane_not_closed" {
		t.Fatalf("the committed result is a notice row for the same step: %+v found=%v", notice, found)
	}
	if got := outcomeOf(t, f); got.role != f.job || len(got.events) != 0 {
		t.Fatalf("the role is back and the event is still owed: %v", got)
	}
	f.hub.resumeDeferredLadderSteps(t.Context())
	f.hub.resumeDeferredLadderSteps(t.Context())
	if got := outcomeOf(t, f); !slices.Equal(got.events, []string{"preflight:pane_not_closed"}) {
		t.Fatalf("the sweep delivers the notice once: %v", got)
	}
	if ended, found := f.owed(t); !found || ended.State != ladderDeferralEnded {
		t.Fatalf("the row ends after delivery: %+v found=%v", ended, found)
	}
}

// A crash after the CAS accepted the stage leaves the owed row and the
// reservation in place; the retry finishes the placement outcome: one rebind,
// the row cleared and the successor holding the role.
func TestBoundSettlementCrashAfterActivationFinishesOnRetry(t *testing.T) {
	f, _, row, id := committedOwedStage(t, "pw-task-7982-crash-activate")
	f.explicitRebind = true
	f.fenceAnswer = nodeLadderClosed
	crashOnce(&f.hub.ladderAfterCommit)
	if result, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatalf("the crash must surface: %+v", result)
	}
	stage, err := f.hub.inbox.store.spawnTask(t.Context(), id)
	if err != nil || stage.Status == "staged" {
		t.Fatalf("the CAS was durable: %+v err=%v", stage, err)
	}
	if got, found := f.owed(t); !found || got != row {
		t.Fatalf("the owed row must stay until the placement outcome: %+v found=%v want %+v", got, found, row)
	}
	if len(f.rebindArgs) != 0 {
		t.Fatalf("nothing is rebound before the placement outcome: %v", f.rebindArgs)
	}
	f.take()
	result, _ := f.escalate(t, &placedAnywhere)
	if result.Job != f.job+"-l1" {
		t.Fatalf("the retry finishes the handoff: %+v", result)
	}
	if len(f.rebindArgs) != 4 || f.rebindArgs[2] != f.job+"-l1" {
		t.Fatalf("one rebind to the successor: %v", f.rebindArgs)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the owed row must end with the placement outcome")
	}
	if got := outcomeOf(t, f); got.stage != "accepted" || got.role != f.job+"-l1" {
		t.Fatalf("the successor holds the role: %v", got)
	}
}

// committedOwedEndedStage is an owed step whose author has since completed and
// whose pane is gone: the stage is staged for a role that was already free, with
// a base binding whose fence answers gone.
func committedOwedEndedStage(t *testing.T, job string) (*ladderCloseFixture, ladderDeferral, string) {
	t.Helper()
	f := newLadderCloseFixture(t, job, true)
	f.extend(true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != deferredCode {
		t.Fatalf("setup: %+v", result)
	}
	row, _ := f.owed(t)
	f.update(func() { f.paneStatus = "" })
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, false)
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), stage.Request.RequestID, f.baseBinding(t)); err != nil {
		t.Fatal(err)
	}
	f.update(func() { f.paneAbsent = true })
	f.fenceAnswer = nodeLadderGone
	clock.Advance(10 * time.Minute)
	f.take()
	return f, row, stage.Request.RequestID
}

// An owed step whose author ended on its own (a completed author whose pane is
// gone) leaves no row once its one event is out, and not before: a crash after
// the release commit keeps the row, and the next sweep delivers the event once.
func TestBoundSettlementCrashAfterAnEndedAuthorsReleaseStillDeliversTheEvent(t *testing.T) {
	f, row, id := committedOwedEndedStage(t, "pw-task-7982-crash-ended")
	crashOnce(&f.hub.ladderAfterCommit)
	if result, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatalf("the crash must surface: %+v", result)
	}
	if _, err := f.hub.inbox.store.spawnTask(t.Context(), id); err == nil {
		t.Fatal("the release was durable: the stage must be gone")
	}
	notice, found := f.owed(t)
	if !found || notice.State != ladderDeferralNotice || notice.FinalCode != "parent_ended" || notice.FirstMS != row.FirstMS {
		t.Fatalf("the owed row is the notice of the undelivered event: %+v found=%v", notice, found)
	}
	if got := outcomeOf(t, f); len(got.events) != 0 {
		t.Fatalf("the event is still owed: %v", got)
	}
	f.take()
	f.hub.resumeDeferredLadderSteps(t.Context())
	f.hub.resumeDeferredLadderSteps(t.Context())
	if got := outcomeOf(t, f); !slices.Equal(got.events, []string{"ended:parent_ended"}) {
		t.Fatalf("the sweep delivers the one event: %v", got)
	}
	if _, found := f.owed(t); found {
		t.Fatal("the row ends with its delivered event")
	}
}

// Without a crash the same step answers parent_ended once and leaves no row.
func TestBoundSettlementEndedAuthorDeliversOnceAndLeavesNoRow(t *testing.T) {
	f, _, _ := committedOwedEndedStage(t, "pw-task-7982-ended")
	result, err := f.hub.escalateAuthor(t.Context(), f.request())
	if err != nil || result.Code != "parent_ended" {
		t.Fatalf("the author ended: %+v err=%v", result, err)
	}
	if _, found := f.owed(t); found {
		t.Fatal("no owed row survives an ended author")
	}
	f.hub.resumeDeferredLadderSteps(t.Context())
	if got := outcomeOf(t, f); got.stage != "released" || got.role != "" || !slices.Equal(got.events, []string{"ended:parent_ended"}) {
		t.Fatalf("one event, the role free: %v", got)
	}
}

// A recoverable refusal keeps the step owed with its original window: a crash
// inside the transaction changes nothing, and the retry records the deferral
// once, under the same cutoff.
func TestBoundSettlementCrashDuringARecoverableDeferralKeepsTheWindow(t *testing.T) {
	f, _, row, id := committedOwedStage(t, "pw-task-7982-crash-defer")
	f.fenceAnswer = nodeLadderRefused
	f.extraReplyOverride(t, func(op string) map[string]any {
		if op == nodeCommandLadderFence {
			return map[string]any{"result": nodeLadderCloseResult{State: nodeLadderRefused, Reason: nodePaneChanged}}
		}
		return nil
	})
	crashOnce(&f.hub.ladderInCommit)
	if result, err := f.hub.escalateAuthor(t.Context(), f.request()); err == nil {
		t.Fatalf("the crash must surface: %+v", result)
	}
	if stage, err := f.hub.inbox.store.spawnTask(t.Context(), id); err != nil || stage.Status != "staged" {
		t.Fatalf("the stage must be untouched: %+v err=%v", stage, err)
	}
	if got, _ := f.owed(t); got != row {
		t.Fatalf("the owed row must be untouched: %+v want %+v", got, row)
	}
	f.take()
	result, err := f.hub.escalateAuthor(t.Context(), f.request())
	if err != nil || result.Code != deferredCode {
		t.Fatalf("the retry keeps the step owed: %+v err=%v", result, err)
	}
	kept, found := f.owed(t)
	if !found || kept.State != ladderDeferralWaiting || kept.FirstMS != row.FirstMS || !kept.deadline().Equal(row.deadline()) {
		t.Fatalf("the original window must survive: %+v want first=%d", kept, row.FirstMS)
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || len(got.events) != 0 {
		t.Fatalf("a deferral releases the stage, restores the author and files nothing: %v", got)
	}
}

// extraReplyOverride answers an op before the fixture's own handler.
func (f *ladderCloseFixture) extraReplyOverride(t *testing.T, answer func(op string) map[string]any) {
	t.Helper()
	inner := f.extraReply
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		if reply := answer(op); reply != nil {
			return reply
		}
		return inner(op, command)
	}
}
