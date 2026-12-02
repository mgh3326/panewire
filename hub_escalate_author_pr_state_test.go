package panewire

import (
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func assertLadderAuthorKeepsRole(t *testing.T, f *escalateFixture, ops []string) {
	t.Helper()
	for _, op := range []string{nodeCommandLadderClose, "pane.close", "job.mark_lost"} {
		if slices.Contains(ops, op) {
			t.Fatalf("refused or pending step sent %s: %v", op, ops)
		}
	}
	next, _, _ := escalateAuthorJob(f.job)
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next); err == nil {
		t.Fatalf("no successor row may remain: %+v", stage.Status)
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
		t.Fatalf("the author keeps its role: job=%q err=%v", job, err)
	}
}

// The incident (auto_trader#2904): a step deferred as `waiting`, then the PR
// closes while its task stays open and still names the author. The next sweep,
// with the author now idle and closable, must end the step instead of landing it.
func TestEscalateAuthorOwedStepEndsWhenHKRecordsThePRClosed(t *testing.T) {
	for _, state := range []string{"closed", "merged"} {
		t.Run(state, func(t *testing.T) {
			f, clock := deferFixture(t)
			f.update(func() { f.closeRefusal = nodePaneQuestionOpen })
			if result := f.call(t, 0); result.Code != "deferred" || result.Reason != "waiting" {
				t.Fatalf("setup: want deferred waiting, got %+v", result)
			}
			f.take()
			// The question is answered and the pane is idle: the base lands the step here.
			f.update(func() { f.closeRefusal = ""; f.hkPRState = state })
			f.sweep(t, nil)
			assertLadderAuthorKeepsRole(t, f, commandOps(f.take()))
			deferral, found := f.owed(t)
			if !found || deferral.State != ladderDeferralEnded || deferral.FinalCode != "task_closed" {
				t.Fatalf("the owed step must be ended as task_closed: found=%v %+v", found, deferral)
			}
			var notices []string
			eventually(t, 2*time.Second, "the PR closure event", func() bool {
				notices = append(notices, f.infoTexts()...)
				return len(notices) != 0
			})
			if len(notices) != 1 || !strings.Contains(notices[0], "task_closed") || !strings.Contains(notices[0], "the PR is "+state) {
				t.Fatalf("want one owner event naming the %s PR, got %q", state, notices)
			}
			// A later resume or expiry pass changes nothing, and a retry answers the same code.
			clock.Advance(25 * time.Hour)
			f.sweep(t, nil)
			f.hub.expireStagedLadderSteps(t.Context())
			for range 2 {
				if got := f.call(t, 0); got.Code != "task_closed" || got.AuthorEnded {
					t.Fatalf("want task_closed on every retry, got %+v", got)
				}
			}
			assertLadderAuthorKeepsRole(t, f, commandOps(f.take()))
			if after, found := f.owed(t); !found || after.State != deferral.State || after.FinalCode != deferral.FinalCode || after.Reason != deferral.Reason {
				t.Fatalf("later calls changed the ended row: found=%v %+v", found, after)
			}
			if texts := f.infoTexts(); len(texts) != 0 {
				t.Fatalf("the end is filed once, got %q", texts)
			}
		})
	}
}

// A fresh call for a PR hk already records as closed stages nothing durable
// and closes nothing: the gate before the close binding refuses it.
func TestEscalateAuthorFreshCallForAClosedPRIsRefusedBeforeTheClose(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-81")
	f.update(func() { f.hkPRState = "closed" })
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "task_closed" || result.AuthorEnded || result.Reason != "the PR is closed" {
		t.Fatalf("result=%+v", result)
	}
	assertLadderAuthorKeepsRole(t, f, commandOps(commands))
	if texts := f.infoTexts(); len(texts) != 1 || !strings.Contains(texts[0], "task_closed") {
		t.Fatalf("the refusal is filed once: %v", texts)
	}
}

// A bound stage (the close binding committed, its reply lost) is settled by the
// existing bound settlement: with the PR closed it is released, never activated.
func TestEscalateAuthorBoundStageIsReleasedWhenThePRClosed(t *testing.T) {
	for _, fence := range []string{nodeLadderFenced, nodeLadderClosed} {
		t.Run(fence, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-task-81")
			f.closeLost = true
			f.fenceAnswer = nodeLadderUnknown
			if result, _ := f.escalate(t, nil); result.Code != "pending" {
				t.Fatalf("the lost close reply must leave the stage: %+v", result)
			}
			f.awaitInfo(t, "unresolved")
			staged, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil || staged.Status != "staged" || stagedLadderClose(staged) == nil {
				t.Fatalf("setup: want a bound stage: %+v err=%v", staged, err)
			}
			f.update(func() { f.hkPRState = "closed"; f.fenceAnswer = fence; f.paneAbsent = fence == nodeLadderClosed })
			result, commands := f.escalate(t, &placedAnywhere)
			if result.Code != "task_closed" {
				t.Fatalf("result=%+v", result)
			}
			ops := commandOps(commands)
			if slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, "job.mark_lost") {
				t.Fatalf("settlement of a closed PR sends no close and marks nothing lost: %v", ops)
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
				t.Fatal("the bound stage must be released, never accepted")
			}
			if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
				t.Fatalf("the live holder's role must be restored: job=%q err=%v", job, err)
			}
			if texts := f.infoTexts(); len(texts) != 1 || !strings.Contains(texts[0], "task_closed") {
				t.Fatalf("one event names the end: %v", texts)
			}
		})
	}
}

// An unreadable change list is a retry, like an unreadable binding: nothing is
// closed, nothing is released and nothing is filed.
func TestEscalateAuthorUnreadablePRStateIsPending(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-81")
	f.update(func() { f.hkPRFail = true })
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "pending" || result.Reason != "the PR's state is unreadable; retry" {
		t.Fatalf("result=%+v", result)
	}
	assertLadderAuthorKeepsRole(t, f, commandOps(commands))
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a retry files nothing: %v", texts)
	}
}

func TestEscalateAuthorUnboundStageWithUnreadableThenClosedPR(t *testing.T) {
	f, clock := deferFixture(t)
	ctx := t.Context()
	request := f.request()
	holder, err := f.hub.inbox.store.latestSpawnForJob(ctx, f.job)
	if err != nil {
		t.Fatal(err)
	}
	next := f.job + "-l1"
	successor, err := escalateAuthorSubmission(holder.Request, request, next)
	if err != nil {
		t.Fatal(err)
	}
	successor.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: request.Round, PR: request.PR}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(ctx, successor, next, "parent", clock.Now(), holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}

	f.update(func() { f.hkPRFail = true })
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "pending" || result.Reason != "the PR's state is unreadable; retry" || len(commands) != 0 {
		t.Fatalf("unreadable PR state must stop before node work: result=%+v ops=%v", result, commandOps(commands))
	}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(ctx, next); err != nil || stage.Status != "staged" || stagedLadderClose(stage) != nil {
		t.Fatalf("the unbound stage must stay staged: %+v err=%v", stage, err)
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(ctx, "42:implementer"); err != nil || job != next {
		t.Fatalf("the staged successor must keep its role: job=%q err=%v", job, err)
	}
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a retry files nothing: %v", texts)
	}

	f.update(func() { f.hkPRFail = false; f.hkPRState = "closed" })
	result, commands = f.escalate(t, &placedAnywhere)
	if result.Code != "task_closed" || result.Reason != "the PR is closed" {
		t.Fatalf("result=%+v", result)
	}
	assertLadderAuthorKeepsRole(t, f, commandOps(commands))
	if texts := f.infoTexts(); len(texts) != 1 || !strings.Contains(texts[0], "the PR is closed") {
		t.Fatalf("the stage release is filed once: %q", texts)
	}
}

func TestEscalateAuthorIgnoresNonterminalOrUnrelatedPRChanges(t *testing.T) {
	for _, tc := range []struct {
		name, pr, state, otherState string
	}{
		{name: "unlinked"},
		{name: "linked and open", state: "open"},
		{name: "closed in another repository", otherState: "closed"},
		{name: "closed with another number", pr: "mgh3326/panewire#78", state: "closed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-task-81")
			f.update(func() { f.pr = tc.pr; f.hkPRState = tc.state; f.hkOtherPRState = tc.otherState })
			result, commands := f.escalate(t, &placedAnywhere)
			if result.Code != "" || result.Job != f.job+"-l1" || !slices.Contains(commandOps(commands), nodeCommandLadderClose) {
				t.Fatalf("want the normal ladder handoff, got %+v ops=%v", result, commandOps(commands))
			}
		})
	}
}
