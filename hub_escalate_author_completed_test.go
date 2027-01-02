package panewire

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// An author's first READY completes its hk record and frees its task role
// (releaseEndedJobRole), and the author goes on fixing the PR's findings in the
// same pane for every later review round (hk 5521: pw-attempt-grant-5310
// completed at 23:55:57 and sent READY for rounds 2-6 until 00:38). The round-5
// step must still replace it: its pane is the author, and a completed record
// is not proof it is gone.
//
// completeAuthorRecord is what hk and the hub hold after that first READY.
func (f *escalateFixture) completeAuthorRecord(t *testing.T) {
	t.Helper()
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["state"] = "completed"
	f.jobs.mu.Unlock()
	holder, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.hub.inbox.store.releaseCompletedSpawnRole(t.Context(), holder.Request.RequestID, "42:implementer"); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatal("the completed author's role must be free, as the job-end release leaves it")
	}
}

func TestEscalateAuthorStepsAnAuthorWhoseRecordCompleted(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-60")
	f.completeAuthorRecord(t)
	placed := placedAnywhere
	result, commands := f.escalate(t, &placed)
	if result.Code != "" || result.Job != "pw-task-60-l1" || result.Rung != "sonnet@xhigh" || result.AuthorEnded {
		t.Fatalf("a completed record with a live pane must step: %+v", result)
	}
	// hk holds the completed record terminal: nothing writes lost over it.
	if ops := commandOps(commands); !slices.Equal(ops, []string{"agents.list", "worktree.inspect", "worktree.inspect", "pane.close_status", "pane.capture", "pane.ladder_close"}) {
		t.Fatalf("node commands %v", ops)
	}
	if state := f.jobs.records[f.job]["state"]; state != "completed" {
		t.Fatalf("the completed record is not rewritten: %v", state)
	}
	_, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer")
	if err != nil || job != "pw-task-60-l1" {
		t.Fatalf("the successor must hold the task role: job=%q err=%v", job, err)
	}
	f.awaitInfo(t, "ladder step pw-task-60 -> pw-task-60-l1 on sonnet@xhigh")
}

func TestEscalateAuthorCompletedAuthorWithoutPaneStartsAtPRHead(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-61")
	f.completeAuthorRecord(t)
	f.pr = "example/project#77"
	f.update(func() { f.paneAbsent, f.explicitRebind = true, true })
	result, commands := f.escalate(t, &placedAnywhere)
	next := f.job + "-l1"
	if result.Code != "" || result.Job != next || result.AuthorEnded {
		t.Fatalf("want successor %s from the pushed PR head, got %+v", next, result)
	}
	if ops := commandOps(commands); !slices.Equal(ops, []string{"agents.list"}) {
		t.Fatalf("only the pane probe may run: %v", ops)
	}
	placed, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), next)
	if err != nil {
		t.Fatal(err)
	}
	checkout := placed.Request.Repository.Checkout
	if checkout == nil || checkout.Mode != fleet.HubCheckoutSuccessor || checkout.Sha != escalatePushedHead ||
		checkout.Branch != "wk/task" || checkout.Origin != "https://github.com/example/project.git" || checkout.Dir != fleet.CheckoutWorktreeName(next) {
		t.Fatalf("want the pushed PR branch in a spec checkout, got %+v", checkout)
	}
	spawn, err := fleet.ValidateSubmission(placed.Request)
	if err != nil || spawn.ParentJob != f.job || spawn.CWD != "" {
		t.Fatalf("want spec successor of %s, got parent=%q cwd=%q err=%v", f.job, spawn.ParentJob, spawn.CWD, err)
	}
	if bound, _, err := f.boundJob(t.Context(), f.job); err != nil || bound != next {
		t.Fatalf("want task rebound to %s, got %q err=%v", next, bound, err)
	}
	if want := []string{"42", f.job, next, next}; !slices.Equal(f.rebindArgs, want) || f.taskBound != next {
		t.Fatalf("want rebind arguments %v and task bound to %s, got %v and %s", want, next, f.rebindArgs, f.taskBound)
	}
}

func (f *escalateFixture) stagePaneLessCheckout(t *testing.T) hubSpawnTask {
	t.Helper()
	request := f.request()
	job := f.job + "-l1"
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), request, job)
	if err != nil {
		t.Fatal(err)
	}
	app, err := f.hub.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		t.Fatal(err)
	}
	if code, why := f.hub.setLadderPRCheckout(t.Context(), app, request, job, nil, &next); code != "" {
		t.Fatalf("build staged fixture: %s %s", code, why)
	}
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: request.Round, PR: request.PR}
	stage, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, job, "parent", f.hub.now(), "", "42:implementer", "staged", "")
	if err != nil {
		t.Fatal(err)
	}
	return stage
}

func TestEscalateAuthorReplacesInterruptedPaneLessStageAtCurrentPRHead(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-61-replay")
	f.completeAuthorRecord(t)
	f.pr = "example/project#77"
	f.update(func() { f.paneAbsent = true })
	staged := f.stagePaneLessCheckout(t)
	f.update(func() { f.prHead = strings.Repeat("d", 40) })
	got, commands := f.escalate(t, &placedAnywhere)
	fresh, err := f.hub.inbox.store.latestLadderSpawnForJob(t.Context(), staged.Job)
	if got.Job != staged.Job || err != nil || fresh.Request.RequestID == staged.Request.RequestID || fresh.Request.Repository.Checkout.Sha != f.prHead {
		t.Fatalf("want a fresh checkout at the current head, got %+v err=%v", got, err)
	}
	if ops := commandOps(commands); !slices.Equal(ops, []string{"agents.list"}) {
		t.Fatalf("replay must only probe the pane, got %v", ops)
	}
}

// A refusal before the close leaves a completed author as it was: the staged
// successor is discarded and its role is released, and the completed record's
// role is not handed back to a terminal job.
func TestEscalateAuthorRefusalBeforeCloseKeepsACompletedAuthorsPane(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-62")
	f.completeAuthorRecord(t)
	f.prepareOutcome = nodeOutcomeDirty
	result, commands := f.escalate(t, nil)
	if result.Code != "deferred" || result.Reason != "dirty" || result.AuthorEnded {
		t.Fatalf("result=%+v", result)
	}
	if slices.Contains(commandOps(commands), "pane.close") {
		t.Fatalf("the pane must stay open: %v", commandOps(commands))
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("refused staged successor remains")
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("no job may hold the role after the refusal, got %q", job)
	}
}

// A replay of a step that staged the successor of a completed author and died
// before the close: the pane is still there and the record is still completed,
// which is no independent end. The reconciler cancels the expired stage and
// leaves the author, and the role the stage held is free again.
func TestExpiredStagedLadderStageOfACompletedAuthorKeepsThePane(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-63")
	f.completeAuthorRecord(t)
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", time.Now().Add(-10*time.Minute), "", "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
	f.hub.expireStagedLadderSteps(t.Context())
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("expired stage remains")
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("the cancelled stage left the role held by %q", job)
	}
	f.awaitInfo(t, "staged_expired")
}

// The CLI no longer refuses a job bound to another task before the hub: the
// hub refuses it, and its refusal reaches the owner lane.
func TestEscalateAuthorRefusesARecordBoundToAnotherTask(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-64")
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["task_id"] = "77"
	f.jobs.mu.Unlock()
	result, commands := f.escalate(t, nil)
	if result.Code != "job_mismatch" || result.AuthorEnded || slices.Contains(commandOps(commands), "pane.close") {
		t.Fatalf("result=%+v commands=%v", result, commandOps(commands))
	}
	f.awaitInfo(t, "job_mismatch", "bound to task 77")
}

// stageCompletedSuccessor stages the successor of a completed author by hand,
// as a step that died after staging leaves it; bound freezes the close
// binding on the stage.
func (f *escalateFixture) stageCompletedSuccessor(t *testing.T, bound bool) {
	t.Helper()
	next, err := escalateAuthorSubmission(escalateHolderRequest(f.job), f.request(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	setEscalateAuthorHost(&next, "machine-a")
	next.Repository.Checkout.Sha = strings.Repeat("b", 40)
	next.Repository.Checkout.VerifyReuse = true
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: 5, PR: f.request().PR, Profile: "sonnet", Effort: "xhigh"}
	if _, _, err := f.hub.inbox.store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", time.Now().Add(-10*time.Minute), "", "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
	if bound {
		f.fenceAnswer = nodeLadderClosed
		requestID, err := fleet.NewRequestID()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), next.RequestID, fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
			RequestID: requestID, Node: "machine-a", Epoch: 1, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"}); err != nil {
			t.Fatal(err)
		}
	}
}

// A task that no longer names the author is not the author's step: a
// replacement started with --parent-job rebinds the task, holds no task role
// and leaves the old record and pane behind (mergewake review of #750).
func TestEscalateAuthorRefusesWhenTheTaskNamesAnotherJob(t *testing.T) {
	for _, completed := range []bool{false, true} {
		f := newEscalateFixture(t, "pw-task-65")
		if completed {
			f.completeAuthorRecord(t)
		}
		f.taskBound = "pw-task-65-q1"
		result, commands := f.escalate(t, nil)
		if result.Code != "job_mismatch" || result.AuthorEnded || slices.Contains(commandOps(commands), "pane.close") {
			t.Fatalf("completed=%v result=%+v commands=%v", completed, result, commandOps(commands))
		}
		if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
			t.Fatalf("completed=%v: no successor may be staged", completed)
		}
	}
}

// The binding is read again right before the close: a rebind between staging
// and the close refuses the step with the pane open and the stage released.
func TestEscalateAuthorRechecksTheTaskBindingBeforeTheClose(t *testing.T) {
	for _, completed := range []bool{false, true} {
		f := newEscalateFixture(t, "pw-task-66")
		if completed {
			f.completeAuthorRecord(t)
		}
		f.rebindTo, f.rebindAfterReads = "pw-task-66-q1", 1
		result, commands := f.escalate(t, nil)
		if result.Code != "job_mismatch" || result.AuthorEnded || slices.Contains(commandOps(commands), "pane.close") {
			t.Fatalf("completed=%v result=%+v commands=%v", completed, result, commandOps(commands))
		}
		if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
			t.Fatalf("completed=%v: the stage must be released", completed)
		}
		_, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer")
		if completed && err == nil || !completed && (err != nil || job != f.job) {
			t.Fatalf("completed=%v: role job=%q err=%v", completed, job, err)
		}
	}
}

// The node closed a completed author's pane and its reply was lost: the first
// call cannot confirm the close, and the retry finds the pane gone. The close
// marker says this step asked for it, so the retry places the successor instead
// of reporting an independent end (mergewake review of #750).
func TestEscalateAuthorResumesAfterALostCloseReplyForACompletedAuthor(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-67")
	f.completeAuthorRecord(t)
	f.closeLost = true
	f.fenceAnswer = nodeLadderClosed
	result, commands := f.escalate(t, nil)
	if result.Code != "pending" || !slices.Contains(commandOps(commands), nodeCommandLadderClose) {
		t.Fatalf("result=%+v commands=%v", result, commandOps(commands))
	}
	if staged, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil || staged.Status != "staged" {
		t.Fatalf("the stage must be kept: %+v err=%v", staged, err)
	}
	f.closeLost = false
	placed := placedAnywhere
	result, commands = f.escalate(t, &placed)
	if result.Code != "" || result.Job != "pw-task-67-l1" {
		t.Fatalf("the retry must place the successor: %+v", result)
	}
	if slices.Contains(commandOps(commands), nodeCommandLadderClose) || slices.Contains(commandOps(commands), nodeCommandPaneClose) {
		t.Fatalf("the pane is gone already: %v", commandOps(commands))
	}
}

// A stage no close was ever asked for, whose completed author's pane is gone,
// lost its author independently.
func TestEscalateAuthorUnmarkedStageOfACompletedAuthorWithoutPaneEndedIndependently(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-68")
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, false)
	f.paneAbsent = true
	result, _ := f.escalate(t, nil)
	if result.Code != "parent_ended" {
		t.Fatalf("result=%+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the stage must be released")
	}
}

// The expiry reconciler follows the node verdict: a stage whose close closed
// the pane is finished when the pane is gone, one with no readable pane list is kept and the
// owner is asked once, an unmarked one is released.
func TestExpiredStagedLadderStageOfACompletedAuthorFollowsTheVerdict(t *testing.T) {
	cases := []struct {
		name            string
		marked, absent  bool
		unknown         bool
		wantStatus      string
		wantStageKept   bool
		wantInfoContain string
	}{
		{name: "marked and gone is finished", marked: true, absent: true, wantStatus: "accepted", wantStageKept: true},
		{name: "marked and unreadable is kept with a decision", marked: true, unknown: true, wantStatus: "staged", wantStageKept: true, wantInfoContain: "unresolved"},
		{name: "unmarked and gone is released", absent: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-task-69")
			f.completeAuthorRecord(t)
			f.stageCompletedSuccessor(t, tc.marked)
			f.paneAbsent, f.panesUnknown = tc.absent, tc.unknown
			f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
			f.hub.expireStagedLadderSteps(t.Context())
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if tc.wantStageKept != (err == nil) || err == nil && successor.Status != tc.wantStatus {
				t.Fatalf("successor=%+v err=%v", successor, err)
			}
			if tc.wantInfoContain != "" {
				f.awaitInfo(t, tc.wantInfoContain)
			}
		})
	}
}

// Recovery activation (the expiry reconciler) rereads the task first: a task
// another job took over supersedes the stage, which is released and never
// dispatched; a closed task releases it too; an unreadable task keeps it
// (mergewake review of #750).
func TestExpiredStagedLadderStageOfACompletedAuthorRechecksTheTaskBeforeActivating(t *testing.T) {
	cases := []struct {
		name       string
		set        func(f *escalateFixture)
		wantStaged bool
		wantInfo   string
	}{
		{name: "task rebound to another job", set: func(f *escalateFixture) { f.taskBound = "pw-task-71-q1" }, wantInfo: "job_mismatch"},
		{name: "task closed", set: func(f *escalateFixture) { f.taskState = "merged" }, wantInfo: "task_closed"},
		{name: "PR closed", set: func(f *escalateFixture) { f.hkPRState = "closed" }, wantInfo: "task_closed"},
		{name: "task unreadable", set: func(f *escalateFixture) { f.taskFailAfter = 1; f.taskReads = 1 }, wantStaged: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-task-71")
			f.completeAuthorRecord(t)
			f.stageCompletedSuccessor(t, true)
			f.paneAbsent = true
			tc.set(f)
			f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
			f.hub.expireStagedLadderSteps(t.Context())
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if tc.wantStaged != (err == nil) || err == nil && successor.Status != "staged" {
				t.Fatalf("successor=%+v err=%v: a superseded stage is released, never activated", successor, err)
			}
			if tc.wantInfo != "" {
				f.awaitInfo(t, tc.wantInfo)
			}
		})
	}
}

// The explicit replay of a marked stage whose task moved on releases the stage
// along with the job_mismatch refusal.
func TestEscalateAuthorReplayReleasesAStageTheTaskMovedPast(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-72")
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, true)
	f.paneAbsent = true
	f.taskBound = "pw-task-72-q1"
	result, _ := f.escalate(t, nil)
	if result.Code != "job_mismatch" {
		t.Fatalf("result=%+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the superseded stage must be released")
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatalf("the released stage left the role held by %q", job)
	}
}

// A task read that fails right before the close is a retry: the stage is
// released and the owner is not told of a refusal that never happened.
func TestEscalateAuthorUnreadableTaskBeforeCloseFilesNoRefusal(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-73")
	f.completeAuthorRecord(t)
	f.taskFailAfter = 1
	result, commands := f.escalate(t, nil)
	if result.Code != "pending" || slices.Contains(commandOps(commands), "pane.close") {
		t.Fatalf("result=%+v commands=%v", result, commandOps(commands))
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the stage must be released")
	}
	// A window that proves nothing more happens: a refusal event would be
	// relayed within it.
	time.Sleep(300 * time.Millisecond)
	if texts := f.infoTexts(); len(texts) != 0 {
		t.Fatalf("a retryable read must file no event: %v", texts)
	}
}

// The replay of a marked stage whose completed author's pane is gone reads the
// task again after the pane probe, before it activates (CodeRabbit on #750): a
// task that moved on during the probe releases the stage, an unreadable one
// keeps it pending.
func TestEscalateAuthorReplayRechecksTheTaskAfterThePaneProbe(t *testing.T) {
	for _, tc := range []struct {
		name       string
		set        func(f *escalateFixture)
		wantCode   string
		wantStaged bool
	}{
		{name: "rebound during the probe", set: func(f *escalateFixture) { f.rebindTo, f.rebindAfterReads = "pw-task-74-q1", 1 }, wantCode: "job_mismatch"},
		{name: "closed during the probe", set: func(f *escalateFixture) { f.taskState = "merged" }, wantCode: "task_closed"},
		{name: "PR closed", set: func(f *escalateFixture) { f.hkPRState = "closed" }, wantCode: "task_closed"},
		{name: "unreadable after the probe", set: func(f *escalateFixture) { f.taskFailAfter = 1 }, wantCode: "pending", wantStaged: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-task-74")
			f.completeAuthorRecord(t)
			f.stageCompletedSuccessor(t, true)
			f.paneAbsent = true
			tc.set(f)
			result, _ := f.escalate(t, nil)
			if result.Code != tc.wantCode {
				t.Fatalf("result=%+v", result)
			}
			successor, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if tc.wantStaged != (err == nil) || err == nil && successor.Status != "staged" {
				t.Fatalf("successor=%+v err=%v", successor, err)
			}
		})
	}
}

func TestEscalateAuthorKeepsClosedStageWhenFinalBindingReadFails(t *testing.T) {
	f := newEscalateFixture(t, "pw-closed-binding")
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, true)
	f.update(func() { f.paneAbsent, f.taskFailAfter = true, 1 })
	ctx := t.Context()
	next := f.job + "-l1"
	stage, err := f.hub.inbox.store.latestSpawnForJob(ctx, next)
	if err != nil || stagedLadderClose(stage) == nil {
		t.Fatalf("want staged close binding, got %+v err=%v", stage.Request.LadderStep, err)
	}
	got, _ := f.escalate(t, nil)
	if got.Code != "pending" {
		t.Fatalf("want pending on the final binding read, got %+v", got)
	}
	kept, err := f.hub.inbox.store.spawnTask(ctx, stage.Request.RequestID)
	if err != nil || kept.Status != "staged" || stagedLadderClose(kept) == nil {
		t.Fatalf("confirmed close lost its stage or binding: status=%q err=%v", kept.Status, err)
	}
	f.update(func() { f.taskFailAfter = 0 })
	if got, _ := f.escalate(t, &placedAnywhere); got.Job != next || got.Code != "" {
		t.Fatalf("want the original handoff to land, got %+v", got)
	}
}

func TestEscalateAuthorPaneLessBindingFailureWithdrawsStage(t *testing.T) {
	for _, state := range []string{"advanced", "closed", "unavailable"} {
		t.Run(state, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-staged-pr")
			f.completeAuthorRecord(t)
			f.pr = "example/project#77"
			f.update(func() { f.paneAbsent, f.taskFailAfter = true, 1 })
			if got, _ := f.escalate(t, nil); got.Code != "pending" {
				t.Fatalf("want pending for the unreadable task binding, got %+v", got)
			}
			next := f.job + "-l1"
			if _, err := f.hub.inbox.store.latestLadderSpawnForJob(t.Context(), next); err == nil {
				t.Fatal("unreadable binding left a staged checkout")
			}
			if reserved, err := f.hub.inbox.store.spawnJobReserved(t.Context(), next); err != nil || reserved {
				t.Fatalf("unreadable binding left a reservation: %v, %v", reserved, err)
			}
			f.update(func() {
				f.taskFailAfter = 0
				switch state {
				case "closed":
					f.prState = "closed"
				case "unavailable":
					f.prReadCode = 503
				case "advanced":
					f.prHead = strings.Repeat("d", 40)
				}
			})
			got, _ := f.escalate(t, &placedAnywhere)
			switch state {
			case "advanced":
				placed, err := f.hub.inbox.store.latestLadderSpawnForJob(t.Context(), next)
				if got.Job != next || err != nil || placed.Request.Repository.Checkout.Sha != f.prHead {
					t.Fatalf("want placement at the new head, got %+v err=%v", got, err)
				}
			case "closed":
				if got.Code != "task_closed" {
					t.Fatalf("want closed PR refusal, got %+v", got)
				}
			case "unavailable":
				if got.Code != "pending" {
					t.Fatalf("want pending for unavailable GitHub, got %+v", got)
				}
			}
		})
	}
}

func TestEscalateAuthorDeferredPRCheckoutStaleAtNodeCanRestage(t *testing.T) {
	f, _ := deferFixture(t)
	f.pr = "example/project#77"
	f.update(func() { f.paneStatus = "working" })
	first, _ := f.escalate(t, nil)
	if first.Code != "deferred" {
		t.Fatalf("want owed step, got %+v", first)
	}
	f.completeAuthorRecord(t)
	f.update(func() { f.paneAbsent = true })
	stale := hubSpawnOutcome{RC: 81, Stage: "checkout", Reason: "checkout_refused:successor_stale: want=a origin=b", NodeResult: true}
	got, _ := f.escalate(t, &stale)
	if got.Code != "deferred" || got.Reason != "head_moved" || got.ExpiresAt != first.ExpiresAt {
		t.Fatalf("want the original owed window after node stale refusal, got %+v", got)
	}
	if _, _, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		t.Fatal("stale successor kept the role")
	}
	var notices int
	if err := f.hub.inbox.store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM spawn_notifications WHERE job=?", f.job+"-l1").Scan(&notices); err != nil || notices != 0 {
		t.Fatalf("stale checkout queued a final spawn notice, count=%d err=%v", notices, err)
	}
	f.update(func() { f.prHead = strings.Repeat("d", 40) })
	got, _ = f.escalate(t, &placedAnywhere)
	stage, err := f.hub.inbox.store.latestLadderSpawnForJob(t.Context(), f.job+"-l1")
	if got.Job != f.job+"-l1" || err != nil || stage.Request.Repository.Checkout.Sha != f.prHead {
		t.Fatalf("want a landing at the new PR head, got %+v, err=%v", got, err)
	}
	if replay, _ := f.escalate(t, nil); replay.Job != got.Job || replay.Code != "" {
		t.Fatalf("want replay to report the landed successor, got %+v", replay)
	}
}

func TestEscalateAuthorLateStaleCheckoutReleasesReservationAndKeepsOperation(t *testing.T) {
	for _, mode := range []string{"role_held", "role_already_cleared"} {
		t.Run(mode, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-late-stale")
			f.completeAuthorRecord(t)
			f.pr = "example/project#77"
			f.update(func() { f.paneAbsent = true })
			store := f.hub.inbox.store
			next := f.job + "-l1"
			stage := f.stagePaneLessCheckout(t)
			if err := f.hub.activateStagedRow(t.Context(), stage.Request.RequestID, stage.Request.DeadlineSeconds); err != nil {
				t.Fatal(err)
			}
			active, err := store.spawnTask(t.Context(), stage.Request.RequestID)
			if err != nil {
				t.Fatal(err)
			}
			if err := store.saveSpawnPlacementSnapshot(t.Context(), active.Request.RequestID, active.Attempt, []byte(`{"chosen":""}`), ""); err != nil {
				t.Fatal(err)
			}
			if mode == "role_already_cleared" {
				// Ordinary admission may already have cleared the role. The stale
				// attempt still owns its job reservation until the outcome commits.
				if _, err := store.db.ExecContext(t.Context(), "UPDATE spawn_reservations SET task_role=NULL WHERE request_id=?", active.Request.RequestID); err != nil {
					t.Fatal(err)
				}
			}
			stale := hubSpawnOutcome{RC: 81, Stage: "checkout", Reason: "checkout_refused:successor_stale", NodeResult: true}
			if changed, err := store.completeSpawn(t.Context(), active, stale, f.hub.now()); err != nil || !changed {
				t.Fatalf("commit late node result: changed=%v err=%v", changed, err)
			}
			if _, _, _, err := store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
				t.Fatal("late stale reply kept the role without an escalate-author caller")
			}
			if reserved, err := store.spawnJobReserved(t.Context(), next); err != nil || reserved {
				t.Fatalf("late stale reply kept the job reservation: reserved=%v err=%v", reserved, err)
			}
			f.update(func() { f.taskFailAfter = 0; f.prHead = strings.Repeat("d", 40) })
			request := f.request()
			request.Round++
			got := f.runDeferCall(t, &placedAnywhere, func(ctx context.Context) (hubEscalateAuthorResult, error) {
				return f.hub.escalateAuthor(ctx, request)
			})
			if got.Job != next {
				t.Fatalf("a subsequent round must be able to land %s, got %+v", next, got)
			}
			if old, err := store.spawnTask(t.Context(), active.Request.RequestID); err != nil || old.Status != "failed" || old.Outcome.Reason != stale.Reason {
				t.Fatalf("want audit operation with the pre-launch refusal, got %q %+v err=%v", old.Status, old.Outcome, err)
			}
			pending, err := store.pendingPlacementSnapshots(t.Context())
			if err != nil || !slices.ContainsFunc(pending, func(p pendingPlacementSnapshot) bool {
				return p.RequestID == active.Request.RequestID && p.Attempt == active.Attempt && p.attemptOver()
			}) {
				t.Fatalf("want the terminal attempt visible to the placement recorder, got %v err=%v", pending, err)
			}
		})
	}
}

func TestEscalateAuthorRejectsPRHeadOutsideAuthorBranch(t *testing.T) {
	for _, source := range []string{"fork", "other_branch"} {
		t.Run(source, func(t *testing.T) {
			f := newEscalateFixture(t, "pw-fork-head")
			f.completeAuthorRecord(t)
			f.pr = "example/project#77"
			f.update(func() {
				f.paneAbsent = true
				if source == "fork" {
					f.prHeadRepo = "fork/project"
				} else {
					f.prHeadRef = "wk/other"
				}
			})
			got, _ := f.escalate(t, &placedAnywhere)
			if got.Code != "worktree_unreadable" || got.Reason != "the PR head is not the author's branch" {
				t.Fatalf("want final checkout refusal for %s, got %+v", source, got)
			}
			if reserved, err := f.hub.inbox.store.spawnJobReserved(t.Context(), f.job+"-l1"); err != nil || reserved {
				t.Fatalf("refused checkout still reserved: %v, %v", reserved, err)
			}
		})
	}
}

func TestEscalateAuthorNonOwedNodeStaleCheckoutIsFinalOnReplay(t *testing.T) {
	f := newEscalateFixture(t, "pw-stale-final")
	f.completeAuthorRecord(t)
	f.pr = "example/project#77"
	f.update(func() { f.paneAbsent = true })
	stale := hubSpawnOutcome{RC: 81, Stage: "checkout", Reason: "checkout_refused:successor_stale", NodeResult: true}
	got, _ := f.escalate(t, &stale)
	if got.Code != "worktree_unreadable" || got.Reason != stagedCheckoutChanged || got.AuthorEnded {
		t.Fatalf("want final checkout refusal, got %+v", got)
	}
	replayed, commands := f.escalate(t, &placedAnywhere)
	if replayed.Code != got.Code || replayed.Reason != got.Reason || len(commands) != 0 {
		t.Fatalf("want the same refusal on replay without dispatch, got %+v commands=%v", replayed, commandOps(commands))
	}
}
