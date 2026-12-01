package panewire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Deferred ladder steps (hk 7483; docs/escalate-author.md §Deferred steps).
//
// A round-5 step whose author cannot be replaced now (busy pane, dirty or
// unpushed worktree, a prompt or a refused close on screen, a placement the
// quota gate refused for now) is not refused: the hub keeps one owed request
// per (task, PR) and answers rc 124 `deferred` with the reason and the time the
// window ends. A sweep re-runs owed requests through the same locked path, so
// every check runs again at each idle. A dirty or unpushed author is prompted
// once per request to commit and push.
//
// An owed step ends unlanded through a notice row: the final code is stored
// first, the owner's one event is sent, and only then is the row ended. A
// restart between the two sends the same event again, and its event id dedupes.

const (
	// escalateDeferWindow is how long an owed step stays owed, counted from the
	// first call for its (task, PR). A later round supersedes the request but
	// not the window, so repeated calls cannot extend it.
	escalateDeferWindow = 24 * time.Hour
	// ladderPromptInFlight is how long a queued commit-and-push line counts as
	// sent before the sweep may queue it again (a line lost to a restart before
	// the node writer wrote it).
	ladderPromptInFlight = time.Minute

	deferReasonBusy         = "busy"
	deferReasonDirty        = "dirty"
	deferReasonUnpushed     = "unpushed"
	deferReasonWaiting      = "waiting"
	deferReasonPaneChanged  = "pane_changed"
	deferReasonPlacement    = "placement"
	deferReasonStageExpired = "stage_expired"
	deferReasonHeadMoved    = "head_moved"

	// deferredCode is the result code of an owed step (rc 124, pending).
	deferredCode = "deferred"
	// The final codes end an owed step unlanded (rc 2, one owner event). A
	// refusal after the pane close stays rc 1 and is not one of these.
	deferredExpiredCode    = "deferred_expired"
	deferredSupersededCode = "deferred_superseded"
	taskClosedCode         = "task_closed"
	jobMismatchCode        = "job_mismatch"
	jobNotLiveCode         = "job_not_live"

	ladderNoticePendingReason = "the owner's notice is not recorded yet; retry"
)

// escalateAuthor is the handler's entry: one locked call per request. An owed
// step (a deferred row for its task and PR) is answered from its stored state
// first; otherwise the step runs and may defer.
func (h *HubServer) escalateAuthor(ctx context.Context, request hubEscalateAuthorRequest) (hubEscalateAuthorResult, error) {
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, request.Task, request.PR)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !found {
		return h.escalateAuthorStep(ctx, request, nil)
	}
	if deferral.State == ladderDeferralNotice {
		// The end was decided but its owner notice is owed: send it now.
		_, sent, err := h.finishLadderNotice(ctx, deferral)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !sent {
			return hubEscalateAuthorResult{Code: "pending", Reason: ladderNoticePendingReason}, nil
		}
		deferral.State = ladderDeferralEnded
	}
	if deferral.State == ladderDeferralWaiting && deferral.Job != request.Job {
		ended, err := h.handOverEndsOwedStep(ctx, request, deferral)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if ended.Code == "pending" {
			return ended, nil
		}
		if ended.Code != "" {
			// The end is stored: answer from the row as it now reads, so its
			// final code is the one every later call gets.
			deferral, found, err = h.inbox.store.ladderDeferralFor(ctx, request.Task, request.PR)
			if err != nil {
				return hubEscalateAuthorResult{}, err
			}
			if !found {
				return h.escalateAuthorStep(ctx, request, nil)
			}
		}
	}
	if deferral.State == ladderDeferralEnded && deferral.Job != request.Job && !escalateAuthorPRFinal(deferral.FinalCode) {
		return h.endedRowOtherJob(ctx, request, deferral)
	}
	return h.escalateAuthorOwed(ctx, request, deferral)
}

// endedRowOtherJob answers a call that names another job than an ended row. A
// call from the job the task names runs its own step, and the ended row is
// dropped first. Any other call is refused against the live binding and the row
// stays, so the ended step keeps its answer for its own job's retries.
func (h *HubServer) endedRowOtherJob(ctx context.Context, request hubEscalateAuthorRequest, deferral ladderDeferral) (hubEscalateAuthorResult, error) {
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	code, why := h.escalateAuthorTaskStop(ctx, app, request)
	switch code {
	case "":
		if err := h.inbox.store.deleteLadderDeferral(ctx, request.Task, request.PR); err != nil {
			return hubEscalateAuthorResult{}, err
		}
		return h.escalateAuthorStep(ctx, request, nil)
	case "pending":
		return hubEscalateAuthorResult{Code: code, Reason: why}, nil
	}
	return h.escalateAuthorRefusal(ctx, request, h.escalateAuthorOwner(ctx, request.Job), code, why, false)
}

// escalateAuthorPRFinal names the final code that ends the PR's step for any
// job of its chain: the task's close. Every other final code belongs to the
// job it ended for, so a hand-over's holder is never answered from a row
// another job owed.
func escalateAuthorPRFinal(code string) bool {
	return code == taskClosedCode
}

// handOverEndsOwedStep handles a caller naming another job than the owed step.
// When the task names that caller (a quota-stop or pool hand-over moved the
// task), the owed step's job is no longer the holder: its step ends with
// job_mismatch, or with task_closed, and the caller then runs its own step. Any
// other answer leaves the owed step untouched; the caller is refused by
// escalateAuthorOwed. The returned code is "" when nothing ended.
func (h *HubServer) handOverEndsOwedStep(ctx context.Context, request hubEscalateAuthorRequest, deferral ladderDeferral) (hubEscalateAuthorResult, error) {
	placing, err := h.ladderStepSuccessor(ctx, deferral.Request)
	if err != nil || placing {
		return hubEscalateAuthorResult{}, err
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	switch code, why := h.escalateAuthorTaskStop(ctx, app, request); code {
	case "":
		return h.endLadderDeferral(ctx, deferral, jobMismatchCode, "the task is rebound to "+request.Job)
	case taskClosedCode:
		return h.endLadderDeferral(ctx, deferral, code, why)
	}
	return hubEscalateAuthorResult{}, nil
}

// escalateAuthorOwed answers a call for a (task, PR) whose step is owed. The
// request is the caller's; the step runs on it, or on the stored request while
// a successor of the step is staged or placed.
func (h *HubServer) escalateAuthorOwed(ctx context.Context, request hubEscalateAuthorRequest, deferral ladderDeferral) (hubEscalateAuthorResult, error) {
	if deferral.State == ladderDeferralEnded {
		// The step ended unlanded already: the same answer, with no new event.
		return hubEscalateAuthorResult{Code: deferral.FinalCode, Reason: "the deferred step ended: " + deferral.FinalCode, Notified: escalateAuthorNotNotified}, nil
	}
	owner := h.escalateAuthorOwner(ctx, request.Job)
	// A step that already staged or placed its successor is in progress, not
	// owed: the window, the rebind (the task now names the successor) and the
	// round checks do not apply. The step runs on its stored request, so a later
	// round attaches to the existing step instead of replacing it.
	placing, err := h.ladderStepSuccessor(ctx, deferral.Request)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	step := deferral.Request
	if !placing {
		step = request
		if deferral.windowElapsed(h.now()) {
			return h.expireLadderDeferral(ctx, deferral)
		}
		if request.Round < deferral.Round {
			return h.escalateAuthorRefusal(ctx, request, owner, deferredSupersededCode, fmt.Sprintf("round %d of this PR is already owed", deferral.Round), false)
		}
		app, err := h.newSpawnApp(io.Discard, io.Discard)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		// The binding is read on every call, before the owed request is changed:
		// a task rebound or closed ends the step, never runs it. A caller that
		// names another job than the owed step is refused and changes nothing.
		if code, why := h.escalateAuthorTaskStop(ctx, app, request); code != "" {
			switch {
			case code == "pending":
				return hubEscalateAuthorResult{Code: code, Reason: why}, nil
			case code == taskClosedCode || request.Job == deferral.Job:
				return h.endLadderDeferral(ctx, deferral, code, why)
			}
			return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
		}
		if request.Round != deferral.Round || request.Job != deferral.Job {
			// The binding names the caller, so the caller's request is the one the
			// step runs. It is stored before the step, so the answer is kept.
			deferral.Round = request.Round
			deferral.Job = request.Job
			deferral.Request = request
			if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
				return hubEscalateAuthorResult{}, err
			}
		}
	}
	result, err := h.escalateAuthorStep(ctx, step, &deferral)
	if err != nil {
		return result, err
	}
	deferral.Request = step
	return h.settleOwedStep(ctx, deferral, result)
}

// ladderStepSuccessor reports whether the step (job, round, PR) already staged
// or placed its successor: the successor job carries the step's identity.
func (h *HubServer) ladderStepSuccessor(ctx context.Context, request hubEscalateAuthorRequest) (bool, error) {
	next, _, ok := escalateAuthorJob(request.Job)
	if !ok {
		return false, nil
	}
	successor, err := h.inbox.store.latestLadderSpawnForJob(ctx, next)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	id := successor.Request.LadderStep
	return id != nil && id.Parent == request.Job && id.Round == request.Round && id.PR == request.PR, nil
}

// settleOwedStep records how an owed step's call ended. A landing, and the
// outcomes where the author ended (rc 1), leave no owed row. A pending or
// deferred answer keeps it. Any other refusal before the close ends the owed
// step with its code through a notice row: the row, and so the window's first
// call, is kept, and every retry answers the same code.
func (h *HubServer) settleOwedStep(ctx context.Context, deferral ladderDeferral, result hubEscalateAuthorResult) (hubEscalateAuthorResult, error) {
	request := deferral.Request
	switch {
	case result.Code == deferredCode && (result.Reason == deferReasonStageExpired || result.Reason == deferReasonHeadMoved) && deferral.windowElapsed(h.now()):
		deferral.Reason = result.Reason
		return h.expireLadderDeferral(ctx, deferral)
	case result.Code == deferredCode || result.Code == "pending":
		return result, nil
	case result.Code == "", result.AuthorEnded, result.Code == "parent_ended", result.Code == "rebind_unconfirmed":
		return result, h.inbox.store.deleteLadderDeferral(ctx, request.Task, request.PR)
	}
	return h.endLadderDeferral(ctx, deferral, result.Code, result.Reason)
}

// deferLadderStep records the owed step and answers rc 124. It files no event:
// the owner hears about the step only when it ends. Dirty or unpushed at idle
// queues one commit-and-push line, unless one was queued less than
// ladderPromptInFlight ago. The line is recorded as sent only when the node's
// relay writer has written it (commitPromptDelivered).
func (h *HubServer) deferLadderStep(ctx context.Context, request hubEscalateAuthorRequest, reason string, holder hubSpawnTask, prompt bool) (hubEscalateAuthorResult, error) {
	now := h.now().UnixMilli()
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, request.Task, request.PR)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !found {
		deferral = ladderDeferral{TaskID: request.Task, PR: request.PR, FirstMS: now, State: ladderDeferralWaiting}
	}
	deferral.Job = request.Job
	deferral.Round = request.Round
	deferral.Request = request
	deferral.Reason = reason
	deferral.LastMS = now
	if prompt && !deferral.Prompted && !ladderPromptQueued(deferral, now) {
		deferral.PromptMS = now
		if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !h.queueCommitPrompt(holder, request, h.commitPromptDelivered(deferral.TaskID, deferral.PR, deferral.Round)) {
			deferral.PromptMS = 0
		}
	}
	if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
		return hubEscalateAuthorResult{}, err
	}
	return hubEscalateAuthorResult{
		Code:      deferredCode,
		Reason:    reason,
		ExpiresAt: deferral.deadline().Format(time.RFC3339Nano),
		Notified:  escalateAuthorNotNotified,
	}, nil
}

// ladderPromptQueued reports whether a commit-and-push line was queued for the
// step within ladderPromptInFlight and may still be on its way to the node.
func ladderPromptQueued(deferral ladderDeferral, now int64) bool {
	return deferral.PromptMS != 0 && now-deferral.PromptMS < ladderPromptInFlight.Milliseconds()
}

// commitPromptDelivered is the callback the relay writer runs once the line is
// written to the node: only then is the round recorded as prompted.
func (h *HubServer) commitPromptDelivered(taskID, pr string, round int) func() {
	return func() {
		if err := h.inbox.store.markLadderPrompted(context.Background(), taskID, pr, round); err != nil {
			h.logger.Warn("commit-and-push line delivered but not recorded; it may be sent again", "task", taskID, "pr", pr, "error", err)
		}
	}
}

// queueCommitPrompt sends the author its commit-and-push line through the node
// agent's relay queue, the same path the hub's other relay.inject lines take.
// It never types into the pane. false means nothing was queued; delivered runs
// once the writer has written the line.
func (h *HubServer) queueCommitPrompt(holder hubSpawnTask, request hubEscalateAuthorRequest, delivered func()) bool {
	machine := spawnHolderHost(holder)
	h.mu.Lock()
	var agent *hubAgent
	if record := h.nodes[machine]; record != nil {
		agent = record.agent
	}
	h.mu.Unlock()
	if agent == nil || holder.Outcome.Pane == "" {
		return false
	}
	text := fmt.Sprintf("[panewire] commit and push your work; the ladder step to %s@%s follows", request.Profile, firstNonempty(request.Effort, "default"))
	return agent.queueRelay(hubRelayInjectEvent{Type: "relay.inject", JobID: holder.Job, Pane: holder.Outcome.Pane, Text: text, Delivered: delivered})
}

// deferReasonForClose names the close refusals that keep an author's step
// owed: a question or permission prompt on screen, or a pane that changed
// between the check and the close. Any other refusal stays a refusal.
func deferReasonForClose(verdict ladderVerdict) (string, bool) {
	if verdict.state != nodeLadderRefused {
		return "", false
	}
	switch verdict.reason {
	case nodePaneQuestionOpen:
		return deferReasonWaiting, true
	case nodePaneChanged:
		return deferReasonPaneChanged, true
	}
	return "", false
}

func (deferral ladderDeferral) deadline() time.Time {
	return time.UnixMilli(deferral.FirstMS).UTC().Add(escalateDeferWindow)
}

func (deferral ladderDeferral) windowElapsed(now time.Time) bool {
	return !now.Before(deferral.deadline())
}

func (deferral *ladderDeferral) unboundStageExpired(stage hubSpawnTask, now time.Time) bool {
	return deferral != nil && stagedLadderClose(stage) == nil && (now.After(stage.Deadline) || deferral.windowElapsed(now))
}

// withdrawExpiredOwedStage releases a stage whose close was never sent.
// The restored role and the original window commit together.
func (h *HubServer) withdrawExpiredOwedStage(ctx context.Context, deferral ladderDeferral, stage hubSpawnTask, previousHolder, roleKey string) (hubEscalateAuthorResult, error) {
	return h.withdrawUnboundOwedStage(ctx, deferral, stage, previousHolder, roleKey, deferReasonStageExpired)
}

// withdrawFencedBoundStage settles a scoped binding whose own request fence
// proved that no acting close ran (hk 7934). A committed binding never becomes
// deferred_expired: while the owed window is open the stage is withdrawn and
// its role restored in the same transaction as the withdrawal note, so the
// original window and cutoff stay and a clean idle restages the same K. At or
// after the window's end the fence is a final refusal instead.
func (h *HubServer) withdrawFencedBoundStage(ctx context.Context, app *fleet.App, request hubEscalateAuthorRequest, owner string, stage hubSpawnTask, bound fleet.LadderCloseBinding, deferral *ladderDeferral, previousID, roleKey string, probeState heldPane, fencedScope string) (hubEscalateAuthorResult, error) {
	// The stage is read before the fence round trips, so revalidate the holder
	// before any release restores its role: a job that completed meanwhile is
	// never handed a reservation again. An unreadable holder keeps the stage.
	var ok bool
	previousID, _, _, ok = h.ladderLivePreviousID(ctx, app, request.Job, previousID)
	if !ok {
		return hubEscalateAuthorResult{Code: "pending", Reason: "the predecessor's record is unreadable; retry"}, nil
	}
	// Explicit task supersession can discard a settled stage, whatever its
	// verdict: the task moved to another job or closed.
	if code, why := h.escalateAuthorTaskStop(ctx, app, request); code != "" {
		if code == "pending" {
			return hubEscalateAuthorResult{Code: code, Reason: why}, nil
		}
		if deferral != nil {
			return h.endBoundOwedStage(ctx, *deferral, stage, previousID, roleKey, code, why)
		}
		if err := h.releaseStagedRow(ctx, stage.Request.RequestID, previousID, roleKey); err != nil {
			return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
		}
		return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
	}
	// A fenced K and a passed cutoff are final without any inventory read: the
	// request is retired and no same-window retry exists.
	if bound.RequestOnly && fencedScope == nodeLadderFenceScopeKey {
		return h.endFencedBoundStage(ctx, request, owner, stage, deferral, previousID, roleKey, probeState)
	}
	// A node that did not classify the fence may be an older recovery release:
	// an unclassified tombstone is not proof of a K, so the stage waits for a
	// compatible node instead of ending or restaging.
	if bound.RequestOnly && fencedScope == "" {
		return hubEscalateAuthorResult{Code: "pending", Reason: "the fence scope is not known; retry on a compatible node"}, nil
	}
	if deferral != nil && deferral.windowElapsed(h.now()) {
		return h.endBoundOwedStage(ctx, *deferral, stage, previousID, roleKey, "pane_not_closed", "the author pane could not be closed before the owed window ended")
	}
	// Inventory alone never decides an open-window committed binding: an
	// unreadable probe keeps the stage and the owed row for a retry.
	if probeState == heldPaneUnknown {
		return hubEscalateAuthorResult{Code: "pending", Reason: "the author pane state is unknown; retry"}, nil
	}
	if probeState == heldPaneAbsent {
		// A fence proved the close did not run and the pane is gone: the author
		// ended on its own.
		if err := h.releaseStagedRow(ctx, stage.Request.RequestID, "", roleKey); err != nil {
			return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
		}
		if deferral != nil {
			_ = h.inbox.store.deleteLadderDeferral(ctx, request.Task, request.PR)
		}
		return h.escalateAuthorParentEnded(ctx, request, owner), nil
	}
	if !bound.RequestOnly || deferral == nil {
		if err := h.releaseStagedRow(ctx, stage.Request.RequestID, previousID, roleKey); err != nil {
			return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
		}
		return h.escalateAuthorRefusal(ctx, request, owner, "pane_not_closed", "the author pane could not be closed", false)
	}
	reason := deferral.Reason
	if !h.now().Before(stage.Deadline) {
		reason = deferReasonStageExpired
	}
	result, closed, err := h.withdrawOwedStageBeforeCutoff(ctx, *deferral, stage, previousID, roleKey, reason)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if closed {
		return h.endBoundOwedStage(ctx, *deferral, stage, previousID, roleKey, "pane_not_closed", "the author pane could not be closed before the owed window ended")
	}
	return result, nil
}

// errLadderWindowClosed aborts a withdrawal whose owed window closed between
// its last decision and the transaction's commit (hk 7934 review).
var errLadderWindowClosed = errors.New("the owed window closed before the withdrawal committed")

// withdrawOwedStageBeforeCutoff restores the role and notes the reason in one
// transaction, rechecking the owed window inside it so a commit that crosses
// the cutoff commits nothing. closed reports that the cutoff won.
func (h *HubServer) withdrawOwedStageBeforeCutoff(ctx context.Context, deferral ladderDeferral, stage hubSpawnTask, previousID, roleKey, reason string) (hubEscalateAuthorResult, bool, error) {
	now := h.now().UnixMilli()
	err := h.releaseStagedRowNoting(ctx, stage.Request.RequestID, previousID, roleKey, func(ctx context.Context, tx *sql.Tx) error {
		if deferral.windowElapsed(h.now()) {
			return errLadderWindowClosed
		}
		return h.inbox.store.noteLadderStageWithdrawal(ctx, tx, deferral, reason, now)
	})
	if errors.Is(err, errLadderWindowClosed) {
		return hubEscalateAuthorResult{}, true, nil
	}
	if err != nil {
		return hubEscalateAuthorResult{}, false, err
	}
	return hubEscalateAuthorResult{Code: deferredCode, Reason: reason, ExpiresAt: deferral.deadline().Format(time.RFC3339Nano), Notified: escalateAuthorNotNotified}, false, nil
}

// endFencedBoundStage settles a K-wide fenced close: the stage is released
// (owing id) or refused. A confirmed K tombstone is final at any window.
func (h *HubServer) endFencedBoundStage(ctx context.Context, request hubEscalateAuthorRequest, owner string, stage hubSpawnTask, deferral *ladderDeferral, previousID, roleKey string, probeState heldPane) (hubEscalateAuthorResult, error) {
	if deferral != nil {
		return h.endBoundOwedStage(ctx, *deferral, stage, previousID, roleKey, "pane_not_closed", "the close key is fenced; the stage cannot be restaged")
	}
	if err := h.releaseStagedRow(ctx, stage.Request.RequestID, previousID, roleKey); err != nil {
		return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
	}
	// A base binding follows the base expiry outcome: the author who remained
	// present sees the staged expiry and a confirmed absent pane the parent
	// end. An unreadable pane is not an absence: the fence only proves the
	// close did not act, so it is reported as a refusal.
	switch probeState {
	case heldPanePresent:
		return h.escalateAuthorRefusal(ctx, request, owner, "staged_expired", "the staged step expired while the author remained present", false)
	case heldPaneAbsent:
		return h.escalateAuthorParentEnded(ctx, request, owner), nil
	}
	return h.escalateAuthorRefusal(ctx, request, owner, "pane_not_closed", "the close key is fenced and the author pane could not be read", false)
}

// endBoundOwedStage ends an owed step whose committed binding settled without
// a close. The stage release and the notice row commit together, so a process
// that stops between them cannot leave an open row that the next pass expires
// as deferred_expired (hk 7934). The notice retries from the stored outcome.
func (h *HubServer) endBoundOwedStage(ctx context.Context, deferral ladderDeferral, stage hubSpawnTask, previousID, roleKey, code, reason string) (hubEscalateAuthorResult, error) {
	reason = utf8PrefixWithin(reason, ladderDeferralReasonLimit)
	deferral.State = ladderDeferralNotice
	deferral.FinalCode = code
	deferral.Reason = reason
	deferral.LastMS = h.now().UnixMilli()
	err := h.releaseStagedRowNoting(ctx, stage.Request.RequestID, previousID, roleKey, func(ctx context.Context, tx *sql.Tx) error {
		return h.inbox.store.noteLadderDeferralEnd(ctx, tx, deferral)
	})
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	notified, sent, err := h.finishLadderNotice(ctx, deferral)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !sent {
		return hubEscalateAuthorResult{Code: "pending", Reason: ladderNoticePendingReason, Notified: notified}, nil
	}
	return hubEscalateAuthorResult{Code: code, Reason: reason, Notified: notified}, nil
}

// ladderLivePreviousID keeps a holder's role restore only while the job is
// still live. The holder read before a fence call can complete meanwhile, so
// the restore target is revalidated after the verdict.
func (h *HubServer) ladderLivePreviousID(ctx context.Context, app *fleet.App, job, previousID string) (restore, state, endReason string, ok bool) {
	if previousID == "" {
		return "", "", "", true
	}
	record, exists, err := app.ExistingJob(ctx, job)
	if err != nil || !exists {
		// Unreadable is not terminal: keep the stage for a retry.
		return "", "", "", false
	}
	state = escalateAuthorStr(record, "state")
	endReason = escalateAuthorStr(record, "end_reason")
	if hkTerminalState(state) {
		return "", state, endReason, true
	}
	return previousID, state, endReason, true
}

// withdrawUnboundOwedStage restores the role and notes why the step is still
// owed in the same transaction. The caller has verified that no close can run
// for the stage: it has no binding, or its request-scoped fence proved so.
func (h *HubServer) withdrawUnboundOwedStage(ctx context.Context, deferral ladderDeferral, stage hubSpawnTask, previousHolder, roleKey, reason string) (hubEscalateAuthorResult, error) {
	now := h.now().UnixMilli()
	err := h.releaseStagedRowNoting(ctx, stage.Request.RequestID, previousHolder, roleKey, func(ctx context.Context, tx *sql.Tx) error {
		return h.inbox.store.noteLadderStageWithdrawal(ctx, tx, deferral, reason, now)
	})
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	return hubEscalateAuthorResult{Code: deferredCode, Reason: reason, ExpiresAt: deferral.deadline().Format(time.RFC3339Nano), Notified: escalateAuthorNotNotified}, nil
}

func (deferral ladderDeferral) expiryReason() string {
	return "the deferred step lapsed 24 h after its first call; last reason " + deferral.Reason
}

func (h *HubServer) expireLadderDeferral(ctx context.Context, deferral ladderDeferral) (hubEscalateAuthorResult, error) {
	return h.endLadderDeferral(ctx, deferral, deferredExpiredCode, deferral.expiryReason())
}

// endLadderDeferral ends an owed step unlanded. The end is written first, as a
// notice row that holds the final code and reason; the owner's one event is
// sent after it, and the row becomes ended once the event is recorded. When
// the event is not recorded, the answer is pending and the row stays a notice:
// the next call or sweep sends the same event again.
func (h *HubServer) endLadderDeferral(ctx context.Context, deferral ladderDeferral, code, reason string) (hubEscalateAuthorResult, error) {
	reason = utf8PrefixWithin(reason, ladderDeferralReasonLimit)
	deferral.State = ladderDeferralNotice
	deferral.FinalCode = code
	deferral.Reason = reason
	deferral.LastMS = h.now().UnixMilli()
	if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
		return hubEscalateAuthorResult{}, err
	}
	notified, sent, err := h.finishLadderNotice(ctx, deferral)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !sent {
		return hubEscalateAuthorResult{Code: "pending", Reason: ladderNoticePendingReason, Notified: notified}, nil
	}
	return hubEscalateAuthorResult{Code: code, Reason: reason, Notified: notified}, nil
}

// finishLadderNotice sends the owner's event of an ended owed step and then marks
// the row ended. The event is the one the stored request names, so a resend
// after a restart carries the same event id. sent is false when the owner
// exists and its notice is not recorded: the row stays a notice.
func (h *HubServer) finishLadderNotice(ctx context.Context, deferral ladderDeferral) (notified string, sent bool, err error) {
	owner, err := h.escalateAuthorOwnerOf(ctx, deferral.Request.Job)
	if err != nil {
		return "", false, err
	}
	relayed := h.relayLaneEventContext(ctx, escalateAuthorRefusalEvent(deferral.Request, owner, deferral.FinalCode, deferral.Reason, false), nil)
	notified = escalateAuthorNotified(owner, relayed)
	if owner != "" && notified != escalateAuthorOwnerLane {
		return notified, false, nil
	}
	deferral.State = ladderDeferralEnded
	deferral.LastMS = h.now().UnixMilli()
	if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
		return notified, false, err
	}
	return notified, true, nil
}

// escalateAuthorOwner is the owner lane of a job's latest spawn, "" when unknown.
// A failed lookup reads as unknown; the owner notice of an owed step uses
// escalateAuthorOwnerOf, which keeps the step owed instead.
func (h *HubServer) escalateAuthorOwner(ctx context.Context, job string) string {
	owner, err := h.escalateAuthorOwnerOf(ctx, job)
	if err != nil {
		return ""
	}
	return owner
}

// escalateAuthorOwnerOf is the owner lane of a job's latest spawn, "" when the
// job has none. A read error is returned, not read as no owner, so an owed
// notice is never dropped because the lookup failed.
func (h *HubServer) escalateAuthorOwnerOf(ctx context.Context, job string) (string, error) {
	holder, err := h.inbox.store.latestSpawnForJob(ctx, job)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return holder.Owner, nil
}

// resumeDeferredLadderSteps is the sweep's share of the deferred steps: every
// open row is run again under the lock, through the same path a call takes. It
// runs on the quota reconcile tick, after expireStagedLadderSteps.
func (h *HubServer) resumeDeferredLadderSteps(ctx context.Context) {
	open, err := h.inbox.store.openLadderDeferrals(ctx)
	if err != nil {
		h.loopNoteSilentError(loopQuotaLadder, "hub_escalate_author_deferred.go:openLadderDeferrals", err)
		return
	}
	h.loopClearSilent("hub_escalate_author_deferred.go:openLadderDeferrals")
	for _, listed := range open {
		if ctx.Err() != nil {
			return
		}
		if err := h.resumeLadderDeferral(ctx, listed.TaskID, listed.PR); err != nil {
			h.logger.Warn("deferred ladder step retry failed; retrying on the next sweep", "task", listed.TaskID, "pr", listed.PR, "error", err)
		}
	}
}

// resumeLadderDeferral runs one open row. It reads the row under the lock, as it
// stands now: a call that landed, ended or superseded the step since the sweep
// listed it is not run from the listed copy.
func (h *HubServer) resumeLadderDeferral(ctx context.Context, taskID, pr string) error {
	if h.ladderSweepWait != nil {
		h.ladderSweepWait()
	}
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, taskID, pr)
	if err != nil || !found {
		return err
	}
	switch deferral.State {
	case ladderDeferralNotice:
		_, _, err = h.finishLadderNotice(ctx, deferral)
	case ladderDeferralWaiting:
		_, err = h.escalateAuthorOwed(ctx, deferral.Request, deferral)
	}
	return err
}
