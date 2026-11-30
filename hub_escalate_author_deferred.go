package panewire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"time"
)

// Deferred ladder steps (hk 7483; docs/escalate-author.md §Deferred steps).
//
// A round-5 step whose author cannot be replaced now (busy pane, dirty or
// unpushed worktree, a prompt or a refused close on screen) is not refused: the
// hub keeps one owed request per (task, PR) and answers rc 124 `deferred` with
// the reason and the time the window ends. A sweep re-runs owed requests through
// the same locked path, so every check runs again at each idle. A dirty or
// unpushed author is prompted once per request to commit and push.

const (
	// escalateDeferWindow is how long an owed step stays owed, counted from the
	// first call for its (task, PR). A later round supersedes the request but
	// not the window, so repeated calls cannot extend it.
	escalateDeferWindow = 24 * time.Hour
	// ladderPromptInFlight is how long a queued commit-and-push line counts as
	// sent before the sweep may queue it again (a line lost to a restart before
	// the node writer wrote it).
	ladderPromptInFlight = time.Minute

	deferReasonBusy        = "busy"
	deferReasonDirty       = "dirty"
	deferReasonUnpushed    = "unpushed"
	deferReasonWaiting     = "waiting"
	deferReasonPaneChanged = "pane_changed"

	// deferredCode is the result code of an owed step (rc 124, pending).
	deferredCode = "deferred"
	// The final codes end an owed step unlanded (rc 2, one owner event). A
	// refusal after the pane close stays rc 1 and is not one of these.
	deferredExpiredCode    = "deferred_expired"
	deferredSupersededCode = "deferred_superseded"
	taskClosedCode         = "task_closed"
	jobMismatchCode        = "job_mismatch"
	jobNotLiveCode         = "job_not_live"
)

// escalateAuthor is the handler's and the sweep's entry: one locked call per
// request. An owed step (a deferred row for its task and PR) is answered from
// its stored state first; otherwise the step runs and may defer.
func (h *HubServer) escalateAuthor(ctx context.Context, request hubEscalateAuthorRequest) (hubEscalateAuthorResult, error) {
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, request.Task, request.PR)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !found {
		return h.escalateAuthorStep(ctx, request, false)
	}
	if deferral.State == ladderDeferralEnded && deferral.Job != request.Job && !escalateAuthorPRFinal(deferral.FinalCode) {
		// An ended step answers its own job only. Another job of the chain (a
		// hand-over or a ladder successor that now holds the task) gets its own
		// step, run fresh; the ended row is dropped.
		if err := h.inbox.store.deleteLadderDeferral(ctx, request.Task, request.PR); err != nil {
			return hubEscalateAuthorResult{}, err
		}
		return h.escalateAuthorStep(ctx, request, false)
	}
	return h.escalateAuthorOwed(ctx, request, deferral)
}

// escalateAuthorPRFinal names the final codes that end the PR's step for any
// job of its chain: the window (deferred_expired) and the task's close.
func escalateAuthorPRFinal(code string) bool {
	return code == deferredExpiredCode || code == taskClosedCode
}

// escalateAuthorOwed answers a call for a (task, PR) whose step is owed.
func (h *HubServer) escalateAuthorOwed(ctx context.Context, request hubEscalateAuthorRequest, deferral ladderDeferral) (hubEscalateAuthorResult, error) {
	if deferral.State == ladderDeferralEnded {
		// The step ended unlanded already: the same answer, with no new event.
		return hubEscalateAuthorResult{Code: deferral.FinalCode, Reason: "the deferred step ended: " + deferral.FinalCode, Notified: escalateAuthorNotNotified}, nil
	}
	owner := h.escalateAuthorOwner(ctx, request.Job)
	// A step that already staged or placed its successor is in progress, not
	// owed: the window, the rebind (the task now names the successor) and the
	// round checks do not apply. The step answers its own placement.
	placing, err := h.ladderStepSuccessor(ctx, request)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	if !placing {
		if h.now().UnixMilli()-deferral.FirstMS >= escalateDeferWindow.Milliseconds() {
			return h.endLadderDeferral(ctx, request, owner, deferredExpiredCode, "the deferred step lapsed 24 h after its first call; last reason "+deferral.Reason)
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
				return h.endLadderDeferral(ctx, request, owner, code, why)
			}
			return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
		}
		if request.Round > deferral.Round {
			// The step runs once per PR: the later round replaces the owed request
			// and keeps the window. Its prompted flag is per round, so it starts
			// without one.
			deferral.Round = request.Round
			deferral.Job = request.Job
			deferral.Request = request
			if err := h.inbox.store.putLadderDeferral(ctx, deferral); err != nil {
				return hubEscalateAuthorResult{}, err
			}
		}
	}
	result, err := h.escalateAuthorStep(ctx, request, true)
	if err != nil {
		return result, err
	}
	return h.settleOwedStep(ctx, request, result)
}

// ladderStepSuccessor reports whether the step (job, round, PR) already staged
// or placed its successor: the successor job carries the step's identity.
func (h *HubServer) ladderStepSuccessor(ctx context.Context, request hubEscalateAuthorRequest) (bool, error) {
	next, _, ok := escalateAuthorJob(request.Job)
	if !ok {
		return false, nil
	}
	successor, err := h.inbox.store.latestSpawnForJob(ctx, next)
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
// step with its code: the row, and so the window's first call, is kept, and
// every retry answers the same code. The step has already filed the owner's
// event; the end is written only once that event is recorded, so a crash
// between the two repeats the decision and the same event id is deduplicated.
func (h *HubServer) settleOwedStep(ctx context.Context, request hubEscalateAuthorRequest, result hubEscalateAuthorResult) (hubEscalateAuthorResult, error) {
	switch {
	case result.Code == deferredCode || result.Code == "pending":
		return result, nil
	case result.Code == "", result.AuthorEnded, result.Code == "parent_ended", result.Code == "rebind_unconfirmed":
		return result, h.inbox.store.deleteLadderDeferral(ctx, request.Task, request.PR)
	}
	if owner := h.escalateAuthorOwner(ctx, request.Job); owner != "" && result.Notified != escalateAuthorOwnerLane {
		return hubEscalateAuthorResult{Code: "pending", Reason: "the owner's notice is not recorded yet; retry"}, nil
	}
	return result, h.markLadderDeferralEnded(ctx, request.Task, request.PR, result.Code)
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
		ExpiresAt: time.UnixMilli(deferral.FirstMS).Add(escalateDeferWindow).UTC().Format(time.RFC3339),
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

// endLadderDeferral ends an owed step unlanded and files the owner's one event.
// The event is recorded before the end is written: when the notice is not
// recorded, the step answers pending and stays owed, and the next sweep decides
// again, with the same event id.
func (h *HubServer) endLadderDeferral(ctx context.Context, request hubEscalateAuthorRequest, owner, code, reason string) (hubEscalateAuthorResult, error) {
	relayed := h.relayLaneEventContext(ctx, escalateAuthorRefusalEvent(request, owner, code, reason, false), nil)
	notified := escalateAuthorNotified(owner, relayed)
	if owner != "" && notified != escalateAuthorOwnerLane {
		return hubEscalateAuthorResult{Code: "pending", Reason: "the owner's notice is not recorded yet; retry"}, nil
	}
	if err := h.markLadderDeferralEnded(ctx, request.Task, request.PR, code); err != nil {
		return hubEscalateAuthorResult{}, err
	}
	return hubEscalateAuthorResult{Code: code, Reason: reason, Notified: notified}, nil
}

// markLadderDeferralEnded writes the final code on a stored owed step. It reads
// the row again, so a deferral written earlier in the same call is kept.
func (h *HubServer) markLadderDeferralEnded(ctx context.Context, taskID, pr, code string) error {
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, taskID, pr)
	if err != nil || !found {
		return err
	}
	deferral.State = ladderDeferralEnded
	deferral.FinalCode = code
	deferral.LastMS = h.now().UnixMilli()
	return h.inbox.store.putLadderDeferral(ctx, deferral)
}

// escalateAuthorOwner is the owner lane of a job's latest spawn, "" when unknown.
func (h *HubServer) escalateAuthorOwner(ctx context.Context, job string) string {
	holder, err := h.inbox.store.latestSpawnForJob(ctx, job)
	if err != nil {
		return ""
	}
	return holder.Owner
}

// resumeDeferredLadderSteps is the sweep's share of the deferred steps: every
// owed request is run again through escalateAuthor, which checks the author at
// that moment, lapses it past its window, or lands it. It runs on the quota
// reconcile tick, after expireStagedLadderSteps.
func (h *HubServer) resumeDeferredLadderSteps(ctx context.Context) {
	owed, err := h.inbox.store.waitingLadderDeferrals(ctx)
	if err != nil {
		h.loopNoteSilentError(loopQuotaLadder, "hub_escalate_author_deferred.go:waitingLadderDeferrals", err)
		return
	}
	h.loopClearSilent("hub_escalate_author_deferred.go:waitingLadderDeferrals")
	for _, deferral := range owed {
		if ctx.Err() != nil {
			return
		}
		if _, err := h.escalateAuthor(ctx, deferral.Request); err != nil {
			h.logger.Warn("deferred ladder step retry failed; retrying on the next sweep", "task", deferral.TaskID, "pr", deferral.PR, "error", err)
		}
	}
}
