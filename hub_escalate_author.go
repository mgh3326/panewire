package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/grade"
)

// `POST /v1/jobs/escalate-author` is the hub half of the review-round rule
// (hk:doc policy/model-families §The escalation ladder, operator decisions
// 137, 146 and 148): at round 5 mergewake's `panewire escalate-author` call
// asks the hub to start the author again one ladder step up. The CLI resolved
// the rung and the consult seat (it has the catalog and the selection core);
// the hub owns what only it has — the replaced job's stored submission, its
// checkout and its pane — so the successor continues the PR branch and
// one job holds the task.
//
// The hub stages a pinned successor and transfers the role, checks the live
// checkout without mutation, then closes the pane, marks the job lost and
// activates placement. Replay completes the staged handoff; success also
// requires the task binding. See docs/escalate-author.md.

const (
	// escalateAuthorWait is how long the hub waits for the successor's
	// placement. It bounds the HTTP call the CLI makes.
	escalateAuthorWait = 150 * time.Second
	// escalateAuthorMaxStep is the number of ladder steps one job chain takes.
	// The policy's round 7 is the design session's hold, not another step.
	escalateAuthorMaxStep = 1
	// escalateAuthorFindingsMax mirrors the CLI's findings bound.
	escalateAuthorFindingsMax = 32 << 10
	// ladderStepReasonPrefix opens the override reason a ladder-step spawn
	// carries (internal/fleet/outcome_ladder.go writes the rep row from it).
	ladderStepReasonPrefix = "ladder step "
)

var escalateAuthorPRPattern = regexp.MustCompile(`^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+#[1-9][0-9]*$`)

type hubEscalateAuthorRequest struct {
	Task                 string `json:"task"`
	Job                  string `json:"job"`
	PR                   string `json:"pr"`
	Round                int    `json:"round"`
	Findings             string `json:"findings"`
	Grade                string `json:"grade"`
	FromProfile          string `json:"from_profile"`
	FromEffort           string `json:"from_effort"`
	Profile              string `json:"profile"`
	Effort               string `json:"effort"`
	Step                 string `json:"step"`
	ConsultSeat          string `json:"consult_seat"`
	SelectionRefused     bool   `json:"selection_refused,omitempty"`
	SelectionUnavailable bool   `json:"selection_unavailable,omitempty"`
}

type hubEscalateAuthorResult struct {
	Job    string `json:"job,omitempty"`
	Rung   string `json:"rung,omitempty"`
	Code   string `json:"code,omitempty"`
	Reason string `json:"reason,omitempty"`
	// AuthorEnded marks a refusal after the old pane was closed: no author
	// runs on the task, whatever the code says.
	AuthorEnded bool `json:"author_ended,omitempty"`
	// Notified says whether the refusal's lane event reached the owner lane:
	// escalateAuthorOwnerLane when a durable row was enqueued for it, and
	// escalateAuthorNotNotified when none was. It is set from the relay result,
	// never from the code, and it is present on every refusal a current hub
	// answers. An absent field means an older hub, which the CLI reports as nothing.
	Notified string `json:"notified,omitempty"`
	// ExpiresAt is set on a deferred answer (code "deferred", rc 124): the RFC
	// 3339 UTC time the owed step lapses, 24 h after the first call for its
	// (task, PR). Reason then names the deferral: busy, dirty, unpushed,
	// waiting, pane_changed, placement, stage_expired or head_moved.
	ExpiresAt string `json:"expires_at,omitempty"`
}

const (
	escalateAuthorOwnerLane   = "owner-lane"
	escalateAuthorNotNotified = "none"
)

// escalateAuthorNotified names the notice state of a refusal from its relay
// result: the owner lane was notified only when an owner was named and the
// relay reached the owner's inbox. ID is set on any persisted row, including
// a filtered owner-notify receipt that is kept in hk only (Machine carries
// filteredDeliveryPrefix there), so that receipt answers none.
// Without an owner, or when the write failed, no inbox item exists and none is sent.
func escalateAuthorNotified(owner string, relayed relayLaneEventResult) string {
	filtered := strings.HasPrefix(relayed.Machine, filteredDeliveryPrefix)
	if owner != "" && relayed.ID != 0 && !filtered {
		return escalateAuthorOwnerLane
	}
	return escalateAuthorNotNotified
}

func (h *HubServer) handleEscalateAuthor(w http.ResponseWriter, r *http.Request) {
	if h.authenticate(r).kind != hubCallerOperator {
		hubUnauthorized(w)
		return
	}
	var request hubEscalateAuthorRequest
	if !decodeHubJSON(w, r, hubSpawnMaxBodyBytes, &request) {
		writeJSON(w, http.StatusBadRequest, hubEscalateAuthorResult{Code: "invalid_request", Reason: "request body is invalid"})
		return
	}
	if reason := request.refusal(); reason != "" {
		writeJSON(w, http.StatusBadRequest, hubEscalateAuthorResult{Code: "invalid_request", Reason: reason, Notified: escalateAuthorNotNotified})
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), escalateAuthorWait+30*time.Second)
	defer cancel()
	result, err := h.escalateAuthor(ctx, request)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, hubEscalateAuthorResult{Code: "hub_error", Reason: err.Error()})
		return
	}
	if result.Code != "" && result.Notified == "" {
		// The refusals that file a lane event set Notified from their relay
		// result. What is left answers without a relay at all (pending: the
		// step is retried and nothing is filed), so none was sent.
		result.Notified = escalateAuthorNotNotified
	}
	writeJSON(w, http.StatusOK, result)
}

// refusal validates the request shape. The findings text is already bounded by
// the CLI; the hub bounds it again because the route is reachable directly.
func (r hubEscalateAuthorRequest) refusal() string {
	switch {
	case !escalateAuthorNumeric(r.Task):
		return "task must be a task id"
	case !hubJobIDPattern.MatchString(r.Job):
		return "job must be a job id"
	case !escalateAuthorPRPattern.MatchString(r.PR):
		return "pr must be owner/repo#N"
	case r.Round < 1:
		return "round must be at least 1"
	case r.Findings == "" || len(r.Findings) > escalateAuthorFindingsMax:
		return "findings must be a non-empty JSON array within the bound"
	case json.Unmarshal([]byte(r.Findings), &[]json.RawMessage{}) != nil:
		return "findings must be a JSON array"
	case r.Grade == "":
		return "grade is required"
	}
	return ""
}

// escalateAuthorStep starts the successor or returns a refusal. Everything that
// can be checked is checked before the old pane is touched: the successor's
// submission, the rung, the pane and the worktree. A refusal before the pane
// close changes nothing and the PR goes on to its next round. A busy author, a
// dirty or unpushed worktree, a close the node refused on a prompt or a changed
// pane, and a placement the quota gate refused for now defer the step instead
// (escalateAuthor, hub_escalate_author_deferred.go).
// A refusal after the close (a successor that does not place, a claim the store
// refuses, a record that cannot be written) has ended the author; it carries
// AuthorEnded, and a replay of the same (job, round) finishes a step that
// stopped half way. A completed author with no pane starts from the pushed
// PR head and needs no close. deferral is set for a request that is already owed.
// The caller holds ladderMu.
func (h *HubServer) escalateAuthorStep(ctx context.Context, request hubEscalateAuthorRequest, deferral *ladderDeferral) (hubEscalateAuthorResult, error) {
	holder, err := h.inbox.store.latestSpawnForJob(ctx, request.Job)
	if err != nil {
		return h.escalateAuthorRefusal(ctx, request, "", "job_unknown", "no spawn operation for "+request.Job, false)
	}
	if hubSpawnArg(holder.Request.Args, "--role") == "worker" && hubSpawnArg(holder.Request.Args, "--task") == request.Task {
		text := fmt.Sprintf("[panewire] ESC | legacy_worker_submission: job %s uses the retired worker role; its ladder successor was not started. Decide how to continue task %s.", request.Job, request.Task)
		relayed := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: fmt.Sprintf("ladder-step:%s:%d:legacy_worker_submission", request.Job, request.Round), JobID: request.Job, OwnerLane: holder.Owner, NotifyType: "decision", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1}, nil)
		return hubEscalateAuthorResult{Code: "legacy_worker_submission", Reason: "the stored worker role is retired; its ladder successor was not started", Notified: escalateAuthorNotified(holder.Owner, relayed)}, nil
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return hubEscalateAuthorResult{}, err
	}
	owner := holder.Owner
	// A kept author's pane is protected: the ladder never closes it, so the
	// step is refused before any close is attempted (hk 5295).
	if hubSpawnHasBoolFlag(holder.Request.Args, "--keep") {
		return h.escalateAuthorKept(ctx, request, owner)
	}
	newJob, _, ok := escalateAuthorJob(request.Job)
	if !ok {
		return h.escalateAuthorRefusal(ctx, request, owner, "no_rung", "the ladder step limit is reached", false)
	}
	endReason := fleet.LadderStepEndReason(request.Round, newJob)
	if len(endReason) > 128 || !validNodeEndReason(endReason) {
		return h.escalateAuthorRefusal(ctx, request, owner, "successor_invalid", "invalid ladder end reason", false)
	}
	prior, priorErr := h.inbox.store.latestLadderSpawnForJob(ctx, newJob)
	if priorErr != nil && !errors.Is(priorErr, sql.ErrNoRows) {
		return hubEscalateAuthorResult{}, priorErr
	}
	staged := priorErr == nil
	record, exists, err := app.ExistingJob(ctx, request.Job)
	if err != nil || !exists {
		if staged {
			return hubEscalateAuthorResult{Code: "pending", Reason: "the author's record is unreadable; retry"}, nil
		}
		return h.escalateAuthorRefusal(ctx, request, owner, "job_unreadable", "the job's hk record is unreadable", false)
	}
	owner = firstNonempty(escalateAuthorStr(record, "owner_lane"), owner)
	submission, spawn, rebuilt, err := validateLadderHolder(holder.Request, request.Grade, owner)
	if err != nil {
		return h.escalateAuthorRefusal(ctx, request, owner, "job_unreadable", err.Error(), false)
	}
	if len(rebuilt) != 0 {
		h.logger.Info("rebuilt stored ladder submission fields", "job", request.Job, "fields", rebuilt)
	}
	// Identity rule (hk 5573): the author a step replaces is the chain head, the
	// job the task's binding (hk refs.job_id) names, whether it is the original
	// implementer or a successor in its chain: a quota-stop or pool hand-over
	// successor ("<job>-q<n>") or an earlier ladder successor ("-l<n>"). A
	// successor's submission names --parent-job and no --task, so its stored
	// submission cannot say which task it holds; the record's task id and the
	// live binding (escalateAuthorTaskStop) do, and refuse any job that is
	// not the current holder, naming the one that is. Here only the shape of
	// the stored submission is checked: the right job, an implementer, and a
	// task that is the request's or inherited.
	if spawn.Job != request.Job || spawn.Role != "implementer" || spawn.Task != "" && spawn.Task != request.Task {
		return h.escalateAuthorRefusal(ctx, request, "", "job_mismatch", "the job is not an implementer of task "+request.Task, false)
	}
	roleKey := fleet.SpawnRoleKey(request.Task, spawn.Role, spawn.ReviewPass)
	// The record's own task binding: a job the task was rebound away from is
	// not the task's author, whatever its stored submission says.
	if bound := escalateAuthorScalar(record["task_id"]); bound != "" && bound != request.Task {
		return h.escalateAuthorRefusal(ctx, request, owner, "job_mismatch", "the job is bound to task "+bound+", not "+request.Task, false)
	}
	identity := prior.Request.LadderStep
	sameStep := identity != nil && identity.Parent == request.Job && identity.Round == request.Round && identity.PR == request.PR
	if deferral == nil && !sameStep {
		stale, err := h.inbox.store.hasStaleLadderSpawn(ctx, newJob, request)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if stale {
			return h.escalateAuthorRefusal(ctx, request, owner, "worktree_unreadable", stagedCheckoutChanged, false)
		}
	}
	if staged && prior.Status == "staged" && paneLessLadderStage(prior) {
		// An interrupted caller left a spec, but no pane was closed. Discard
		// it and build a new one from the current PR.
		if deferral != nil {
			if deferral.windowElapsed(h.now()) {
				return h.withdrawExpiredOwedStage(ctx, *deferral, prior, "", roleKey)
			}
			if _, err := h.withdrawUnboundOwedStage(ctx, *deferral, prior, "", roleKey, deferral.Reason); err != nil {
				return hubEscalateAuthorResult{}, err
			}
		} else if err := h.releaseStagedRow(ctx, prior.Request.RequestID, "", roleKey); err != nil {
			return hubEscalateAuthorResult{}, err
		}
		staged = false
	}
	if staged {
		if !sameStep {
			if escalateAuthorStr(record, "state") == "lost" {
				return h.escalateAuthorRefusal(ctx, request, owner, "job_changed", "a different ladder step already owns the successor", true)
			}
			if prior.Status != "staged" {
				return hubEscalateAuthorResult{Code: "pending", Reason: "another ladder step owns the successor; retry its original request"}, nil
			}
			probe := h.probeHeldPane(ctx, spawnHolderHost(holder), holder.Outcome.Pane, heldAgentName(holder, record))
			if probe.state == heldPaneUnknown {
				return hubEscalateAuthorResult{Code: "pending", Reason: "author pane state is unknown; retry"}, nil
			}
			return h.escalateAuthorRefusal(ctx, request, owner, "job_changed", "a different ladder step already owns the successor", probe.state == heldPaneAbsent)
		}
		if prior.Status != "staged" {
			return h.escalateAuthorOutcome(ctx, app, request, owner, newJob, prior, deferral)
		}
	}
	state := escalateAuthorStr(record, "state")
	resume := state == "lost" && escalateAuthorStr(record, "end_reason") == endReason
	// An author's first READY completes its hk record and frees its task role,
	// and the author goes on fixing the PR's findings in the same pane through
	// every later review round (hk 5521). A completed record is therefore not a
	// dead author: its pane decides, below. hk keeps the record terminal, so no
	// lost mark is written over it and no reservation is carried over from it.
	finished := state == "completed"
	name := heldAgentName(holder, record)
	machine := spawnHolderHost(holder)
	probeAuthor := func() heldProbe {
		if finished && !nodeCommandPaneIDPattern.MatchString(holder.Outcome.Pane) {
			return h.probeSpawnHolder(ctx, holder, record)
		}
		return h.probeHeldPane(ctx, machine, holder.Outcome.Pane, name)
	}
	var probe heldProbe
	probed := false
	if staged && !resume && deferral.unboundStageExpired(prior, h.now()) {
		previousHolder := ""
		if state == "claimed" || state == "spawned" {
			previousHolder = holder.Request.RequestID
		}
		if deferral.windowElapsed(h.now()) {
			return h.withdrawExpiredOwedStage(ctx, *deferral, prior, previousHolder, roleKey)
		}
		if finished || previousHolder != "" {
			probe = probeAuthor()
			probed = true
			if probe.state == heldPanePresent || deferral.windowElapsed(h.now()) {
				return h.withdrawExpiredOwedStage(ctx, *deferral, prior, previousHolder, roleKey)
			}
		}
	}
	if !resume {
		// A live author's refusal releases the stage at once: a task that moved
		// to another job or closed supersedes the staged successor, and leaving
		// it to the expiry pass would file a second, different event and could
		// keep it forever (hk 5631). The live holder gets its role back.
		stageID := ""
		if staged {
			stageID = prior.Request.RequestID
		}
		liveHolder := ""
		if state == "claimed" || state == "spawned" {
			liveHolder = holder.Request.RequestID
		}
		if result, stop, err := h.reconcileStagedLadderStage(ctx, app, request, owner, stageID, roleKey, liveHolder); err != nil {
			return hubEscalateAuthorResult{}, err
		} else if stop {
			return result, nil
		}
	}
	if state != "claimed" && state != "spawned" && !resume && !finished {
		if staged && hkTerminalState(state) {
			if result, stop, err := h.withdrawStageResult(ctx, prior.Request.RequestID, "", roleKey); stop {
				return result, err
			}
			return h.escalateAuthorParentEnded(ctx, request, owner), nil
		}
		return h.escalateAuthorRefusal(ctx, request, owner, "job_not_live", "the job's record is "+state, false)
	}
	if !resume && (escalateAuthorStr(record, "profile") != "" && escalateAuthorStr(record, "profile") != request.FromProfile || escalateAuthorStr(record, "effort") != "" && request.FromEffort != "" && escalateAuthorStr(record, "effort") != request.FromEffort) {
		return h.escalateAuthorRefusal(ctx, request, owner, "job_changed", "the author rung changed", false)
	}
	var next fleet.Submission
	if !resume {
		if !probed {
			probe = probeAuthor()
		}
		// A committed binding is decided by its verdict, never by an inventory
		// read, so an unknown probe goes to the frozen fence below.
		if probe.state == heldPaneUnknown && stagedLadderClose(prior) == nil {
			return hubEscalateAuthorResult{Code: "pending", Reason: "the author pane state is unknown; retry"}, nil
		}
	}
	paneLess := finished && probe.state == heldPaneAbsent
	if paneLess && staged {
		if stagedLadderClose(prior) == nil {
			// hk keeps a completed record terminal, so it cannot show who closed
			// the pane. The reconciler reads the stage's close verdict through the
			// fence: a closed pane goes on to activation, a pane that was never
			// closed, or was gone already, lost its author independently.
			action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: prior})
			switch {
			case err != nil:
				return hubEscalateAuthorResult{}, err
			case action == ladderKeep:
				return ladderStageKept, nil
			case action == ladderRelease:
				if err := h.releaseStagedRow(ctx, prior.Request.RequestID, "", roleKey); err != nil {
					return hubEscalateAuthorResult{}, err
				}
				return h.escalateAuthorParentEnded(ctx, request, owner), nil
			}
		}
		// The pane probe may have waited while the task was rebound or closed:
		// read the binding again before a closed stage is activated. A moved or
		// closed task releases the stage; an unreadable one keeps it pending.
		// A committed binding goes on to the verdict rules below with that same
		// recheck made.
		if result, stop, err := h.reconcileStagedLadderStage(ctx, app, request, owner, prior.Request.RequestID, roleKey, ""); err != nil {
			return hubEscalateAuthorResult{}, err
		} else if stop {
			return result, nil
		}
	}
	if staged {
		next = prior.Request
	} else {
		if !paneLess && (resume || probe.state != heldPanePresent) {
			if deferral != nil && !resume {
				// An owed step whose author's pane ended before any close: the step
				// has no author left, so it ends rather than refusing.
				return h.escalateAuthorRefusal(ctx, request, owner, jobNotLiveCode, "the author's pane is gone", false)
			}
			return h.escalateAuthorRefusal(ctx, request, owner, "job_not_marked", "the author is gone without a staged successor", true)
		}
		if !paneLess && !validNodeCommandPath(probe.row.Cwd) {
			return h.escalateAuthorRefusal(ctx, request, owner, "worktree_unreadable", "the author pane has no readable working directory", false)
		}
		if !paneLess && !nodePaneIdleStatus[probe.row.AgentStatus] {
			return h.deferLadderStep(ctx, request, deferReasonBusy, holder, false)
		}
		if request.Profile == "" || request.Step == "" {
			if request.SelectionUnavailable {
				return hubEscalateAuthorResult{}, fmt.Errorf("the successor selection is unavailable; retry")
			}
			if request.SelectionRefused {
				return h.escalateAuthorRefusal(ctx, request, owner, "quota_refused", "the selection quota gate refused the successor", false)
			}
			return h.escalateAuthorRefusal(ctx, request, owner, "no_rung", "the policy has no step left for this seat", false)
		}
		if app.Quota == nil {
			return hubEscalateAuthorResult{}, fmt.Errorf("the hub has no quota catalog")
		}
		rows, err := app.Quota.Catalog(ctx)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !escalateAuthorRung(rows, request) {
			return h.escalateAuthorRefusal(ctx, request, owner, "no_rung", "the rung is no longer admitted", false)
		}
		next, err = escalateAuthorSubmission(submission, request, newJob)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if paneLess {
			if code, why := h.setLadderPRCheckout(ctx, app, request, newJob, record, &next); code != "" {
				if code == "pending" {
					return hubEscalateAuthorResult{Code: code, Reason: why}, nil
				}
				return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
			}
		} else {
			host := spawnHolderHost(holder)
			if host == "" {
				return h.escalateAuthorRefusal(ctx, request, owner, "pane_unavailable", "the holder host is unknown", false)
			}
			setEscalateAuthorHost(&next, host)
			if next.Repository.Checkout == nil || next.Repository.Checkout.Mode != "branch" {
				return h.escalateAuthorRefusal(ctx, request, owner, "worktree_unreadable", "the author has no branch checkout", false)
			}
			var initial nodeWorktreeInspectResult
			if !h.nodeCall(ctx, host, nodeCommandWorktreeInspect, nodeWorktreeInspectArgs{Cwd: probe.row.Cwd, ExpectedDir: next.Repository.Checkout.Dir}, spawnHeldPaneActWait, &initial) || !escalateCheckoutMatches(initial.Worktree, next.Repository.Checkout) || !nodeShaPattern.MatchString(initial.Worktree.Head) {
				return h.escalateAuthorRefusal(ctx, request, owner, "worktree_unreadable", "the pane is not in the expected branch checkout", false)
			}
			next.Repository.Checkout.Sha = initial.Worktree.Head
			next.Repository.Checkout.VerifyReuse = true
		}
		next.LadderStep = &fleet.LadderStepIdentity{Parent: request.Job, Round: request.Round, PR: request.PR, Profile: request.Profile, Effort: request.Effort}
		if _, err := fleet.ValidateSubmission(next); err != nil {
			return h.escalateAuthorRefusal(ctx, request, owner, "successor_invalid", err.Error(), false)
		}
		previousID, previousRole := holder.Request.RequestID, roleKey
		if finished {
			// The completed author's role is free already (or is freed now): the
			// successor claims it fresh instead of taking it over.
			previousID = ""
			if err := h.inbox.store.releaseCompletedSpawnRole(ctx, holder.Request.RequestID, roleKey); err != nil {
				return hubEscalateAuthorResult{}, err
			}
		} else if spawn.ParentJob != "" {
			// A successor holds the task role only when its predecessor was live
			// to hand it over: one handed over from a completed author claimed
			// none (hk 5573). A role nobody holds is claimed fresh; one the
			// successor holds is taken over; another holder refuses the claim.
			ownerID, _, _, ownerErr := h.inbox.store.spawnRoleOwner(ctx, roleKey)
			switch {
			case errors.Is(ownerErr, sql.ErrNoRows):
				previousID = ""
			case ownerErr != nil:
				return hubEscalateAuthorResult{}, ownerErr
			case ownerID != holder.Request.RequestID:
				previousID = ""
			}
		}
		if deferral != nil && deferral.windowElapsed(h.now()) {
			// The owed window ended before any binding: the step ends through
			// its notice row, so the owner hears once at equality.
			return h.expireLadderDeferral(ctx, *deferral)
		}
		prior, _, err = h.inbox.store.claimSpawnReplacing(ctx, next, newJob, owner, h.now().UTC(), previousID, previousRole, "staged", "")
		if err != nil {
			return h.escalateAuthorRefusal(ctx, request, owner, "claim_refused", err.Error(), false)
		}
		staged = true
	}
	// A committed binding is settled through its own fence before any
	// inventory-dependent handling, including an absent or unreadable pane.
	boundAtEntry := stagedLadderClose(prior)
	if !resume && (probe.state == heldPanePresent || boundAtEntry != nil) {
		// A completed author's role was free before the stage, and a
		// reservation is never restored to a terminal job.
		previousHolder := holder.Request.RequestID
		if finished {
			previousHolder = ""
		}
		cancel := func(code, why string) (hubEscalateAuthorResult, error) {
			result, stop, err := h.withdrawStageResult(ctx, prior.Request.RequestID, previousHolder, roleKey)
			if err != nil {
				return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
			}
			if stop {
				return result, nil
			}
			if code == "pending" {
				return hubEscalateAuthorResult{Code: code, Reason: why}, nil
			}
			return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
		}
		// deferCancel withdraws the stage (the holder's role is restored) and then
		// owes the step: a deferred request never keeps the stage.
		deferCancel := func(reason string, prompt bool) (hubEscalateAuthorResult, error) {
			result, stop, err := h.withdrawStageResult(ctx, prior.Request.RequestID, previousHolder, roleKey)
			if err != nil {
				return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
			}
			if stop {
				return result, nil
			}
			return h.deferLadderStep(ctx, request, reason, holder, prompt)
		}
		bound := stagedLadderClose(prior)
		if bound == nil {
			if deferral.unboundStageExpired(prior, h.now()) {
				return h.withdrawExpiredOwedStage(ctx, *deferral, prior, previousHolder, roleKey)
			}
			if h.now().After(prior.Deadline) {
				return cancel("staged_expired", "the staged step expired while the author remained present")
			}
			if !validNodeCommandPath(probe.row.Cwd) {
				return cancel("worktree_unreadable", "the author pane has no readable working directory")
			}
			if !nodePaneIdleStatus[probe.row.AgentStatus] {
				return deferCancel(deferReasonBusy, false)
			}
			if code, why := h.escalateAuthorWorktreeUsable(ctx, holder, next.Repository.Checkout, probe.row.Cwd); code != "" {
				if why == stagedCheckoutChanged && deferral != nil {
					return h.withdrawUnboundOwedStage(ctx, *deferral, prior, previousHolder, roleKey, deferReasonHeadMoved)
				}
				// The pane is idle here, so a dirty or unpushed tree is prompted once.
				switch code {
				case "worktree_dirty":
					return deferCancel(deferReasonDirty, true)
				case "worktree_unpushed":
					return deferCancel(deferReasonUnpushed, true)
				}
				return cancel(code, why)
			}
			if err := h.planLadderSuccessor(ctx, next); err != nil {
				// The quota gate's busy-account refusal is for now: the step is owed
				// and the sweep plans the same rung again (the CLI picked it). Any
				// other placement refusal is final.
				if strings.Contains(err.Error(), accountBusyNearWeeklyLimit) {
					return deferCancel(deferReasonPlacement, false)
				}
				code, why := escalateAuthorPlanRefusal(err)
				return cancel(code, why)
			}
			// The task's binding is read again right before the irreversible step:
			// a replacement may have rebound it since staging. The helper files a
			// refusal itself; an unreadable binding is a retry and files nothing.
			// Any stop releases the stage, because the close has not happened and
			// the retry stages it again.
			if code, why := h.escalateAuthorTaskStop(ctx, app, request); code != "" {
				return cancel(code, why)
			}
		}
		// A completed author's end leaves no hk record, so a first step writes
		// its intent on the staged row after the screen is saved and just
		// before the close is requested: a stop during the capture leaves none.
		// A committed binding is never captured or sent again: its recovery
		// reads the node through the binding's own nonacting fence.
		var verdict ladderVerdict
		if bound == nil {
			candidate := h.ladderCloseCandidate(ctx, holder, name, probe.row, record, deferral)
			if candidate == nil {
				return hubEscalateAuthorResult{Code: "pending", Reason: "the close binding is unavailable; retry"}, nil
			}
			var dispatch ladderDispatch
			prior, verdict, dispatch = h.closeStepLadder(ctx, holder, name, probe.row, prior, *candidate, deferral)
			switch dispatch {
			case ladderDispatchExpired:
				return h.withdrawExpiredOwedStage(ctx, *deferral, prior, previousHolder, roleKey)
			case ladderDispatchRetry:
				return hubEscalateAuthorResult{Code: "pending", Reason: "the close binding could not be stored; retry"}, nil
			}
			bound = stagedLadderClose(prior)
			if bound == nil {
				if dispatch == ladderDispatchVerdict {
					// The screen could not be saved, so no close was sent and
					// nothing was bound: the base refusal, stage released.
					if err := h.releaseStagedRow(ctx, prior.Request.RequestID, previousHolder, roleKey); err != nil {
						return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
					}
					return h.escalateAuthorRefusal(ctx, request, owner, "pane_not_closed", "the author pane could not be closed: "+firstNonempty(verdict.reason, verdict.state), false)
				}
				return hubEscalateAuthorResult{Code: "pending", Reason: "the close binding could not be stored; retry"}, nil
			}
			if dispatch == ladderDispatchUnanswered {
				// The frame may exist with no readable verdict: settle the
				// frozen binding through its fence, never another acting close.
				var err error
				if verdict, err = h.stagedCloseVerdict(ctx, prior); err != nil {
					return hubEscalateAuthorResult{}, err
				}
			}
		} else if bound.Protocol == fleet.LadderCloseProtocolV1 {
			var err error
			if verdict, err = h.stagedCloseVerdict(ctx, prior); err != nil {
				return hubEscalateAuthorResult{}, err
			}
		}
		if bound.Protocol == fleet.LadderCloseProtocolV1 {
			action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: prior, verdict: &verdict, predecessorLive: !finished})
			if err != nil {
				return hubEscalateAuthorResult{}, err
			}
			if action == ladderKeep {
				return ladderStageKept, nil
			}
			if action == ladderActivate && probe.state == heldPaneUnknown {
				h.escalateAuthorUnresolved(ctx, prior.Request.LadderStep, prior.Owner)
				return ladderStageKept, nil
			}
			if action == ladderRelease {
				// A scoped fence that proves nothing acted withdraws an owed
				// stage instead of ending it: the role is restored, the
				// original window and cutoff stay, and a clean idle restages.
				if bound.RequestOnly && verdict.state == nodeLadderFenced {
					return h.withdrawFencedBoundStage(ctx, app, request, owner, prior, *bound, deferral, previousHolder, roleKey, probe.state, verdict.scope)
				}
				if deferral != nil && verdict.state == nodeLadderFenced && deferral.windowElapsed(h.now()) {
					// A K-wide tombstone at the owed cutoff is a bound refusal,
					// settled atomically with the owed notice.
					return h.endBoundOwedStage(ctx, *deferral, prior, previousHolder, roleKey, "pane_not_closed", "the author pane could not be closed: the close key is fenced")
				}
				// A known refusal of a binding still held at the owed cutoff is
				// final: refreshing the owed reason would let the next pass
				// report deferred_expired. Before the cutoff the guard
				// deferrals keep their existing behavior.
				if deferral != nil && verdict.answered && verdict.state == nodeLadderRefused && deferral.windowElapsed(h.now()) {
					return h.endBoundOwedStage(ctx, *deferral, prior, previousHolder, roleKey, "pane_not_closed", "the author pane could not be closed: "+firstNonempty(verdict.reason, verdict.state))
				}
				// The node closed nothing (a guard refused, or a fence was
				// recorded), or the pane was gone already: the stage is
				// released, and no fence is needed for a K the node answered.
				if err := h.releaseStagedRow(ctx, prior.Request.RequestID, previousHolder, roleKey); err != nil {
					return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
				}
				if verdict.state == nodeLadderGone || probe.state == heldPaneAbsent {
					return h.escalateAuthorParentEnded(ctx, request, owner), nil
				}
				// A prompt on screen or a pane that changed keeps the step owed.
				if reason, ok := deferReasonForClose(verdict); ok {
					return h.deferLadderStep(ctx, request, reason, holder, false)
				}
				return h.escalateAuthorRefusal(ctx, request, owner, "pane_not_closed", "the author pane could not be closed: "+firstNonempty(verdict.reason, verdict.state), false)
			}
		} else {
			action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: prior, predecessorLive: !finished})
			if err != nil {
				return hubEscalateAuthorResult{}, err
			}
			if action == ladderKeep {
				return ladderStageKept, nil
			}
			if action == ladderRelease {
				if err := h.releaseStagedRow(ctx, prior.Request.RequestID, previousHolder, roleKey); err != nil {
					return hubEscalateAuthorResult{}, fmt.Errorf("cannot cancel staged step: %w", err)
				}
				return h.escalateAuthorRefusal(ctx, request, owner, "pane_not_closed", "the author pane could not be closed", false)
			}
		}
	}
	if !resume && !finished {
		lost, why := h.markHolderJobLostBecause(ctx, app, holder, name, endReason)
		if !lost {
			return h.escalateAuthorRefusal(ctx, request, owner, "job_not_marked", why, true)
		}
		if why == nodeJobMarkLostCompleted || why == "hk_lost" {
			current, exists, readErr := app.ExistingJob(ctx, request.Job)
			if readErr != nil || !exists {
				return hubEscalateAuthorResult{Code: "pending", Reason: "the predecessor's end reason is unconfirmed; retry"}, nil
			}
			if hkTerminalState(escalateAuthorStr(current, "state")) && !(escalateAuthorStr(current, "state") == "lost" && escalateAuthorStr(current, "end_reason") == endReason) {
				if result, stop, err := h.withdrawStageResult(ctx, prior.Request.RequestID, "", roleKey); stop {
					return result, err
				}
				return h.escalateAuthorParentEnded(ctx, request, owner), nil
			}
			if escalateAuthorStr(current, "state") != "lost" || escalateAuthorStr(current, "end_reason") != endReason {
				return hubEscalateAuthorResult{Code: "pending", Reason: "the predecessor's end reason is unconfirmed; retry"}, nil
			}
		}
	}
	freshCheckout := paneLessLadderStage(prior)
	if freshCheckout {
		code, why := h.escalateAuthorTaskStop(ctx, app, request)
		if deferral.unboundStageExpired(prior, h.now()) {
			return h.withdrawExpiredOwedStage(ctx, *deferral, prior, "", roleKey)
		}
		if code != "" {
			if err := h.releaseStagedRow(ctx, next.RequestID, "", roleKey); err != nil {
				return hubEscalateAuthorResult{}, err
			}
			if code == "pending" {
				return hubEscalateAuthorResult{Code: code, Reason: why}, nil
			}
			return h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
		}
	} else if result, stop, err := h.reconcileStagedLadderStage(ctx, app, request, owner, next.RequestID, roleKey, ""); err != nil {
		return hubEscalateAuthorResult{}, err
	} else if stop {
		return result, nil
	}
	if err := h.activateStagedRow(ctx, next.RequestID, next.DeadlineSeconds); err != nil {
		if current, readErr := h.inbox.store.spawnTask(ctx, next.RequestID); readErr == nil && current.Status != "staged" {
			return h.escalateAuthorOutcome(ctx, app, request, owner, newJob, current, deferral)
		}
		if freshCheckout {
			if releaseErr := h.releaseStagedRow(ctx, next.RequestID, "", roleKey); releaseErr != nil {
				return hubEscalateAuthorResult{}, releaseErr
			}
		}
		return h.escalateAuthorRefusal(ctx, request, owner, "claim_refused", err.Error(), !freshCheckout)
	}
	select {
	case h.spawnKick <- struct{}{}:
	default:
	}
	prior, err = h.inbox.store.spawnTask(ctx, next.RequestID)
	if err != nil {
		return hubEscalateAuthorResult{Code: "pending", Reason: "successor operation unavailable; retry"}, nil
	}
	return h.escalateAuthorOutcome(ctx, app, request, owner, newJob, prior, deferral)
}

// escalateAuthorTaskStop reads the task's live binding (hk refs.job_id) and
// names why a step the task no longer names its author for must stop: a
// replacement started with --parent-job rebinds the task, holds no task role of
// its own, and leaves the old author's record and pane behind, so the record's
// own task id and the free role prove nothing. code is "" when the step goes
// on, "pending" for an unreadable binding (a retry, not a refusal), or the
// refusal code job_mismatch or task_closed.
func (h *HubServer) escalateAuthorTaskStop(ctx context.Context, app *fleet.App, request hubEscalateAuthorRequest) (code, reason string) {
	status, err := app.TaskStatus(ctx, request.Task)
	switch {
	case err != nil:
		return "pending", "the task's binding is unreadable; retry"
	case status.JobID != request.Job:
		return "job_mismatch", "the current implementer is " + firstNonempty(status.JobID, "no job") + " (the task is bound to it), not " + request.Job
	case hkTaskTerminalState(status.State):
		// The PR the step was asked for is done: there is no author to replace.
		return "task_closed", "the task is " + status.State
	}
	return "", ""
}

// reconcileStagedLadderStage is the staged-handoff check every activation path
// shares: the handler, the replay of a lost author's step and the expiry pass
// all read the task's live binding immediately before they activate a staged
// successor (hk 5631). A task that moved to another job, or closed, cancels the
// stage through the reconciler (which keeps an ambiguous one) and is never
// dispatched; the refusal is filed once, after the release. An unreadable
// binding stops the step as a retry and keeps the stage.
//
// liveHolder names the predecessor whose live reservation the stage took, or
// "" when it ended. Only a live holder gets its role back: a terminal job is
// never handed a reservation again.
func (h *HubServer) reconcileStagedLadderStage(ctx context.Context, app *fleet.App, request hubEscalateAuthorRequest, owner, stageID, roleKey, liveHolder string) (hubEscalateAuthorResult, bool, error) {
	code, why := h.escalateAuthorTaskStop(ctx, app, request)
	switch code {
	case "":
		return hubEscalateAuthorResult{}, false, nil
	case "pending":
		return hubEscalateAuthorResult{Code: code, Reason: why}, true, nil
	}
	if stageID != "" {
		if result, stop, err := h.withdrawStageResult(ctx, stageID, liveHolder, roleKey); err != nil {
			return hubEscalateAuthorResult{}, false, fmt.Errorf("cannot release staged step: %w", err)
		} else if stop {
			return result, true, nil
		}
	}
	result, _ := h.escalateAuthorRefusal(ctx, request, owner, code, why, false)
	return result, true, nil
}

// planLadderSuccessor runs the read-only placement plan for the successor and
// returns nil when it admits the request. The caller reports a refusal with
// escalateAuthorPlanRefusal, which keeps the plan's own code and text.
func (h *HubServer) planLadderSuccessor(ctx context.Context, request fleet.Submission) error {
	if h.ladderPlan != nil {
		return h.ladderPlan(ctx, request)
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return err
	}
	h.bindPlacement(app, planOnlyTransport{})
	planCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	plan, err := app.PlanSubmission(planCtx, request)
	if err != nil {
		return err
	}
	if plan.Host != hubSpawnArg(request.Args, "--host") {
		return fmt.Errorf("the plan selected host %q instead of the pinned host %q", plan.Host, hubSpawnArg(request.Args, "--host"))
	}
	return nil
}

// escalateAuthorPlanRefusal names a refused plan from the refusal table: the
// closed-set code the spawn route reports, and the plan's own text. A seat or
// host refusal (NO_ROLE_CANDIDATE at rc 77, an unknown host) is not a quota
// reading, so it is not reported as quota_refused.
func escalateAuthorPlanRefusal(err error) (code, reason string) {
	return firstNonempty(fleet.SpawnRefusalCode(err.Error(), fleet.ErrorCode(err)), "placement"), err.Error()
}

func (h *HubServer) escalateAuthorOutcome(ctx context.Context, app *fleet.App, request hubEscalateAuthorRequest, owner, job string, task hubSpawnTask, deferral *ladderDeferral) (hubEscalateAuthorResult, error) {
	if task.Status == "waiting" {
		// A conditioned successor is queued, not refused: waiting is not a
		// placement outcome, and the queue ends or releases it.
		return hubEscalateAuthorResult{Code: "pending", Reason: "successor is queued for its start conditions; retry"}, nil
	}
	if spawnStatusActive(task.Status) {
		var settled bool
		task, settled = h.awaitSpawnOutcome(ctx, task.Request.RequestID, escalateAuthorWait)
		if !settled {
			return hubEscalateAuthorResult{Code: "pending", Reason: "successor placement is pending; retry"}, nil
		}
	}
	if task.ReplacedReason == ladderCheckoutStaleReason {
		if deferral != nil {
			return h.deferLadderStep(ctx, request, deferReasonHeadMoved, hubSpawnTask{}, false)
		}
		return h.escalateAuthorRefusal(ctx, request, owner, "worktree_unreadable", stagedCheckoutChanged, false)
	}
	if task.Status != "succeeded" || task.Outcome.RC != 0 {
		return h.escalateAuthorRefusal(ctx, request, owner, "quota_refused", firstNonempty(task.Outcome.Reason, "the successor did not place"), true)
	}
	if err := app.ConfirmLadderTaskBinding(ctx, request.Task, request.Job, job, hubSpawnArg(task.Request.Args, "-l")); err != nil {
		text := fmt.Sprintf("ladder step %s: successor %s placed, but its task binding is unconfirmed (round %d, %s)", request.Job, job, request.Round, request.PR)
		relayed := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: fmt.Sprintf("ladder-step:%s:%d:placed:rebind_unconfirmed", request.Job, request.Round), JobID: job, OwnerLane: owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(job, "ladder_rebind_unconfirmed", false)}, nil)
		return hubEscalateAuthorResult{Code: "rebind_unconfirmed", Reason: "successor placed but task binding is unconfirmed", Notified: escalateAuthorNotified(owner, relayed)}, nil
	}
	rung := stepValue(task.Request.Args, "-m") + "@" + firstNonempty(stepValue(task.Request.Args, "--effort"), "default")
	text := fmt.Sprintf("ladder step %s -> %s on %s (round %d, %s)", request.Job, job, rung, request.Round, request.PR)
	h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: "ladder-step:" + job, JobID: job, OwnerLane: owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(job, "ladder_step", false)}, nil)
	return hubEscalateAuthorResult{Job: job, Rung: rung}, nil
}

func setEscalateAuthorHost(next *fleet.Submission, host string) {
	for i := 0; i+1 < len(next.Args); i++ {
		if next.Args[i] == "--host" {
			next.Args[i+1] = host
			return
		}
	}
	next.Args = append(next.Args, "--host", host)
}

// activateExpiredLadderStage reconciles an expired stage's task binding and
// activates it, the expiry pass's share of the staged-handoff rule (hk 5631).
// A stage the task moved past or closed is released, and one it can still take
// is activated. Either store call notes the stage's exit (activateStagedRow,
// releaseStagedRowNoting). An unreadable binding or a failed release leaves it
// staged for the next pass.
func (h *HubServer) activateExpiredLadderStage(ctx context.Context, app *fleet.App, task hubSpawnTask, parent, taskID, roleKey string) {
	id := task.Request.LadderStep
	if id == nil {
		return
	}
	request := hubEscalateAuthorRequest{Task: taskID, Job: parent, Round: id.Round, PR: id.PR}
	_, stop, err := h.reconcileStagedLadderStage(ctx, app, request, task.Owner, task.Request.RequestID, roleKey, "")
	if err != nil {
		return
	}
	if stop {
		return
	}
	if h.activateStagedRow(ctx, task.Request.RequestID, task.Request.DeadlineSeconds) != nil {
		return
	}
	select {
	case h.spawnKick <- struct{}{}:
	default:
	}
}

// settleExpiredBoundStage settles an expired staged step with a committed
// binding, owed or not (hk 7934). It reads the binding's own nonacting fence
// and applies the reconciled action: activate through the ordinary task checks
// and predecessor end, withdraw a scoped fenced owed stage while its window is
// open (the role and the withdrawal note commit together), or release with the
// applicable refusal. An unresolved verdict keeps the stage. A nil deferral is
// a base or pre-cutover binding, which still never lets generic expiry discard
// a proven closed stage.
func (h *HubServer) settleExpiredBoundStage(ctx context.Context, app *fleet.App, task, holder hubSpawnTask, record map[string]any, deferral *ladderDeferral, probe heldProbe, state, taskID, roleKey string) {
	id := task.Request.LadderStep
	bound := stagedLadderClose(task)
	if id == nil || bound == nil {
		return
	}
	request := hubEscalateAuthorRequest{Task: taskID, Job: id.Parent, Round: id.Round, PR: id.PR}
	previousHolder := ""
	if state == "claimed" || state == "spawned" {
		previousHolder = holder.Request.RequestID
	}
	// An independently terminal predecessor is never made live by a verdict.
	// The matching ladder end was handled above; every other terminal end
	// releases the stage and ends the owed step as the direct call does.
	dropOwed := func() {
		if deferral != nil {
			_ = h.inbox.store.deleteLadderDeferral(ctx, taskID, id.PR)
		}
	}
	if state != "completed" && hkTerminalState(state) {
		kept, err := h.withdrawStage(ctx, task.Request.RequestID, "", roleKey)
		if err != nil || kept {
			return
		}
		h.escalateAuthorParentEnded(ctx, request, task.Owner)
		dropOwed()
		return
	}
	verdict, err := h.stagedCloseVerdict(ctx, task)
	if err != nil {
		return
	}
	action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: task, verdict: &verdict, predecessorLive: previousHolder != ""})
	if err != nil || action == ladderKeep {
		return
	}
	// The holder is read before the fence round trip; revalidate it before any
	// terminal release or activation so an in-flight end is never handed its
	// role back or used to activate a stale successor. An unreadable holder
	// keeps the stage.
	var holderOK bool
	var holderState, holderEndReason string
	previousHolder, holderState, holderEndReason, holderOK = h.ladderLivePreviousID(ctx, app, id.Parent, previousHolder)
	if !holderOK {
		return
	}
	endReason := fleet.LadderStepEndReason(id.Round, task.Job)
	switch {
	case holderState == "" || holderState == "claimed" || holderState == "spawned":
		action = decideLadder(verdict, previousHolder != "", false)
	case holderState == "completed":
		// A completed predecessor on a proven closed verdict still activates;
		// any other verdict releases it as the base does.
		previousHolder = ""
		action = decideLadder(verdict, false, false)
	case holderState == "lost" && holderEndReason == endReason:
		// The matching ladder end committed during the fence: resume it.
		previousHolder = ""
		action = ladderActivate
	default:
		// Independently lost, escalated or another terminal end while the
		// fence was in flight: release and report the parent end instead of
		// activating a stale successor.
		if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
			return
		}
		h.escalateAuthorParentEnded(ctx, request, task.Owner)
		dropOwed()
		return
	}
	// Inventory alone never decides a committed binding: a closed verdict with
	// an unreadable pane list waits for a readable probe, as the base replay
	// path does, and files its one decision event.
	if action == ladderActivate && probe.state == heldPaneUnknown {
		h.escalateAuthorUnresolved(ctx, id, task.Owner)
		return
	}
	if action == ladderActivate {
		// The task gate runs before an irreversible end, as the handler's does.
		switch code, why := h.escalateAuthorTaskStop(ctx, app, request); code {
		case "pending":
			return
		case "":
		default:
			// The predecessor was already marked lost: discard the stage
			// without restoring a role to it.
			if deferral != nil {
				_, _ = h.endBoundOwedStage(ctx, *deferral, task, "", roleKey, code, why)
				return
			}
			if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
				return
			}
			_, _ = h.escalateAuthorRefusal(ctx, request, task.Owner, code, why, false)
			return
		}
		if previousHolder != "" {
			lost, why := h.markHolderJobLostBecause(ctx, app, holder, heldAgentName(holder, record), endReason)
			if !lost {
				return
			}
			if why == nodeJobMarkLostCompleted || why == "hk_lost" {
				current, exists, readErr := app.ExistingJob(ctx, id.Parent)
				if readErr != nil || !exists {
					return
				}
				currentState := escalateAuthorStr(current, "state")
				if hkTerminalState(currentState) && !(currentState == "lost" && escalateAuthorStr(current, "end_reason") == endReason) {
					if currentState != "completed" || verdict.state != nodeLadderClosed {
						// The predecessor ended independently after the mark
						// was in flight: release the stage before telling the
						// owner, and never restore a completed holder's role.
						if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
							return
						}
						h.escalateAuthorParentEnded(ctx, request, task.Owner)
						dropOwed()
						return
					}
					// A READY can land while the close reply is lost or the mark
					// is in flight. The closed pane cannot resume, so the
					// completed predecessor continues through the final task
					// gate and activation rather than losing the successor.
					previousHolder = ""
				} else if currentState != "lost" || escalateAuthorStr(current, "end_reason") != endReason {
					return
				}
			}
		}
		// The mark-lost write can take the node command budget, so the task's
		// binding is read again immediately before the irreversible activation.
		switch code, why := h.escalateAuthorTaskStop(ctx, app, request); code {
		case "pending":
			return
		case "":
		default:
			// The predecessor was already marked lost: discard the stage
			// without restoring a role to it.
			if deferral != nil {
				_, _ = h.endBoundOwedStage(ctx, *deferral, task, "", roleKey, code, why)
				return
			}
			if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
				return
			}
			_, _ = h.escalateAuthorRefusal(ctx, request, task.Owner, code, why, false)
			return
		}
		if h.activateStagedRow(ctx, task.Request.RequestID, task.Request.DeadlineSeconds) != nil {
			return
		}
		// The owed row stays across activation: the deferred sweep runs the
		// placement through escalateAuthorOutcome, which confirms the rebind
		// and files the ladder notice, and only then clears the row.
		select {
		case h.spawnKick <- struct{}{}:
		default:
		}
		return
	}
	// A conclusive DAG verdict and a passed cutoff are final without any
	// inventory read: the request is retired and no same-window retry exists.
	if verdict.state == nodeLadderGone {
		if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
			return
		}
		h.escalateAuthorParentEnded(ctx, request, task.Owner)
		dropOwed()
		return
	}
	if verdict.state == nodeLadderFenced {
		// A base (pre-cutover) binding asked for the K-wide fence, so an
		// unscoped answer is conclusive; only a request-scoped binding needs the
		// node's scope to decide between final and restage.
		final := !bound.RequestOnly || verdict.scope == nodeLadderFenceScopeKey
		if final {
			_, _ = h.endFencedBoundStage(ctx, request, task.Owner, task, deferral, previousHolder, roleKey, probe.state)
			return
		}
		if verdict.scope == "" {
			// An older recovery release does not classify the fence: wait for a
			// compatible node rather than ending or restaging.
			return
		}
	}
	if deferral != nil && deferral.windowElapsed(h.now()) {
		_, _ = h.endBoundOwedStage(ctx, *deferral, task, previousHolder, roleKey, "pane_not_closed", "the author pane could not be closed before the owed window ended")
		return
	}
	// An unreadable probe keeps a settled open-window release for a retry, as
	// the handler does: inventory alone cannot invent an end.
	if probe.state == heldPaneUnknown {
		return
	}
	if deferral != nil {
		if bound.RequestOnly && verdict.state == nodeLadderFenced && verdict.scope == nodeLadderFenceScopeRequest && !deferral.windowElapsed(h.now()) {
			switch code, why := h.escalateAuthorTaskStop(ctx, app, request); code {
			case "pending":
				return
			case "":
			default:
				_, _ = h.endBoundOwedStage(ctx, *deferral, task, previousHolder, roleKey, code, why)
				return
			}
			if probe.state == heldPaneAbsent {
				if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
					return
				}
				h.escalateAuthorParentEnded(ctx, request, task.Owner)
				dropOwed()
				return
			}
			result, closed, err := h.withdrawOwedStageBeforeCutoff(ctx, *deferral, task, previousHolder, roleKey, deferReasonStageExpired)
			if err != nil {
				return
			}
			if closed {
				_, _ = h.endBoundOwedStage(ctx, *deferral, task, previousHolder, roleKey, "pane_not_closed", "the author pane could not be closed before the owed window ended")
				return
			}
			_, _ = h.settleOwedStep(ctx, *deferral, result)
			return
		}
		if probe.state == heldPaneAbsent && !deferral.windowElapsed(h.now()) {
			if err := h.releaseStagedRow(ctx, task.Request.RequestID, previousHolder, roleKey); err != nil {
				return
			}
			h.escalateAuthorParentEnded(ctx, request, task.Owner)
			dropOwed()
			return
		}
		// A settled fence or refusal at or after the owed cutoff is a bound
		// refusal: the committed binding never becomes deferred_expired.
		_, _ = h.endBoundOwedStage(ctx, *deferral, task, previousHolder, roleKey, "pane_not_closed", "the author pane could not be closed: "+firstNonempty(verdict.reason, verdict.state))
		return
	}
	// A base or pre-cutover binding: verdict-led, never a generic cancellation.
	if err := h.releaseStagedRow(ctx, task.Request.RequestID, previousHolder, roleKey); err != nil {
		return
	}
	if verdict.state == nodeLadderGone || probe.state == heldPaneAbsent {
		h.escalateAuthorParentEnded(ctx, request, task.Owner)
		return
	}
	_, _ = h.escalateAuthorRefusal(ctx, request, task.Owner, "staged_expired", "the staged step expired while the author remained present", false)
}

// An expired stage is cancelled only with fresh evidence that the old author
// still exists. A missing or unreadable pane may mean close already succeeded.
func (h *HubServer) expireStagedLadderSteps(ctx context.Context) {
	h.ladderMu.Lock()
	defer h.ladderMu.Unlock()
	h.loopTick(loopQuotaLadder)
	tasks, err := h.inbox.store.expiredStagedSpawns(ctx, h.now().UTC())
	if err != nil {
		h.loopNoteSilentError(loopQuotaLadder, "hub_escalate_author.go:expiredStagedSpawns", err)
		return
	}
	h.loopClearSilent("hub_escalate_author.go:expiredStagedSpawns")
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		h.loopNoteSilentError(loopQuotaLadder, "hub_escalate_author.go:newSpawnApp", err)
		return
	}
	h.loopClearSilent("hub_escalate_author.go:newSpawnApp")
	for _, task := range tasks {
		h.loopNoteMade(loopQuotaLadder, task.Request.RequestID)
	}
	for _, task := range tasks {
		id := task.Request.LadderStep
		if id == nil {
			continue
		}
		holder, err := h.inbox.store.latestSpawnForJob(ctx, id.Parent)
		if err != nil {
			continue
		}
		record, exists, err := app.ExistingJob(ctx, id.Parent)
		if err != nil || !exists {
			continue
		}
		owner := firstNonempty(escalateAuthorStr(record, "owner_lane"), holder.Owner)
		_, spawn, _, err := validateLadderHolder(holder.Request, hubSpawnFlagArg(task.Request.Args, "--grade"), owner)
		if err != nil {
			continue
		}
		// A successor holder names --parent-job, not --task: its record carries
		// the task it holds (hk 5573).
		taskID := firstNonempty(spawn.Task, hkRecordTaskID(record))
		roleKey := fleet.SpawnRoleKey(taskID, spawn.Role, spawn.ReviewPass)
		state := escalateAuthorStr(record, "state")
		if state == "lost" && escalateAuthorStr(record, "end_reason") == fleet.LadderStepEndReason(id.Round, task.Job) {
			h.activateExpiredLadderStage(ctx, app, task, id.Parent, taskID, roleKey)
			continue
		}
		var probe heldProbe
		if state == "completed" || state == "claimed" || state == "spawned" {
			probe = h.probeHeldPane(ctx, spawnHolderHost(holder), holder.Outcome.Pane, heldAgentName(holder, record))
		}
		deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, taskID, id.PR)
		if err != nil {
			h.logger.Warn("could not check whether the expired stage is owed", "task", taskID, "pr", id.PR, "error", err)
			continue
		}
		owed := found && deferral.State == ladderDeferralWaiting && deferral.Job == id.Parent && deferral.Round == id.Round
		if stagedLadderClose(task) != nil {
			// Every committed binding settles through its own fence, never an
			// acting close or a generic cancellation (hk 7934). A proven
			// closed stage still activates; a probe alone cannot discard it.
			var owedDeferral *ladderDeferral
			if owed {
				owedDeferral = &deferral
			}
			h.settleExpiredBoundStage(ctx, app, task, holder, record, owedDeferral, probe, state, taskID, roleKey)
			continue
		}
		if owed &&
			(paneLessLadderStage(task) || probe.state == heldPanePresent || deferral.windowElapsed(h.now())) {
			previousHolder := ""
			if state == "claimed" || state == "spawned" {
				previousHolder = holder.Request.RequestID
			}
			result, err := h.withdrawExpiredOwedStage(ctx, deferral, task, previousHolder, roleKey)
			if err == nil {
				_, err = h.settleOwedStep(ctx, deferral, result)
			}
			if err != nil {
				h.logger.Warn("could not settle the expired owed stage", "task", taskID, "pr", id.PR, "error", err)
			}
			continue
		}

		if paneLessLadderStage(task) {
			if err := h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey); err != nil {
				h.logger.Warn("could not release the expired PR checkout stage", "job", task.Job, "error", err)
			}
			continue
		}
		request := hubEscalateAuthorRequest{Job: id.Parent, Round: id.Round, PR: id.PR}
		if state == "completed" {
			// A completed record says nothing of the pane: the author may still
			// be fixing the PR (hk 5521). Only a probe that finds the pane gone
			// makes the predecessor's end independent; a pane still there is an
			// author the expired stage never touched, which cancels the stage.
			action, err := h.reconcileLadderStage(ctx, ladderStageCall{stage: task, cancel: probe.state == heldPanePresent})
			if err != nil || action == ladderKeep {
				continue
			}
			switch {
			case probe.state == heldPaneUnknown:
				if action == ladderActivate {
					// The step closed the pane and no read says whether the
					// author is back: keep the stage and tell the owner once.
					h.escalateAuthorUnresolved(ctx, id, task.Owner)
				}
			case action == ladderActivate:
				// The pane is gone and the step closed it: finish the step only
				// while the task still names this author and is open. A task
				// another job took over, or closed, supersedes the stage
				// (released, never dispatched); an unreadable one keeps it.
				h.activateExpiredLadderStage(ctx, app, task, id.Parent, taskID, roleKey)
			case h.releaseStagedRow(ctx, task.Request.RequestID, "", roleKey) == nil:
				if probe.state == heldPanePresent {
					_, _ = h.escalateAuthorRefusal(ctx, request, task.Owner, "staged_expired", "the staged step expired while the author remained present", false)
				} else {
					h.escalateAuthorParentEnded(ctx, request, task.Owner)
				}
			}
			continue
		}
		if hkTerminalState(state) {
			if kept, err := h.withdrawStage(ctx, task.Request.RequestID, "", roleKey); err == nil && !kept {
				h.escalateAuthorParentEnded(ctx, request, task.Owner)
			}
			continue
		}
		if state != "claimed" && state != "spawned" {
			continue
		}
		if probe.state != heldPanePresent {
			continue
		}
		if kept, err := h.withdrawStage(ctx, task.Request.RequestID, holder.Request.RequestID, roleKey); err != nil || kept {
			continue
		}
		_, _ = h.escalateAuthorRefusal(ctx, request, task.Owner, "staged_expired", "the staged step expired while the author remained present", false)
	}
}

func (h *HubServer) escalateAuthorParentEnded(ctx context.Context, request hubEscalateAuthorRequest, owner string) hubEscalateAuthorResult {
	text := fmt.Sprintf("ladder step %s: the predecessor ended independently; the staged successor and its reservation were released (round %d, %s)", request.Job, request.Round, request.PR)
	relayed := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: fmt.Sprintf("ladder-step:%s:%d:ended:parent_ended", request.Job, request.Round), JobID: request.Job, OwnerLane: owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(request.Job, "ladder_parent_ended", false)}, nil)
	return hubEscalateAuthorResult{Code: "parent_ended", Reason: "the predecessor ended independently; its staged successor was released", Notified: escalateAuthorNotified(owner, relayed)}
}

func escalateCheckoutMatches(tree *nodeWorktree, checkout *fleet.HubCheckout) bool {
	if tree == nil || checkout == nil || !spawnReceiptCheckoutPath(tree.Path, checkout.Dir, "") || tree.Branch != checkout.Branch {
		return false
	}
	want, ok := nodeOriginRepo(checkout.Origin)
	got, found := nodeCloneRemoteRepo(tree.OriginURL)
	return ok && found && strings.EqualFold(want, got)
}

const stagedCheckoutChanged = "the staged checkout changed"

// escalateAuthorWorktreeUsable verifies the frozen checkout without changing it.
func (h *HubServer) escalateAuthorWorktreeUsable(ctx context.Context, holder hubSpawnTask, checkout *fleet.HubCheckout, cwd string) (code, reason string) {
	if checkout == nil || cwd == "" {
		return "worktree_unreadable", "the checkout cannot be inspected"
	}
	var result nodeWorktreeInspectResult
	if !h.nodeCall(ctx, spawnHolderHost(holder), nodeCommandWorktreeInspect, nodeWorktreeInspectArgs{Cwd: cwd, ExpectedDir: checkout.Dir, VerifyBranch: true}, spawnHeldPaneActWait, &result) || result.Worktree == nil {
		return "worktree_unreadable", "the checkout cannot be inspected"
	}
	if !escalateCheckoutMatches(result.Worktree, checkout) || !strings.EqualFold(result.Worktree.Head, checkout.Sha) {
		return "worktree_unreadable", stagedCheckoutChanged
	}
	switch result.Check {
	case "ok":
		return "", ""
	case "dirty":
		return "worktree_dirty", "the worktree has uncommitted changes"
	case "locked":
		return "worktree_locked", "the worktree is locked"
	case "unpushed":
		return "worktree_unpushed", "the branch does not contain the staged head"
	default:
		return "worktree_unreadable", "the checkout verification failed"
	}
}

// escalateAuthorRefusal records the refusal as one lane event for the design
// lane and answers the CLI with its code. ended marks a refusal that follows
// the pane close: the old author is gone and the PR has none, which the CLI
// reports and the lane gets as an ESC naming the PR authorless. Panewire never
// starts a successor on its own here: only the owner lane's reply does.
func escalateAuthorRefusalEvent(request hubEscalateAuthorRequest, owner, code, reason string, ended bool) hubJobEventPayload {
	eventID := fmt.Sprintf("ladder-step:%s:%d:preflight:%s", request.Job, request.Round, code)
	notify := "info"
	text := fmt.Sprintf("ladder step %s: %s (%s) (round %d, %s); the PR goes on to the next round", request.Job, code, reason, request.Round, request.PR)
	if ended {
		// The :esc suffix is its own identity. A row this (job, round, code)
		// filed before the ESC existed is stored as info under the shorter id,
		// and lane-event dedupe is first-writer-wins: without the suffix the
		// replay would find that row and never file the wake the lane needs.
		// Accepted trade-off: a build between #565 and this one filed ended
		// refusals as decision under the shorter id. A replay of such a
		// (job, round, code) after the upgrade files one duplicate ESC under
		// :esc. It is a one-time, operator-visible duplicate, not a lost wake;
		// checking the legacy row before filing was not worth the extra read.
		eventID = fmt.Sprintf("ladder-step:%s:%d:ended:%s:esc", request.Job, request.Round, code)
		notify = "decision"
		text = fmt.Sprintf("[panewire] ESC | authorless: ladder step %s: %s (%s) (round %d); %s has no author: the pane is closed and no successor was confirmed. Decide how to continue; panewire does not start a successor automatically.", request.Job, code, reason, request.Round, request.PR)
	}
	return hubJobEventPayload{EventID: eventID, JobID: request.Job, OwnerLane: owner, NotifyType: notify, Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(request.Job, "ladder_"+code, false)}
}

// escalateAuthorRefusal files the refusal's lane event and answers the CLI with its code.
func (h *HubServer) escalateAuthorRefusal(ctx context.Context, request hubEscalateAuthorRequest, owner, code, reason string, ended bool) (hubEscalateAuthorResult, error) {
	relayed := h.relayLaneEventContext(ctx, escalateAuthorRefusalEvent(request, owner, code, reason, ended), nil)
	return hubEscalateAuthorResult{Code: code, Reason: reason, AuthorEnded: ended, Notified: escalateAuthorNotified(owner, relayed)}, nil
}

// escalateAuthorKept refuses a ladder step on an author spawned with --keep. No
// automatic path can take the step, so the owner lane gets a decision (ESC) and
// not info; the refusal is author_kept, never pane_not_closed (hk 5295).
func (h *HubServer) escalateAuthorKept(ctx context.Context, request hubEscalateAuthorRequest, owner string) (hubEscalateAuthorResult, error) {
	const code = "author_kept"
	reason := "the author was spawned with --keep; its pane is protected"
	eventID := fmt.Sprintf("ladder-step:%s:%d:preflight:%s:esc", request.Job, request.Round, code)
	text := fmt.Sprintf("[panewire] ESC | author_kept: ladder step %s: %s (round %d, %s); the author's pane is protected and panewire never closes it. Decide how to continue; panewire does not start a successor automatically.", request.Job, reason, request.Round, request.PR)
	relayed := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: request.Job, OwnerLane: owner, NotifyType: "decision", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1}, nil)
	return hubEscalateAuthorResult{Code: code, Reason: reason, Notified: escalateAuthorNotified(owner, relayed)}, nil
}

// escalateAuthorChain is the ladder-step and quota-stop suffix of a job id: the
// ladder step is one `-l<n>` followed by any quota-stop replacements `-q<n>`.
var escalateAuthorChain = regexp.MustCompile(`-l[0-9]+(-q[0-9]+)*$`)

// escalateAuthorJob names the successor of old: "<old>-l1" (shortened to
// herdr's agent name limit by successorName). One ladder step per job chain is
// the policy's limit, so a job whose id already carries a ladder step (with or
// without later quota-stop replacements) has none left.
func escalateAuthorJob(old string) (job string, step int, ok bool) {
	step = 1
	if escalateAuthorChain.MatchString(old) {
		step = 2
	}
	if step > escalateAuthorMaxStep {
		return "", step, false
	}
	job, ok = successorName(old, "l", step)
	return job, step, ok
}

// escalateAuthorRung reports whether profile@effort is a live catalog rung
// with an ordinary or escalation gate whose grade covers the task.
func escalateAuthorRung(rows []fleet.CatalogRow, request hubEscalateAuthorRequest) bool {
	for _, row := range rows {
		if row.Profile != request.Profile || row.Effort != request.Effort || row.RetiredAt != nil {
			continue
		}
		if row.Gate != "default" && row.Gate != "escalation" {
			continue
		}
		if row.Grade == "unrated" || row.Grade == "" {
			continue
		}
		if gradeRank(row.Grade) < gradeRank(request.Grade) {
			continue
		}
		return true
	}
	return false
}

// gradeRank orders the task grades; an unknown grade ranks below every known
// one, so it never covers a task.
func gradeRank(value string) int {
	for rank, known := range grade.Grades() {
		if strings.EqualFold(known, value) {
			return rank + 1
		}
	}
	return 0
}

// escalateAuthorStr reads a string field from an hk job record.
func escalateAuthorStr(record map[string]any, key string) string {
	value, _ := record[key].(string)
	return value
}

// escalateAuthorScalar reads a task id an hk record carries as a string or a
// JSON number.
func escalateAuthorScalar(value any) string {
	switch v := value.(type) {
	case string:
		return v
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	}
	return ""
}

// escalateAuthorNumeric reports a decimal task id.
func escalateAuthorNumeric(value string) bool {
	if value == "" {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

// paneLessLadderStage identifies a staged spec checkout. Ladder stages that
// reuse the pane's worktree always use branch mode, even after a quota hand-over.
func paneLessLadderStage(stage hubSpawnTask) bool {
	checkout := stage.Request.Repository.Checkout
	return checkout != nil && checkout.Mode == fleet.HubCheckoutSuccessor && stagedLadderClose(stage) == nil
}

// A stale spec is safe to discard only on the node's definitive checkout
// refusal before any job claim. A reused worktree or uncertain launch cannot
// be discarded by this path.
func staleLadderPRCheckout(task hubSpawnTask, outcome hubSpawnOutcome) bool {
	code, _, _ := strings.Cut(outcome.Reason, ": ")
	return task.Request.LadderStep != nil && paneLessLadderStage(task) && !spawnHoldsClaim(task) &&
		outcome.NodeResult && outcome.RC == 81 && outcome.Stage == "checkout" && outcome.Pane == "" &&
		code == "checkout_refused:"+nodePrepareSuccessorStale
}

func (h *HubServer) setLadderPRCheckout(ctx context.Context, app *fleet.App, request hubEscalateAuthorRequest, newJob string, record map[string]any, next *fleet.Submission) (code, reason string) {
	repo, number, _ := strings.Cut(request.PR, "#")
	changes, err := app.PRs(ctx, request.Task)
	if err != nil || !slices.ContainsFunc(changes, func(change fleet.PRChange) bool {
		return strings.EqualFold(change.Repo, repo) && strconv.Itoa(change.Number) == number
	}) {
		return "pending", "the PR is not yet confirmed for this task; retry"
	}
	head, code, why := h.ladderPRHead(ctx, request.PR)
	if code != "" {
		return code, why
	}
	origin, branch := "", ""
	if checkout := next.Repository.Checkout; checkout != nil {
		origin, branch = checkout.Origin, checkout.Branch
	}
	if origin == "" || branch == "" {
		worktree, _ := record["worktree"].(map[string]any)
		origin, branch = escalateAuthorStr(worktree, "origin"), escalateAuthorStr(worktree, "branch")
	}
	authorRepo, valid := nodeOriginRepo(origin)
	headRepo, _ := nodeOriginRepo(head.Origin)
	if !valid || !validNodeRefName(branch) {
		return "worktree_unreadable", "the author has no branch checkout"
	}
	if !strings.EqualFold(authorRepo, headRepo) || branch != head.Branch {
		return "worktree_unreadable", "the PR head is not the author's branch"
	}
	// Continue the author's own branch. Prepare verifies its pushed tip.
	head.Origin = origin
	head.Dir = fleet.CheckoutWorktreeName(newJob)
	head.Mode = fleet.HubCheckoutSuccessor
	next.Args = withoutEscalateAuthorFlags(next.Args, "c", "checkout-origin", "checkout-ref", "checkout-commit")
	next.Repository = fleet.Repository{Name: next.Repository.Name, Origin: origin, Worktree: head.Dir, Checkout: &head}
	next.CheckoutSpec = true
	return "", ""
}

func (h *HubServer) ladderPRHead(ctx context.Context, pr string) (fleet.HubCheckout, string, string) {
	const unavailable = "the PR head is unavailable; retry"
	var checkout fleet.HubCheckout
	repo, number, ok := strings.Cut(pr, "#")
	id, err := strconv.Atoi(number)
	if !ok || !validPRStatusRepo(repo) || err != nil || id < 1 {
		return checkout, "pending", unavailable
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://api.github.com/repos/"+repo+"/pulls/"+strconv.Itoa(id), nil)
	if err != nil {
		return checkout, "pending", unavailable
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Cache-Control", "no-cache")
	if token := firstNonempty(os.Getenv("GH_TOKEN"), os.Getenv("GITHUB_TOKEN")); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := http.Client{Transport: h.ladderPRTransport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return checkout, "pending", unavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return checkout, "pending", unavailable
	}
	var pull struct {
		Number int    `json:"number"`
		State  string `json:"state"`
		Head   struct {
			Sha  string `json:"sha"`
			Ref  string `json:"ref"`
			Repo struct {
				Name string `json:"full_name"`
			} `json:"repo"`
		} `json:"head"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, prStatusGHMaxOutput)).Decode(&pull); err != nil || pull.Number != id {
		return checkout, "pending", unavailable
	}
	if pull.State == "closed" {
		return checkout, taskClosedCode, "the PR is no longer open"
	}
	sha := strings.ToLower(pull.Head.Sha)
	if pull.State != "open" || !validPRStatusRepo(pull.Head.Repo.Name) || !validNodeFetchRef("refs/heads/"+pull.Head.Ref) || !nodeShaPattern.MatchString(sha) {
		return checkout, "pending", unavailable
	}
	return fleet.HubCheckout{Origin: "https://github.com/" + pull.Head.Repo.Name + ".git", Branch: pull.Head.Ref, Sha: sha}, "", ""
}

// withoutEscalateAuthorFlags drops value flags from stored spawn argv. Walk
// actual flag positions so a prompt or another flag's value is kept verbatim.
func withoutEscalateAuthorFlags(args []string, names ...string) []string {
	kept := make([]string, 0, len(args))
	for i := 0; i < len(args); {
		flag, _, inline := strings.Cut(strings.TrimLeft(args[i], "-"), "=")
		end := i + 1
		if !inline && end < len(args) {
			switch flag {
			case "keep", "job-dup-ok", "task-hk-bypass", "allow-escalation", "dry-run":
			default:
				end++
			}
		}
		if !slices.Contains(names, flag) {
			kept = append(kept, args[i:end]...)
		}
		i = end
	}
	return kept
}

func escalateAuthorWithoutStartConditions(request fleet.Submission) fleet.Submission {
	request.Args = withoutEscalateAuthorFlags(request.Args, "after")
	request.StartConditions = nil
	return request
}

// validateLadderHolder repairs invalid stored fields whose replacements come
// from the task or job record. The original identity still has to validate.
func validateLadderHolder(stored fleet.Submission, grade, owner string) (fleet.Submission, fleet.Spawn, []string, error) {
	submission := escalateAuthorWithoutStartConditions(stored)
	spawn, err := fleet.ValidateSubmission(submission)
	if err == nil {
		return submission, spawn, nil, nil
	}
	var rebuilt []string
	replaceArg := func(name, value string) {
		submission.Args = append(withoutEscalateAuthorFlags(submission.Args, name), "--"+name, value)
		rebuilt = append(rebuilt, "--"+name)
	}
	if spawn.Owner == "" && owner != "" {
		replaceArg("owner", owner)
	}
	if spawn.Grade != "" && gradeRank(spawn.Grade) == 0 && gradeRank(grade) != 0 {
		replaceArg("grade", grade)
	}
	if submission.DeadlineSeconds < 1 || submission.DeadlineSeconds > 3600 {
		submission.DeadlineSeconds = int(escalateAuthorWait / time.Second)
		rebuilt = append(rebuilt, "deadline_seconds")
	}
	if !fleet.ValidSpawnExpiresSeconds(submission.ExpiresSeconds) {
		// Zero uses the current default for the job's role.
		submission.ExpiresSeconds = 0
		rebuilt = append(rebuilt, "expires_seconds")
	}
	if submission.E6Arm != "" && !fleet.ValidE6Arm(submission.E6Arm, spawn.Profile) {
		submission.E6Arm = ""
		rebuilt = append(rebuilt, "e6_arm")
	}
	spawn, err = fleet.ValidateSubmission(submission)
	return submission, spawn, rebuilt, err
}

// escalateAuthorSubmission rewrites the replaced job's submission for its
// successor: the new job, label, pinned rung, ladder-step reason and report
// path, the parent job in place of the task, and a brief that carries the old
// brief, the findings and the consult seat. The repository and checkout stay
// the same worktree and branch. The hub pins the currently inspected HEAD
// before staging the successor.
func escalateAuthorSubmission(old fleet.Submission, request hubEscalateAuthorRequest, newJob string) (fleet.Submission, error) {
	id, err := fleet.NewRequestID()
	if err != nil {
		return fleet.Submission{}, err
	}
	next := old
	next.RequestID = id
	next.RetryHost = ""
	// A hub-built successor was never typed by a submitter: it must not
	// arm its parent's close, whatever the replaced request carried (hk 5195).
	next.ParentJobExplicit = false
	if next.DeadlineSeconds < 1 || next.DeadlineSeconds > int(escalateAuthorWait/time.Second) {
		next.DeadlineSeconds = int(escalateAuthorWait / time.Second)
	}
	next = escalateAuthorWithoutStartConditions(next)
	args, err := escalateAuthorArgs(next.Args, request, newJob)
	if err != nil {
		return fleet.Submission{}, err
	}
	next.Args = args
	next.Brief = escalateAuthorBrief(old.Brief, request)
	if old.Repository.Checkout != nil && (old.Repository.Checkout.Mode == "branch" || old.Repository.Checkout.Mode == fleet.HubCheckoutSuccessor) {
		checkout := *old.Repository.Checkout
		checkout.Sha = ""
		// A hand-over successor was prepared in the successor mode (a snapshot
		// fetch ref and a pinned commit). The ladder successor reuses that live
		// worktree and branch as they stand, which is the branch mode's
		// verified-reuse contract (hk 5573).
		checkout.Mode = "branch"
		checkout.Fetch = ""
		next.Repository.Checkout = &checkout
	}
	if arm := old.E6Arm; arm != "" && arm != request.Profile+"@" && arm != request.Profile+"@"+request.Effort {
		next.E6Arm = ""
	}
	if !validHubSpawnRequestID(next.RequestID) {
		return fleet.Submission{}, fmt.Errorf("invalid successor request id")
	}
	return next, nil
}

// escalateAuthorArgs rewrites the replaced job's spawn arguments for its
// successor.
func escalateAuthorArgs(old []string, request hubEscalateAuthorRequest, newJob string) ([]string, error) {
	args := slices.Clone(old)
	set := func(flag, value string) {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == flag {
				args[i+1] = value
				return
			}
		}
		args = append(args, flag, value)
	}
	remove := func(flag string) {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == flag {
				args = append(args[:i], args[i+2:]...)
				return
			}
		}
	}
	has := func(flag string) bool { return slices.Contains(args, flag) }
	set("--job", newJob)
	if label := hubSpawnArg(old, "-l"); label != "" {
		_, step, _ := escalateAuthorJob(request.Job)
		successorLabel, _ := successorName(label, "l", step)
		if !fleet.ValidAgentName(successorLabel) {
			return nil, fmt.Errorf("the successor label of %q is not a valid agent name", label)
		}
		set("-l", successorLabel)
	}
	set("-m", request.Profile)
	if request.Effort != "" {
		set("--effort", request.Effort)
	} else {
		remove("--effort")
	}
	set("--override-reason", fmt.Sprintf("%s%s@%s -> %s@%s, round %d, %s", ladderStepReasonPrefix, request.FromProfile, firstNonempty(request.FromEffort, "default"), request.Profile, firstNonempty(request.Effort, "default"), request.Round, request.PR))
	// The successor inherits and rebinds the task through its immediate
	// parent, even when the author itself inherited the task.
	args = append(withoutEscalateAuthorFlags(args, "task", "parent-job"), "--parent-job", request.Job)
	if report := hubSpawnArg(old, "--report-relative"); strings.HasPrefix(report, request.Job+"/") {
		set("--report-relative", newJob+strings.TrimPrefix(report, request.Job))
	}
	// A pinned rung needs the containment an auto spawn did not have.
	if !has("--containment") && !has("--operator-request") {
		set("--containment", "hk:"+request.Task)
	}
	// An experiment arm is not an arg; escalateAuthorSubmission settles it.
	return args, nil
}

// escalateAuthorBrief is the successor's brief: the original brief, the
// findings so far and the consult seat the hub resolved. The findings and the
// consult line are kept whole; the original brief gives way if the whole would
// pass the hub's brief bound.
func escalateAuthorBrief(old string, request hubEscalateAuthorRequest) string {
	tail := fmt.Sprintf("\n\n## Ladder step (round %d, %s)\n\nThis PR has not passed after %d review rounds. You replace job %s at a higher rung: %s@%s -> %s@%s. You run on the same worktree and branch; continue from the branch as it stands, do not start over.\n\nFindings so far (JSON: ref, severity, path, line, title, body):\n%s\n", request.Round, request.PR, request.Round, request.Job, request.FromProfile, firstNonempty(request.FromEffort, "default"), request.Profile, firstNonempty(request.Effort, "default"), request.Findings)
	if request.ConsultSeat != "" {
		tail += "\nConsult seat: " + request.ConsultSeat + " (one grade above your seat, another family). Ask it for the root cause and give it every finding above.\n"
	}
	if len(tail) >= hubSpawnMaxBriefBytes {
		return utf8PrefixWithin(tail, hubSpawnMaxBriefBytes)
	}
	room := hubSpawnMaxBriefBytes - len(tail)
	return utf8PrefixWithin(old, room) + tail
}

// stepValue reads a flag's value from a spawn argument list, in either form.
func stepValue(args []string, flag string) string {
	for i, arg := range args {
		if value, ok := strings.CutPrefix(arg, flag+"="); ok {
			return value
		}
		if arg == flag && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}
