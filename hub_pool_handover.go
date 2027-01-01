package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/spawnargs"
)

// The hub hands an implementer on a spent pool over itself (hk 4633;
// docs/quota-stop.md "An exhausted pool"). It decides by the §Implementer
// rule; a hand-over is a pool action row of kind handover that stores the
// whole successor submission, with a fixed request id, before anything is
// closed. The reconciler then closes the old pane through the close-op path
// (the node writes the old record lost with replaced_by=<new job>), submits
// the stored successor with the same request id on every retry, and ends the
// row only once the successor settled: placed, or handover_failed with the
// owner's fallback notice. A non-final handover row owns the old job
// (poolActionOwns): no reassignment, quota replacement, sweep or role release
// touches it, and its task role passes to the successor in the successor's
// own claim. The node checks that the worktree is clean and pushed both
// before the row is created and inside the guarded close.

const (
	// Leave the watcher two minutes of its ten-minute grace to settle a refusal.
	handoverRetryBudget    = 8 * time.Minute
	poolActionKindHandover = "handover"
	// poolActionKindWait is a final row recording that a stop was waited
	// out, so a later stop with another reset counts as the second one.
	poolActionKindWait = "wait"
	// poolActionKindRefusal is a final row recording that an announced stop was
	// refused a hand-over (hk 5780): the durable outcome a resend finds, whatever
	// the owner's notice policy keeps in the lane inbox.
	poolActionKindRefusal = "handover_refused"

	// poolWaitReason is the wait reason a replayed wait reports.
	poolWaitReason = "reset_within_expected"

	handoverPlaced = "placed"
	handoverFailed = "handover_failed"
	// handoverWithdrawn ends a queued successor the hub withdrew because its
	// job no longer needs it (hk 5491); Reason names the cause.
	handoverWithdrawn = "withdrawn"

	// handoverJobMissing is the failure reason when the node proved the old
	// job's directory gone (hk 5296): nothing was closed.
	handoverJobMissing = "job_missing"

	// A failed successor lookup leaves the sweep free to retry and counts
	// against the eight-minute budget of a node announcement.
	handoverSuccessorUnavailable = "successor_unavailable"
)

// handoverNoticeID identifies one logical hand-over. Close retries share its
// successor request id; a hand-over for another stop gets a new one (the same
// stop, once refused, gets none: stopHandedOverFailed, hk 7362).
func handoverNoticeID(action poolAction) string {
	return "pool-handover:" + action.Job + ":" + action.Data.Handover.Successor.RequestID
}

// A refused close and an announced refusal share the job's blocked notice.
// Check the row's original id first for a replay across an upgrade.
func (h *HubServer) blockedHandoverNotice(ctx context.Context, action poolAction, owner, legacyID string) (string, bool, error) {
	id := fmt.Sprintf("pool-handover-failed:%s:%d", action.Job, action.Epoch)
	if owned, err := h.inbox.store.poolNoticeOwned(ctx, owner, legacyID); err != nil || owned {
		return id, owned, err
	}
	owned, err := h.inbox.store.poolNoticeOwned(ctx, owner, id)
	if owned {
		h.logger.Info("hand-over refusal already reported", "job", action.Job, "reason", action.Data.Handover.Reason)
	}
	return id, owned, err
}

// poolHandover is the hand-over half of a pool action row.
type poolHandover struct {
	// Successor is the complete submission, request id included; it is
	// stored before the close and never rebuilt.
	Successor fleet.Submission
	Job       string
	Pool      string
	Cause     string
	// Submitted: the successor's claim committed. The claim is idempotent by
	// request id, so a restart before this flag is saved claims nothing new.
	Submitted bool
	Outcome   string `json:",omitempty"`
	Reason    string `json:",omitempty"`
	// Reset is the stop's reset (unix seconds) and Account its account: the
	// wait row's identity, and for a hand-over the exhaustion the reconciler
	// checks again before the close.
	Reset   int64  `json:",omitempty"`
	Account string `json:",omitempty"`
	// Task is the effective task the old job holds: the close is withdrawn
	// once hk binds it to another job.
	Task string `json:",omitempty"`
	// Pre-upgrade rows leave the open-question guard in force on replay.
	QuestionHandled bool `json:",omitempty"`
	// StopSeq is the pane state a screen stop was observed in (hk 5780): the
	// node's close refuses a pane that left it, so a pane that resumed (and
	// settled idle again) after the announcement is never closed for it.
	StopSeq *int64 `json:",omitempty"`
	// StopEvent is the producer event id of the announcement that opened the row.
	StopEvent string `json:",omitempty"`
	// Attempt is the job attempt the stop was admitted in; the action's
	// TargetAttempt, so a re-prompted job's close is released, not run.
	Attempt string `json:",omitempty"`
	// AttemptUnavailable distinguishes a new refusal made without any readable
	// attempt from pre-upgrade rows whose omitted attempt is a legacy wildcard.
	AttemptUnavailable bool `json:",omitempty"`
	// Cwd and Branch bind the close to the worktree the successor continues.
	Cwd, Branch string           `json:",omitempty"`
	Progress    handoverProgress `json:",omitzero"`
	// Snapshot is the verified snapshot of a dirty or unpushed worktree (hk
	// 5324), stored before the close: the close binds the worktree to its
	// parent and tree, and the successor's checkout starts from its commit.
	Snapshot *poolHandoverSnapshot `json:",omitempty"`
}

// poolHandoverSnapshot is what the node stored and verified on origin before
// the close: the immutable ref, its commit, the tracked tree and the HEAD it
// was taken from, plus the untracked paths the continuation note names.
type poolHandoverSnapshot struct {
	Ref, Commit, Tree, Parent string
	Untracked                 []string `json:",omitempty"`
	UntrackedMore             int      `json:",omitempty"`
}

func (ho *poolHandover) exhaustion() poolExhaustion {
	var reset time.Time
	if ho.Reset != 0 {
		reset = time.Unix(ho.Reset, 0).UTC()
	}
	return poolExhaustion{Pool: ho.Pool, Account: ho.Account, Cause: ho.Cause, Reset: reset, Progress: ho.Progress}
}

// handoverInputs is what the §Implementer rule reads from hk: the quota
// policy and the task's priority and expected time.
type handoverInputs struct {
	policy   quotaPolicy
	policyOK bool
	priority int
	expected time.Duration
	// bound is the job the task's refs.job_id names; empty when unread.
	bound string
	// state is the task's hk state (merged, completed, canceled, ...); empty
	// when unread.
	state string
	// unreadable: the task could not be read (hk timed out, answered another
	// status or unparsable JSON), so bound says nothing (hk 5780).
	unreadable bool
}

func (h *HubServer) readHandoverInputs(ctx context.Context, task string) handoverInputs {
	if h.handoverInputs != nil {
		return h.handoverInputs(ctx, task)
	}
	var in handoverInputs
	if h.handoffkeep == nil {
		in.unreadable = true
		return in
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if status, raw, err := h.handoffkeep.do(ctx, http.MethodGet, h.handoffkeep.endpoint("/v1/documents/"+quotaStopPolicyKey), nil); err == nil && status == http.StatusOK {
		var doc struct {
			Body string `json:"body"`
		}
		if json.Unmarshal(raw, &doc) == nil {
			in.policy, in.policyOK = parseQuotaPolicy(doc.Body)
		}
	}
	if _, err := strconv.ParseInt(task, 10, 64); err != nil {
		return in
	}
	if status, raw, err := h.handoffkeep.do(ctx, http.MethodGet, h.handoffkeep.endpoint("/v1/tasks/"+task), nil); err == nil && status == http.StatusOK {
		var t struct {
			State    string  `json:"state"`
			Priority any     `json:"priority"`
			Expected *string `json:"expected"`
			Refs     struct {
				Job string `json:"job_id"`
			} `json:"refs"`
		}
		if json.Unmarshal(raw, &t) != nil {
			in.unreadable = true
		} else {
			in.state = t.State
			in.bound = t.Refs.Job
			in.priority, _ = quotaTaskPriority(t.Priority)
			if t.Expected != nil {
				in.expected, _ = quotaDuration(*t.Expected)
			}
		}
	} else {
		in.unreadable = true
	}
	return in
}

// sweepImplementer decides for one implementer on a spent pool: wait (one
// info line naming the reset) or hand over (a handover row). The caller has
// checked the old node offers close ops and the eligibility check. Past the
// replacement limit, or when no successor can be built, the owner gets
// today's hand-over notice instead.
func (h *HubServer) sweepImplementer(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, prior fleet.Spawn, app *fleet.App, record map[string]any) poolJobResult {
	const role = "implementer"
	if h.spawnGrantDrain || h.spawnRollbackDrain || h.inbox.store.spawnFrozen {
		// No successor may be created while grant rows drain; a row opened
		// now would close the job and then never place (hk 4661).
		return poolJobSkip(role, "draining")
	}
	if owner, err := h.inbox.store.poolActionOwns(ctx, task.Job); err != nil || owner != "" {
		// One row per job: an existing non-final row owns it.
		return poolJobSkip(role, "action_exists")
	}
	resets, err := h.inbox.store.poolWaitResets(ctx, task.Job)
	if err != nil {
		return poolJobSkip(role, "store_unavailable")
	}
	waits := 0
	for _, reset := range resets {
		if reset == exhaustion.Reset.Unix() {
			// This stop is the one already waited out; its notice is replayed
			// until the inbox owns it.
			return h.notifyPoolWait(ctx, exhaustion, task, poolWaitReason)
		}
		waits++
	}
	// The effective task: a --parent-job successor inherits it, so the job
	// record names it, not the submission.
	taskID := prior.Task
	if id := hkRecordTaskID(record); id != "" {
		taskID = id
	}
	in := h.readHandoverInputs(ctx, taskID)
	if in.bound != task.Job {
		// Another job holds the task now; replacing this one would start a
		// second implementer beside it. An unreadable binding is not proof.
		return h.refuseAnnouncedHandover(ctx, exhaustion, task, role, "task_rebound")
	}
	started := task.Created
	h.mu.Lock()
	if job := h.jobs[task.Job]; job != nil {
		if at, err := time.Parse(time.RFC3339, job.StartedAt); err == nil {
			started = at
		}
	}
	h.mu.Unlock()
	// The node's own resumes of this job count against the same one-resume
	// limit: its quota-stop manager waited and resumed, and the hub's wait rows
	// do not show it (review 4610713976).
	waits += h.nodeResumes(ctx, spawnHolderHost(task), task.Job)
	decision, why := quotaDecisionJob(in.policy, in.policyOK, in.priority, in.expected, started, waits, quotaStop{Reset: exhaustion.Reset}, h.now())
	if decision == "wait" {
		return h.waitPoolStop(ctx, exhaustion, task, why)
	}
	result := h.queueImplementerHandover(ctx, exhaustion, task, prior, app, record, taskID, false)
	if result.action == poolJobQueued {
		result.why = why
	}
	return result
}

// queueImplementerHandover is the decided half of a hand-over: it builds the
// successor through the guarded worktree check and stores the hand-over row, or
// leaves a refusal to the source that owns it. The sweep calls
// it after its §Implementer decision, and so does an announced screen stop
// (hub_quota_handover.go, hk 5780), whose decision the node's manager made.
func (h *HubServer) queueImplementerHandover(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, prior fleet.Spawn, app *fleet.App, record map[string]any, taskID string, locked bool) poolJobResult {
	const role = "implementer"
	if failed, err := h.stopHandedOverFailed(ctx, task.Job, exhaustion); err != nil {
		return poolJobSkip(role, "store_unavailable")
	} else if failed {
		// The stop's hand-over already failed and its owner was told once: the
		// same stop gets no second row and no second notice (hk 7362).
		return poolJobSkip(role, handedOverStopWhy)
	}
	announced := exhaustion.StopEvent != ""
	key := handoverRetryKey{Job: task.Job, Stop: exhaustion.StopEvent}
	if announced {
		reset := exhaustion.Progress.Reset
		exhaustion.Progress = h.poolSweep.handoverAttempt(key, h.now())
		exhaustion.Progress.Reset = reset
	}
	notice := func(why string) poolJobResult {
		if announced {
			exhaustion.Progress.Elapsed = h.now().Sub(exhaustion.Progress.First).Round(time.Second)
		}
		result := h.refuseAnnouncedHandover(ctx, exhaustion, task, role, why)
		if announced && (result.acted() || result.why == handedOverStopWhy) {
			h.poolSweep.forgetHandover(key)
		}
		return result
	}
	newJob, _, ok := quotaReplacementJob(task.Job)
	if !ok {
		return notice("replacement_limit")
	}
	handover, refusal, transient := h.prepareHandover(ctx, &exhaustion, task, prior, record, newJob, taskID)
	if refusal != "" {
		if refusal == "already_replaced" || (!announced && refusal == handoverSuccessorUnavailable) {
			h.logger.Info("pool hand-over not prepared", "job", task.Job, "reason", refusal)
			if announced {
				h.poolSweep.forgetHandover(key)
			}
			return poolJobSkip(role, refusal)
		}
		if announced && transient {
			h.poolSweep.rememberCheckout(key, exhaustion.Progress)
			// Legacy reports without at= cannot establish the deadline.
			if exhaustion.AnnouncedAt.IsZero() || h.now().Sub(exhaustion.AnnouncedAt) < handoverRetryBudget {
				return poolJobSkip(role, refusal)
			}
			refusal = "gave_up_" + refusal
		}
		return notice(refusal)
	}
	create := h.createPoolAction
	if locked {
		create = h.createPoolActionLocked
	}
	if announced {
		handover.Progress = exhaustion.Progress
		handover.Progress.Elapsed = h.now().Sub(handover.Progress.First).Round(time.Second)
	}
	if err := create(ctx, exhaustion, task, app, handover); err != nil {
		return poolJobSkip(role, "handover_not_queued")
	}
	if announced {
		h.poolSweep.forgetHandover(key)
	}
	return poolJobResult{action: poolJobQueued, role: role}
}

// handedOverStopWhy is the skip reason of a stop whose hand-over already failed
// (hk 7362): nothing is queued, no owner notice is sent, and an announced stop
// is settled, so the node stops sending it.
const handedOverStopWhy = "stop_handed_over_failed"

type handoverRetryKey struct{ Job, Stop string }

// Only announced stops with outstanding retries use this map. The terminal row keeps the
// figures and checkout needed to replay the same notice after a restart.
type handoverProgress struct {
	First time.Time
	// Reset is for the notice only. The pane sequence identifies the announced stop.
	Reset       time.Time `json:",omitzero"`
	Attempts    int
	Elapsed     time.Duration
	Cwd, Branch string
}

func (s *poolSweepState) handoverAttempt(key handoverRetryKey, now time.Time) handoverProgress {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.retries == nil {
		s.retries = make(map[handoverRetryKey]handoverProgress)
	}
	p := s.retries[key]
	if p.Attempts == 0 {
		p.First = now
	}
	p.Attempts++
	s.retries[key] = p
	return p
}

// A later pane inventory can fail before it returns the known checkout.
func (s *poolSweepState) rememberCheckout(key handoverRetryKey, progress handoverProgress) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if current, ok := s.retries[key]; ok && progress.Cwd != "" && current.First.Equal(progress.First) {
		current.Cwd = progress.Cwd
		s.retries[key] = current
	}
}

func (s *poolSweepState) forgetHandover(key handoverRetryKey) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.retries, key)
}

// stopHandedOverFailed reports whether the stop already has a final failed
// hand-over decision, including a refusal row (hk 7367). The stop identity is
// its job, attempt, pool, cause, account, reset and pane state sequence. A sweep,
// or a row made by one, reads no pane state and matches its window. The decision
// is stored durably, so a restart does not restart the loop.
func (h *HubServer) stopHandedOverFailed(ctx context.Context, job string, exhaustion poolExhaustion) (bool, error) {
	rows, err := h.inbox.store.poolActionsOf(ctx, job)
	if err != nil {
		return false, err
	}
	reset := exhaustionResetUnix(exhaustion)
	for _, row := range rows {
		handover := row.Data.Handover
		if handover == nil || handover.Outcome != handoverFailed || row.Data.Kind != poolActionKindHandover && row.Data.Kind != poolActionKindRefusal {
			continue
		}
		if handover.Pool != exhaustion.Pool || handover.Cause != exhaustion.Cause {
			continue
		}
		if handover.StopSeq != nil && exhaustion.StopSeq != nil && *handover.StopSeq != *exhaustion.StopSeq {
			continue
		}
		if row.Data.Kind == poolActionKindRefusal {
			// These owner decisions are scoped to the announcement. They
			// carry no evidence that a hand-over was tried for this attempt.
			if eventScopedQuotaRefusal(handover.Reason) {
				continue
			}
			// Refusal rows written before hk 7367 did not carry account, reset
			// or attempt. Missing values on those rows are unspecified, while a
			// new row marked AttemptUnavailable only matches another unknown.
			attemptMatches := handover.Attempt == exhaustion.StopAttempt || handover.Attempt == ""
			if handover.AttemptUnavailable {
				attemptMatches = exhaustion.StopAttempt == ""
			}
			if handover.Account != "" && handover.Account != exhaustion.Account || handover.Reset != 0 && handover.Reset != reset || !attemptMatches {
				continue
			}
		} else if handover.Account != exhaustion.Account || handover.Reset != reset || handover.Attempt != exhaustion.StopAttempt {
			continue
		}
		return true, nil
	}
	return false, nil
}

// exhaustionResetUnix is the reset a hand-over row stores: unix seconds, zero
// when the exhaustion names none.
func exhaustionResetUnix(exhaustion poolExhaustion) int64 {
	if exhaustion.Reset.IsZero() {
		return 0
	}
	return exhaustion.Reset.Unix()
}

// nodeResumes is how many quota-stop resumes host's node recorded for job,
// read through job.result. A record the hub cannot read counts as one resume
// already taken: the stop then hands over instead of waiting again. That also
// covers a node that predates quota_resumes.
func (h *HubServer) nodeResumes(ctx context.Context, host, job string) int {
	var ledger nodeJobResult
	if !h.nodeCall(ctx, host, nodeCommandJobResult, nodeJobResultArgs{Job: job}, spawnHeldPaneProbeWait, &ledger) || ledger.QuotaResumes == nil {
		return 1
	}
	return *ledger.QuotaResumes
}

// otherHostCanTakeSuccessor reports whether a host other than machine can take
// a spec-checkout successor: connected, advertising spawn_v2, and accepting.
// handleSpawn refuses a checkout spawn on any other host, so one of these is
// the only place the successor can be placed after the close (hk 5311).
func (h *HubServer) otherHostCanTakeSuccessor(machine string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	for name, record := range h.nodes {
		if name != machine && record != nil && record.agent != nil && record.state == "connected" && record.capabilities["spawn_v2"] && h.acceptingEffectiveLocked(name, record.accepting) {
			return true
		}
	}
	return false
}

// notifyPoolExhausted is today's owner notice, now the exception.
func (h *HubServer) notifyPoolExhausted(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, role, why string) poolJobResult {
	return h.notifyPoolExhaustedAs(ctx, exhaustion, task, role, why, poolStopNoticeID(task.Job, ""))
}

// poolStopNoticeID identifies sweep notices and event-scoped decisions.
// Older hubs also used it for blocked announcements.
func poolStopNoticeID(job, stopEvent string) string {
	if stopEvent == "" {
		return "pool-exhausted:" + job
	}
	sum := sha256.Sum256([]byte(stopEvent))
	return "pool-exhausted:" + job + ":" + hex.EncodeToString(sum[:8])
}

func eventScopedQuotaRefusal(why string) bool {
	return why == quotaHandoverRevivedAuthorRefusal || strings.HasPrefix(why, quotaHandoverCapabilityRefusal)
}

// Only an announcement owns a durable refusal. When the node can
// announce a fenced quota stop, its sweep leaves preparation failures
// to the node and releases the job for a later pass.
func (h *HubServer) refuseAnnouncedHandover(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, role, why string) poolJobResult {
	if exhaustion.StopEvent == "" {
		if exhaustion.nodeOwnsRefusal {
			h.logger.Info("pool hand-over not prepared", "job", task.Job, "reason", why)
			return poolJobSkip(role, why)
		}
		return h.notifyPoolExhausted(ctx, exhaustion, task, role, why)
	}
	if !eventScopedQuotaRefusal(why) {
		if failed, err := h.stopHandedOverFailed(ctx, task.Job, exhaustion); err != nil {
			return poolJobSkip(role, "store_unavailable")
		} else if failed {
			return poolJobSkip(role, handedOverStopWhy)
		}
	}
	id, err := fleet.NewRequestID()
	if err != nil {
		return poolJobSkip(role, "request_id")
	}
	h.mu.Lock()
	epoch := uint64(1)
	if job := h.jobs[task.Job]; job != nil && job.Epoch > 0 {
		epoch = job.Epoch
	}
	h.mu.Unlock()
	if checkout := task.Request.Repository.Checkout; checkout != nil {
		exhaustion.Progress.Branch = checkout.Branch
	}
	refusal := &poolHandover{
		Pool: exhaustion.Pool, Cause: exhaustion.Cause, Account: exhaustion.Account, Reset: exhaustionResetUnix(exhaustion),
		StopSeq: exhaustion.StopSeq, StopEvent: exhaustion.StopEvent, Attempt: exhaustion.StopAttempt, AttemptUnavailable: exhaustion.AttemptUnavailable,
		Progress: exhaustion.Progress, Outcome: handoverFailed, Reason: why,
	}
	row := poolAction{ID: id, Job: task.Job, Node: spawnHolderHost(task), Epoch: epoch, Phase: poolActionDone, Data: poolActionData{
		Owner: task.Owner, Kind: poolActionKindRefusal, Handover: refusal,
	}}
	if err := h.inbox.store.insertPoolAction(ctx, row, h.now().UTC()); err != nil {
		return poolJobSkip(role, "store_unavailable")
	}
	return h.sendHandoverRefusal(ctx, row)
}

// Replay from the row so the notice has the same host, branch, attempts
// and event id after a failed inbox write or a restart.
func (h *HubServer) sendHandoverRefusal(ctx context.Context, row poolAction) poolJobResult {
	ho := row.Data.Handover
	task := hubSpawnTask{Job: row.Job, Owner: row.Data.Owner}
	task.Outcome.Host = row.Node
	e := ho.exhaustion()
	e.StopEvent = ho.StopEvent
	eventID := poolStopNoticeID(row.Job, ho.StopEvent)
	if handoverRefusalType(ho.Reason) == "blocked" {
		var owned bool
		var err error
		eventID, owned, err = h.blockedHandoverNotice(ctx, row, poolNoticeOwner(task), eventID)
		if err != nil {
			return poolJobSkip("implementer", "store_unavailable")
		} else if owned {
			return poolJobResult{action: poolJobNotified, role: "implementer", why: ho.Reason}
		}
	}
	return h.notifyPoolExhaustedAs(ctx, e, task, "implementer", ho.Reason, eventID)
}

// poolNoticeOwner is the lane a job's pool notices go to.
func poolNoticeOwner(task hubSpawnTask) string {
	if strings.HasPrefix(task.Job, "mwr-") {
		return "mergewake"
	}
	return task.Owner
}

func handoverRefusalType(why string) string {
	switch {
	case eventScopedQuotaRefusal(why):
		return "decision"
	case why == "task_rebound" || why == "":
		return "info"
	default:
		return "blocked"
	}
}

func handoverExplanation(reason string) string {
	switch strings.TrimPrefix(reason, "gave_up_") {
	case "worktree_git_unread":
		return "Git could not read the checkout or remote branch"
	case "worktree_git_failed", "worktree_mismatch", handoverGitFailed:
		return "The checkout could not be verified as this job’s worktree"
	case "worktree_unavailable":
		return "The node did not answer the worktree check"
	case "snapshot_failed":
		return "The node could not confirm a saved copy of the work"
	case "pane_unavailable":
		return "The hub could not find the job’s pane"
	case "replacement_limit":
		return "The job has reached its replacement limit"
	case "pinned":
		return "The job is pinned to this host"
	case "no_branch":
		return "The job has no branch to continue"
	case "branch_in_use":
		return "No other host could check out the branch"
	case "not_replaceable":
		return "The job has no task or parent to carry forward"
	case "successor_name_collision":
		return "Another job already uses the successor’s name"
	case handoverSuccessorUnavailable:
		return "The hub could not check the successor’s name"
	case handoverPaneChanged:
		return "The pane changed before the close"
	case handoverQuestionOpen:
		return "The job needs an answer to an open question"
	case handoverJobMissing:
		return "The original job directory is gone"
	case "stop_seq_unsupported":
		return "The node cannot confirm that the pane is still stopped"
	case "close_refused":
		return "The node refused to close the pane"
	case "end_reason_too_long":
		return "The close reason would be too long"
	case "invalid_successor", "invalid_label":
		return "The successor’s launch request was invalid"
	case handoverDirty:
		return "The worktree has uncommitted changes"
	case handoverUnpushed:
		return "The branch has unpushed commits"
	case "worktree_" + handoverBranchMismatch, handoverBranchMismatch:
		return "The checkout is on another branch"
	case "worktree_" + nodeCaptureNotAJob:
		return "The node could not find the job directory"
	case "close_status_unavailable", "attempt_unavailable":
		return "The hub could not verify the current job attempt"
	case "snapshot_stop_seq_unsupported":
		return "The node cannot verify the stopped pane before saving work"
	case "snapshot_push_failed":
		return "The node could not push the snapshot"
	case "snapshot_" + handoverEpochMismatch:
		return "The node and hub disagree about which job owns the pane"
	case "snapshot_" + handoverPaneChanged:
		return "The pane resumed before the snapshot was taken"
	case "snapshot_" + handoverBranchMismatch:
		return "The branch changed before the snapshot"
	case "snapshot_" + handoverGitFailed:
		return "Git could not verify the snapshot"
	case "snapshot_" + nodeCaptureNotAJob:
		return "The node could not find the job to save its work"
	case "snapshot_origin_mismatch":
		return "The remote did not confirm the snapshot"
	}
	if strings.HasPrefix(reason, "successor ") {
		return "The successor could not start"
	}
	if strings.HasPrefix(reason, "old job ") {
		return "The old job ended or changed owners before the successor could start"
	}
	if strings.HasPrefix(reason, "snapshot_") {
		return "The node could not safely save the worktree because of " + strings.ReplaceAll(strings.TrimPrefix(reason, "snapshot_"), "_", " ")
	}
	return "The hub could not complete the hand-over"
}

func handoverBlockedText(job string, e poolExhaustion, reason, host string, p handoverProgress, advice string) string {
	reset := "unknown"
	if e.Pool == "" {
		e.Pool = "unknown"
	}
	if host == "" {
		host = "unknown host"
	}
	if !p.Reset.IsZero() {
		e.Reset = p.Reset
	}
	if !e.Reset.IsZero() {
		reset = e.Reset.UTC().Format(time.RFC3339)
	}
	tries := ""
	if p.Attempts > 1 {
		tries = fmt.Sprintf(" after %d attempts over %s", p.Attempts, p.Elapsed)
	}
	explanation := handoverExplanation(reason)
	if advice != "" {
		explanation = "The hand-over of " + job + " failed. " + explanation
	}
	text := fmt.Sprintf("Job %s, pool %s, reset %s. The hub tried to hand over the job and stopped%s. %s (%s). Work on %s", job, e.Pool, reset, tries, explanation, reason, host)
	if p.Cwd != "" {
		text += ", worktree " + utf8PrefixWithin(p.Cwd, 512)
	}
	if p.Branch != "" {
		text += ", branch " + utf8PrefixWithin(p.Branch, 256)
	}
	text += ", jobs/" + job + "/ under the node’s inbox root. "
	if advice != "" {
		text += advice + " "
	}
	return text + poolRespawnText(job)
}

func failedHandoverText(action poolAction) string {
	ho := action.Data.Handover
	p := ho.Progress
	p.Cwd, p.Branch = ho.Cwd, ho.Branch
	advice := "Check the successor before respawning."
	if action.Data.Withdrawn {
		advice = handoverFailureAdvice(ho.Reason)
		if ho.Reason == "stop_seq_unsupported" {
			advice = action.Data.Text + ". " + advice
		}
	}
	return handoverBlockedText(action.Job, ho.exhaustion(), ho.Reason, action.Node, p, advice)
}

// notifyPoolExhaustedAs publishes the notice with its caller's durable id.
func (h *HubServer) notifyPoolExhaustedAs(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, role, why, eventID string) poolJobResult {
	event := hubJobEventPayload{EventID: eventID, Host: "hub", Epoch: 1}
	var text string
	event.NotifyType = handoverRefusalType(why)
	if event.NotifyType == "decision" {
		event.OwnerLane = task.Owner
		event.quotaRefusalJob = task.Job
		if why == quotaHandoverRevivedAuthorRefusal {
			text = "Job " + task.Job + " had reported READY and was working on findings when it stopped on the quota limit for pool " + exhaustion.Pool + "."
			if !exhaustion.Reset.IsZero() {
				text += " The pool resets at " + exhaustion.Reset.UTC().Format(time.RFC3339) + "."
				text += " The hub started no successor. Start one from the pushed branch or wait for the reset."
			} else {
				text += " The reset time is unknown. The hub started no successor. Start one from the pushed branch or wait until the pool has quota again."
			}
		} else {
			// The hub cannot verify the pane is still at the reported stop.
			text = "Quota stop reported for job " + task.Job
			if exhaustion.Pool != "" {
				text += " in pool " + exhaustion.Pool
			}
			text += ". Hand-over refused (" + why + "). Verify the job is still stopped before closing it."
		}
	} else {
		event.OwnerLane = poolNoticeOwner(task)
		if role == "implementer" && event.NotifyType == "blocked" && exhaustion.StopEvent != "" {
			text = handoverBlockedText(task.Job, exhaustion, why, spawnHolderHost(task), exhaustion.Progress, "")
		} else {
			if role != "implementer" {
				event.NotifyType = "info"
			}
			event.Notice = ownerNoticeFor(task.Job, "pool_exhausted", false)
			text = poolExhaustionText(exhaustion, task.Job)
			if why != "" {
				text += " (reason: " + why + ")"
			}
		}
	}
	event.JobID = laneEventTransportID(event.OwnerLane, eventID)
	event.Text = utf8PrefixWithin(text, laneEventTextLimit)
	result := h.relayLaneEventContext(ctx, event, nil)
	if result.ID == 0 || result.PersistFailed {
		return poolJobSkip(role, "owner_not_notified")
	}
	return poolJobResult{action: poolJobNotified, role: role, why: why}
}

// waitPoolStop records the wait as a final row and tells the owner once.
func (h *HubServer) waitPoolStop(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, why string) poolJobResult {
	const role = "implementer"
	id, err := fleet.NewRequestID()
	if err != nil {
		return poolJobSkip(role, "request_id")
	}
	h.mu.Lock()
	epoch := uint64(1)
	if job := h.jobs[task.Job]; job != nil && job.Epoch > 0 {
		epoch = job.Epoch
	}
	h.mu.Unlock()
	row := poolAction{ID: id, Job: task.Job, Node: spawnHolderHost(task), Epoch: epoch, Phase: poolActionDone, Data: poolActionData{
		Owner: task.Owner, Kind: poolActionKindWait,
		Handover: &poolHandover{Pool: exhaustion.Pool, Cause: exhaustion.Cause, Reset: exhaustion.Reset.Unix()},
	}}
	if err := h.inbox.store.insertPoolAction(ctx, row, h.now().UTC()); err != nil {
		return poolJobSkip(role, "store_unavailable")
	}
	return h.notifyPoolWait(ctx, exhaustion, task, why)
}

// poolWaited reports a result reason that records a wait: every wait reason
// quotaDecisionJob gives (hk 5349 added the reset already past and the policy
// default when a task names no expected time). The sweep releases a waited
// job's claim on any of them, so a later stop with another reset reaches it.
func poolWaited(why string) bool {
	switch why {
	case poolWaitReason, "reset_within_default_expected", "reset_passed":
		return true
	}
	return false
}

// notifyPoolWait publishes the wait's fixed-id notice unless the inbox
// already owns it, so a crash after the wait row is stored is repaired by the
// next pass.
func (h *HubServer) notifyPoolWait(ctx context.Context, exhaustion poolExhaustion, task hubSpawnTask, why string) poolJobResult {
	const role = "implementer"
	eventID := fmt.Sprintf("pool-wait:%s:%d", task.Job, exhaustion.Reset.Unix())
	if owned, err := h.inbox.store.poolNoticeOwned(ctx, task.Owner, eventID); err != nil {
		return poolJobSkip(role, "store_unavailable")
	} else if owned {
		return poolJobSkip(role, "waiting")
	}
	text := fmt.Sprintf("[panewire] %s waits for the %s reset at %s (%s %s); a later stop hands it over.", task.Job, exhaustion.Pool, exhaustion.Reset.UTC().Format(time.RFC3339), exhaustion.Pool, exhaustion.Cause)
	result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(task.Owner, eventID), OwnerLane: task.Owner, NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: ownerNoticeFor(task.Job, "pool_wait", false)}, nil)
	if result.ID == 0 || result.PersistFailed {
		return poolJobSkip(role, "owner_not_notified")
	}
	return poolJobResult{action: poolJobNotified, role: role, why: why}
}

// handoverQuestion returns the question even if only the reply scan failed.
func (s *laneInboxStore) handoverQuestion(parent context.Context, task hubSpawnTask, label string) (laneInboxItem, *hubJobEventPayload, error) {
	ctx, cancel := s.op(parent)
	defer cancel()
	question, err := s.latestHandoverEvent(ctx, "sender=? AND created_at>=?", []any{spawnHolderHost(task), task.Created.UnixMilli()}, func(item laneInboxItem) bool {
		event := item.Event
		return event.PaneID == task.Outcome.Pane && event.NotifyType != "info" && fleet.LaneEventSentByPane(event.NotifyType, event.EventID)
	})
	if err != nil || !fleet.LaneEventAsksDecision(question.Event.NotifyType, question.Event.Text) {
		return laneInboxItem{}, nil, err
	}
	// The relay can file a job-addressed order under its worker label.
	// Check the original destination to exclude mail to a reused label.
	if label == "" {
		label = task.Job
	}
	reply, err := s.latestHandoverEvent(ctx, "lane IN (?,?) AND (created_at>? OR (created_at=? AND id>?))",
		[]any{task.Job, label, question.CreatedAt, question.CreatedAt, question.ID}, func(item laneInboxItem) bool {
			event := item.Event
			addressed := event.OwnerLane == task.Job || item.Lane == task.Job && event.OwnerLane == ""
			return addressed && (event.NotifyType == "order" || event.NotifyType == "decision")
		})
	if reply.ID == 0 {
		return question, nil, err
	}
	return question, &reply.Event, nil
}

// latestHandoverEvent reads at most ten pages per lookup. The inbox id
// breaks ties between messages received in the same millisecond.
func (s *laneInboxStore) latestHandoverEvent(ctx context.Context, where string, args []any, matches func(laneInboxItem) bool) (laneInboxItem, error) {
	const batch = 500
	const limit = 5000
	const earlier = " AND (created_at<? OR (created_at=? AND id<?))"
	newest := " ORDER BY created_at DESC,id DESC LIMIT " + strconv.Itoa(batch)
	query := "SELECT " + laneInboxColumns + " FROM lane_inbox WHERE kind='lane.event' AND " + where
	n := len(args)
	for scanned := 0; scanned < limit; scanned += batch {
		rows, err := s.db.QueryContext(ctx, s.q(query+newest), args...)
		if err != nil {
			return laneInboxItem{}, err
		}
		var last laneInboxItem
		count := 0
		for rows.Next() {
			item, err := scanLaneInbox(rows)
			if err != nil || matches(item) {
				rows.Close()
				return item, err
			}
			last = item
			count++
		}
		if err := rows.Close(); err != nil {
			return laneInboxItem{}, err
		}
		if err := rows.Err(); err != nil || count < batch {
			return laneInboxItem{}, err
		}
		if scanned == 0 {
			query += earlier
		}
		args = append(args[:n], last.CreatedAt, last.CreatedAt, last.ID)
	}
	return laneInboxItem{}, errors.New("hand-over inbox scan reached its row limit")
}

const (
	handoverQuestionStart = "[BEGIN HAND-OVER QUESTION]"
	handoverQuestionEnd   = "[END HAND-OVER QUESTION]"
	handoverReminder      = "The old job may have an unanswered question, so read the task's comments."
)

// carryHandoverQuestion returns true when the successor has instructions or
// a complete scan established that the pane has no question to hand over.
func (h *HubServer) carryHandoverQuestion(ctx context.Context, task hubSpawnTask, label string, request *fleet.Submission, notes *nodeJobNotesResult) bool {
	item, reply, err := h.inbox.store.handoverQuestion(ctx, task, label)
	if err != nil {
		h.logger.Warn("could not finish reading hand-over question", "job", task.Job, "error", err)
	} else if item.Event.EventID == "" {
		return true
	}
	// Reserve the shortest saved-notes retrieval command first.
	room := hubSpawnMaxBriefBytes - len(request.Brief)
	if notes != nil && notes.Outcome == "saved" {
		room -= len(savedHandoverNotesCommand(notes.Key)) + 2
	}
	add := func(text string) bool {
		paragraph := "\n" + handoverQuestionStart + "\n" + text + "\n" + handoverQuestionEnd + "\n"
		if len(paragraph) > room {
			return false
		}
		candidate := *request
		candidate.Brief += paragraph
		if _, invalid := fleet.ValidateSubmission(candidate); invalid != nil {
			return false
		}
		*request = candidate
		return true
	}
	if item.Event.EventID != "" {
		paragraph := fmt.Sprintf("Earlier question (event %q at %s), quoted: %q.", item.Event.EventID, time.UnixMilli(item.CreatedAt).UTC().Format(time.RFC3339Nano), utf8PrefixWithin(item.Event.Text, 1<<10))
		if reply != nil {
			paragraph += fmt.Sprintf(" Earlier reply, quoted: %q.", utf8PrefixWithin(reply.Text, 1<<10))
		} else if err != nil {
			paragraph += " A reply may exist in the old job's lane."
		}
		paragraph += " Read the task's comments for an answer given after that time. If there is one, follow it. Otherwise ask the same question again as your own decision event before the step it concerns. Continue work that does not depend on the answer."
		if add(paragraph) {
			return true
		}
		if err == nil {
			h.logger.Warn("hand-over question did not fit or validate in successor brief", "job", task.Job)
		}
	}
	return add(handoverReminder)
}

// prepareHandover reads the old worktree's branch and start point through
// its node and builds the successor submission without modifying the worktree.
// prepareHandover's third result reports a refusal that is only unavailable
// evidence (a pane list cut short, a node that did not answer, a lookup that
// failed): the announcement retries it within its eight-minute budget.
func (h *HubServer) prepareHandover(ctx context.Context, exhaustion *poolExhaustion, task hubSpawnTask, prior fleet.Spawn, record map[string]any, newJob, taskID string) (*poolHandover, string, bool) {
	switch successor, err := h.inbox.store.latestSpawnForJob(ctx, newJob); {
	case err == nil:
		if successor.ReplacedFrom == task.Job && successor.ReplacedReason == "claim" && successor.Owner == task.Owner && hubSpawnArg(successor.Request.Args, "--parent-job") == task.Job {
			// This job's own hand-over or quota replacement placed it: the claim
			// itself wrote the lineage, which a name and a flag cannot forge.
			return nil, "already_replaced", false
		}
		// The next name belongs to something else: nothing is replaced under it.
		return nil, "successor_name_collision", false
	case !errors.Is(err, sql.ErrNoRows):
		// Only a definite absence lets a hand-over start; an unreadable store
		// proves neither that a successor exists nor that none does.
		return nil, handoverSuccessorUnavailable, true
	}
	old := task.Request
	if prior.Task == "" && prior.ParentJob == "" {
		return nil, "not_replaceable", false
	}
	if prior.Host != "" && prior.Host != "auto" {
		// A pinned host cannot move off the old host; the owner decides. A
		// pinned profile is dropped instead (handoverSuccessorRequest): the
		// successor is placed automatically, off the spent pool.
		return nil, "pinned", false
	}
	if !validNodeEndReason(handoverEndReason(record, *exhaustion, newJob)) {
		return nil, "end_reason_too_long", false
	}
	checkout := old.Repository.Checkout
	if checkout == nil || checkout.Origin == "" || checkout.Branch == "" {
		return nil, "no_branch", false
	}
	host, label := spawnHolderHost(task), heldAgentName(task, record)
	probe := h.probeHeldPane(ctx, host, task.Outcome.Pane, label)
	if probe.state != heldPanePresent || !validNodeCommandPath(probe.row.Cwd) {
		// An unknown probe (a cut list, an unreachable node) is no proof the pane
		// is gone; only a complete inventory without it is.
		return nil, "pane_unavailable", probe.state == heldPaneUnknown
	}
	exhaustion.Progress.Cwd = probe.row.Cwd
	var read nodeHandoverCheckResult
	if !h.nodeCall(ctx, host, nodeCommandHandoverCheck, nodeHandoverCheckArgs{Job: task.Job, Cwd: probe.row.Cwd, Origin: checkout.Origin, Branch: checkout.Branch}, hubNodeCommandWait, &read) {
		return nil, "worktree_unavailable", true
	}
	var snapshot *poolHandoverSnapshot
	if read.Outcome == handoverDirty || read.Outcome == handoverUnpushed {
		var refusal string
		snapshot, read, refusal = h.handoverSnapshot(ctx, host, task.Job, probe.row.Cwd, checkout, read.Outcome, exhaustion.StopSeq)
		if refusal != "" {
			return nil, refusal, refusal == "snapshot_failed" || refusal == "worktree_unavailable"
		}
	}
	if read.Outcome != handoverCheckOK {
		return nil, "worktree_" + read.Outcome, read.Outcome == handoverGitUnread
	}
	if read.Top != "" {
		exhaustion.Progress.Cwd = read.Top
	}
	if base := filepath.Base(read.Top); base != checkout.Dir && base != old.Repository.Worktree {
		// The pane sits in another checkout than the job's own.
		return nil, "worktree_mismatch", false
	}
	if !h.otherHostCanTakeSuccessor(host) {
		// The old worktree keeps the branch on this host until the close
		// settles, and the successor's checkout is refused branch_in_use there
		// (node_worktree.go nodePrepareSuccessor). With no other host to place
		// it on, refuse before any close (review 4611190394).
		return nil, "branch_in_use", false
	}
	request, err := handoverSuccessorRequest(old, task.Job, newJob, handoverExclude(*exhaustion), host, *exhaustion, read, snapshot)
	if err != nil {
		return nil, "invalid_successor", false
	}
	if next, err := fleet.ValidateSubmission(request); err != nil || !validLaneReference(next.Owner) {
		return nil, "invalid_successor", false
	}
	if label := hubSpawnArg(request.Args, "-l"); label != "" && !fleet.ValidAgentName(label) {
		return nil, "invalid_label", false
	}
	// Only a valid successor can justify publishing the predecessor's files.
	notes := h.handoverJobNotes(ctx, host, task.Job, taskID)
	handled := h.carryHandoverQuestion(ctx, task, label, &request, notes)
	budget := min(4<<10, hubSpawnMaxBriefBytes-len(request.Brief))
	paragraph := handoverJobParagraph(host, task.Job, notes, budget)
	if paragraph == "" && handled {
		// The hand-over must still proceed when the original instructions
		// and the checkout note already consume the entire brief.
		h.logger.Warn("no room for hand-over notes in successor brief", "job", task.Job, "available_bytes", budget)
	} else if paragraph != "" {
		withNotes := request
		withNotes.Brief += paragraph
		if _, err := fleet.ValidateSubmission(withNotes); err == nil {
			request = withNotes
		} else {
			h.logger.Warn("hand-over notes did not validate in successor brief", "job", task.Job)
		}
	}
	return &poolHandover{Successor: request, Job: newJob, Pool: exhaustion.Pool, Cause: exhaustion.Cause, Reset: exhaustionResetUnix(*exhaustion), Account: exhaustion.Account,
		Task: taskID, Cwd: probe.row.Cwd, Branch: read.Branch, Snapshot: snapshot, QuestionHandled: handled, StopSeq: exhaustion.StopSeq, StopEvent: exhaustion.StopEvent, Attempt: exhaustion.StopAttempt}, "", false
}

// handoverSnapshot runs worktree.handover_snapshot for a worktree the check
// found dirty or unpushed, and turns the result into the read the rest of
// prepareHandover builds on: the snapshot commit stands in for the pushed tip.
// A node without handover_snapshot_v1 keeps the check's refusal; a failed or
// refused snapshot is the refusal the owner notice names, with no close.
func (h *HubServer) handoverSnapshot(ctx context.Context, host, job, cwd string, checkout *fleet.HubCheckout, why string, stopSeq *int64) (*poolHandoverSnapshot, nodeHandoverCheckResult, string) {
	if !h.nodeHasCapability(host, hubCapabilityHandoverSnapshot) {
		return nil, nodeHandoverCheckResult{}, why
	}
	if stopSeq != nil && !h.nodeHasCapability(host, hubCapabilitySnapshotStopSeq) {
		// A snapshot publishes the worktree to origin before any close: for a stop
		// it must be bound to the pane state, and this node cannot (hk 5780).
		return nil, nodeHandoverCheckResult{}, "snapshot_stop_seq_unsupported"
	}
	h.mu.Lock()
	epoch := uint64(0)
	if record := h.jobs[job]; record != nil {
		epoch = record.Epoch
	}
	h.mu.Unlock()
	if epoch == 0 {
		return nil, nodeHandoverCheckResult{}, "worktree_unavailable"
	}
	var snap nodeHandoverSnapshotResult
	if !h.nodeCall(ctx, host, nodeCommandHandoverSnapshot, nodeHandoverSnapshotArgs{Job: job, Epoch: epoch, Cwd: cwd, Origin: checkout.Origin, Branch: checkout.Branch, StopSeq: stopSeq}, hubNodeCommandWait, &snap) ||
		!validNodeHandoverSnapshotResult(snap) || snap.Outcome == handoverSnapshotOK && snap.Ref != handoverSnapshotRef(job, snap.Commit) {
		return nil, nodeHandoverCheckResult{}, "snapshot_failed"
	}
	if snap.Outcome != handoverSnapshotOK {
		refusal := snap.Outcome
		if !strings.HasPrefix(refusal, "snapshot_") {
			refusal = "snapshot_" + refusal
		}
		if snap.Reason != "" {
			refusal += "_" + snap.Reason
		}
		return nil, nodeHandoverCheckResult{}, refusal
	}
	stored := &poolHandoverSnapshot{Ref: snap.Ref, Commit: snap.Commit, Tree: snap.Tree, Parent: snap.Parent, Untracked: snap.Untracked, UntrackedMore: snap.UntrackedMore}
	read := nodeHandoverCheckResult{Outcome: handoverCheckOK, Top: snap.Top, Branch: snap.Branch, Pushed: snap.Commit}
	return stored, read, ""
}

// handoverExclude is the pool the successor excludes: the band a quota
// reading spent (a Devin free limit is devin-free, a paid window the paid
// band), the whole pool for a pool-wide cause, and none for a Command Code
// account credit stop, whose account mark keeps the successor off the spent
// account (hk 5138).
func handoverExclude(exhaustion poolExhaustion) string {
	switch {
	case exhaustion.accountCredit():
		return ""
	case exhaustion.Cause == poolCauseQuotaStop:
		// A screen stop names the band it spent (hk 5780); an account-scoped one
		// only the account, which its durable mark keeps the successor off.
		if exhaustion.Account != "" {
			return ""
		}
		if exhaustion.Band != "" {
			return exhaustion.Band
		}
		return exhaustion.Pool
	case exhaustion.Cause == poolCauseFreeLimit:
		return fleet.BandKey(exhaustion.Pool + "-free")
	case exhaustion.fromQuota():
		return fleet.BandKey(exhaustion.Pool)
	}
	return exhaustion.Pool
}

// excludeHostArg adds host to the --exclude-host list of args, keeping the
// hosts the replaced submission already excludes.
func excludeHostArg(args []string, host string) []string {
	var hosts []string
	if raw := hubSpawnArg(args, "--exclude-host"); raw != "" {
		hosts = strings.Split(raw, ",")
	}
	if !slices.Contains(hosts, host) {
		hosts = append(hosts, host)
	}
	for i := slices.Index(args, "--exclude-host"); i >= 0 && i+1 < len(args); i = slices.Index(args, "--exclude-host") {
		args = slices.Delete(args, i, i+2)
	}
	return append(args, "--exclude-host", strings.Join(hosts, ","))
}

// hkRecordTaskID is the task an hk job record names.
func hkRecordTaskID(record map[string]any) string {
	switch task := record["task_id"].(type) {
	case float64:
		if task > 0 {
			return strconv.FormatInt(int64(task), 10)
		}
	case string:
		return strings.TrimSpace(task)
	}
	return ""
}

// Only remove a complete generated block with exact marker lines.
func priorHandoverBrief(brief string) string {
	// A quote is a single line because the event id and texts use %q.
	// Do not pair a stray marker in the original instructions with a later
	// generated end marker.
	start := "\n" + handoverQuestionStart + "\n"
	i := strings.LastIndex(brief, start)
	if i < 0 {
		return brief
	}
	line, rest, ok := strings.Cut(brief[i+len(start):], "\n")
	if !ok || line == "" {
		return brief
	}
	after, paired := strings.CutPrefix(rest, handoverQuestionEnd+"\n")
	if !paired {
		return brief
	}
	return brief[:i] + after
}

// handoverSuccessorRequest is the stored successor: the quota replacement's
// submission (same role, owner and brief, job <old>-q<n>, the spent pool
// excluded) as a spec checkout of the branch at its last pushed commit — or,
// with snapshot, at the verified snapshot commit — with --parent-job <old> in
// place of --task (the two are exclusive; the task is inherited) and a
// continuation note.
func handoverSuccessorRequest(old fleet.Submission, oldJob, newJob, exclude, host string, exhaustion poolExhaustion, read nodeHandoverCheckResult, snapshot *poolHandoverSnapshot) (fleet.Submission, error) {
	next, err := quotaReplacementRequest(old, oldJob, newJob, exclude, "implementer")
	if err != nil {
		return fleet.Submission{}, err
	}
	// No budget waits for this successor inside quotaReplaceWait: it gets the
	// ordinary launch deadline (hk 11231).
	next.DeadlineSeconds = successorDeadlineSeconds(old.DeadlineSeconds)
	// The successor holds no local checkout, inherits the task and is placed
	// automatically: drop -c, --task, a pinned -m and any earlier
	// --parent-job, so exactly one names oldJob.
	for _, flag := range []string{"-c", "--task", "--parent-job", "-m"} {
		for i := slices.Index(next.Args, flag); i >= 0 && i+1 < len(next.Args); i = slices.Index(next.Args, flag) {
			next.Args = slices.Delete(next.Args, i, i+2)
		}
	}
	next.Args = append(next.Args, "--parent-job", oldJob)
	// The old worktree keeps the branch on this host until the close settles,
	// so the successor must not be placed here: its checkout would be refused
	// branch_in_use (hk 5311). prepareHandover checks another host exists.
	next.Args = excludeHostArg(next.Args, host)
	if !strings.HasPrefix(hubSpawnArg(next.Args, "--report-relative"), newJob+"/") {
		// A --parent-job spawn requires a report under its own job or its
		// parent's: it lives in the successor's own job directory, whatever
		// the stopped job inherited.
		for i := slices.Index(next.Args, "--report-relative"); i >= 0 && i+1 < len(next.Args); i = slices.Index(next.Args, "--report-relative") {
			next.Args = slices.Delete(next.Args, i, i+2)
		}
		next.Args = append(next.Args, "--report-relative", newJob+"/report.md")
	}
	// The old job already passed its start gate; its conditions name the task
	// the successor no longer carries.
	next.StartConditions = nil
	dir := fleet.CheckoutWorktreeName(newJob)
	checkout := &fleet.HubCheckout{Origin: old.Repository.Checkout.Origin, Mode: fleet.HubCheckoutSuccessor, Branch: read.Branch, Sha: read.Pushed, Dir: dir}
	if snapshot != nil {
		// The snapshot commit lives under the hand-over ref, which a plain
		// fetch does not carry; the successor fetches it explicitly.
		checkout.Fetch = snapshot.Ref
	}
	next.Repository = fleet.Repository{Name: old.Repository.Name, Origin: checkout.Origin, Worktree: dir, Checkout: checkout}
	next.Brief = strings.TrimRight(priorHandoverBrief(old.Brief), "\n") + handoverNote(oldJob, exhaustion, read, snapshot, host, hubSpawnArg(next.Args, "--report-relative"))
	return next, nil
}

func (h *HubServer) handoverJobNotes(ctx context.Context, host, job, taskID string) *nodeJobNotesResult {
	task, err := strconv.ParseInt(taskID, 10, 64)
	if err != nil || task <= 0 || !h.nodeHasCapability(host, hubCapabilityJobNotes) {
		return nil
	}
	var result nodeJobNotesResult
	args := nodeJobNotesArgs{Job: job, Task: task}
	wait := hubNodeWait(h.nodeCommandWait, hubNodeCommandWait)
	if !h.nodeCall(ctx, host, nodeCommandJobNotesSave, args, wait, &result) ||
		result.Key != "" && !strings.HasPrefix(result.Key, "handover-notes/"+job+"/sha256/") {
		h.logger.Warn("hand-over notes unavailable", "job", job)
		return &nodeJobNotesResult{Outcome: "unavailable"}
	}
	if result.Outcome == "save_failed" {
		h.logger.Warn("hand-over notes could not be saved", "job", job, "reason", result.Reason)
	}
	return &result
}

func savedHandoverNotesCommand(key string) string {
	return fmt.Sprintf("Please read it first: `handoffkeep doc get %s`.", key)
}

// Both checkout forms end with the same job-folder paragraph (docs/quota-stop.md).
func handoverJobParagraph(host, job string, notes *nodeJobNotesResult, budget int) string {
	// Every form is a complete paragraph, including the final newline.
	firstWithin := func(forms ...string) string {
		for _, form := range forms {
			if len(form)+1 <= budget {
				return form + "\n"
			}
		}
		return ""
	}
	folder := fmt.Sprintf("%s:jobs/%s/", host, job)
	full := fmt.Sprintf("\nThe old job folder is %s and ordinary cleanup removes it.", folder)
	if notes == nil {
		return firstWithin(full, "\n"+folder)
	}
	var status string
	switch notes.Outcome {
	case "saved":
		status = savedHandoverNotesCommand(notes.Key)
		full += fmt.Sprintf(" Saved %d files in one document.", notes.Saved)
	case "none":
		status = "No eligible notes were found."
	case "not-a-job":
		status = "The folder was missing."
	default:
		status = "The notes could not be saved."
	}
	full += " " + status
	compact := "\n" + folder + " " + status
	var advice, shortCounts string
	if notes.Outcome != "not-a-job" {
		advice = " A successor on another host cannot read the files left behind. Recreate what you need."
		if notes.Outcome != "unavailable" {
			shortCounts = " Left"
			if notes.Partial {
				full += " The count is partial."
				shortCounts = " Left (partial)"
			}
			counts := fmt.Sprintf("%d files (%d bytes).", notes.Left, notes.LeftBytes)
			full += " Left behind: " + counts
			shortCounts += ": " + counts
		}
	}
	// Reserve the continuation advice before listing whole paths, largest first.
	var paths strings.Builder
	for _, file := range notes.Largest {
		entry := fmt.Sprintf(" %s (%d bytes).", file.Path, file.Size)
		if len(full)+paths.Len()+len(entry)+len(advice)+1 > budget {
			break
		}
		paths.WriteString(entry)
	}
	return firstWithin(full+paths.String()+advice, full, compact+shortCounts, compact, "\n"+status)
}

// handoverNote is the successor's continuation note (docs/quota-stop.md). For
// a snapshot hand-over it names the ref, the untracked paths, and the
// abandoned-worktree patch the cleanup writes; "may still be at host:path
// until cleanup" never promises the old worktree is kept.
func handoverNote(oldJob string, exhaustion poolExhaustion, read nodeHandoverCheckResult, snapshot *poolHandoverSnapshot, host, report string) string {
	if snapshot == nil {
		return fmt.Sprintf("\n\n## Hand-over from %s\nThe hub handed over this job because pool %s ran out (%s). Continue branch %s from its pushed commit %s. The old worktree may still be at %s:%s until cleanup. If cleanup removes it, non-ignored untracked files and work written after the final check are saved in %s:jobs/%s/abandoned-worktree.patch (relative to the node inbox root). Ignored files are not preserved. Write the report to the --report path (relative to the node's jobs directory: %s).\n", oldJob, exhaustion.Pool, exhaustion.Cause, read.Branch, read.Pushed, host, read.Top, host, oldJob, report)
	}
	untracked := "No untracked paths sit outside the snapshot."
	if len(snapshot.Untracked) > 0 {
		untracked = "Untracked paths not in the snapshot: " + strings.Join(snapshot.Untracked, ", ")
		if snapshot.UntrackedMore > 0 {
			untracked += fmt.Sprintf(" (and %d more)", snapshot.UntrackedMore)
		}
		untracked += "."
	}
	return fmt.Sprintf("\n\n## Hand-over from %s\nThe hub handed over this job because pool %s ran out (%s). The old worktree's tracked changes and unpushed commits were saved to %s (%s); this checkout starts from that commit, continuing branch %s. %s The old worktree may still be at %s:%s until cleanup. If cleanup removes it, those files and work written after the snapshot are saved in %s:jobs/%s/abandoned-worktree.patch (relative to the node inbox root). Ignored files are not preserved. Write the report to the --report path (relative to the node's jobs directory: %s).\n", oldJob, exhaustion.Pool, exhaustion.Cause, snapshot.Ref, snapshot.Commit, read.Branch, untracked, host, read.Top, host, oldJob, report)
}

// finishHandover is a settled handover row: the old pane is closed and its
// record is terminal. It submits the stored successor (same request id on
// every retry) and ends the row once the successor settled.
func (h *HubServer) finishHandover(ctx context.Context, action poolAction, state, reason string) error {
	handover := action.Data.Handover
	if handover == nil {
		return errors.New("handover row without its successor")
	}
	if handover.Outcome == "" {
		switch {
		case state != "lost" || reason != action.Data.EndReason:
			// The old job ended another way (it completed, or a watcher wrote
			// its own end): no successor may name it.
			handover.Outcome, handover.Reason = handoverFailed, "old record ended "+state
		case !handover.Submitted:
			// The stored request id makes the claim idempotent: after a crash
			// between the claim and the flag the replay finds the same row.
			// The old job's task role passes to the successor in the same
			// transaction, so no other spawn takes the task between them.
			if _, _, err := h.inbox.store.claimHandoverSuccessor(ctx, handover.Successor, handover.Job, action.Data.Owner, action.Data.SpawnRequest, action.Job, h.now().UTC()); err != nil {
				if _, invalid := fleet.ValidateSubmission(handover.Successor); invalid != nil {
					handover.Outcome, handover.Reason = handoverFailed, "invalid_successor"
					break
				}
				if !errors.Is(err, errSpawnClaimed) {
					return err
				}
				// A sibling row (a close retry copies the row and its request
				// id) may have claimed the same successor first: that is this
				// hand-over's successor, tracked to its own outcome.
				if _, known := h.inbox.store.spawnTask(ctx, handover.Successor.RequestID); known != nil {
					handover.Outcome, handover.Reason = handoverFailed, "claim_refused"
					break
				}
			}
			handover.Submitted = true
			if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
				return err
			}
			select {
			case h.spawnKick <- struct{}{}:
			default:
			}
		}
	}
	if handover.Outcome == "" {
		task, err := h.inbox.store.spawnTask(ctx, handover.Successor.RequestID)
		if err != nil {
			return err
		}
		if spawnStatusActive(task.Status) {
			// I2: the row stays non-final until the successor settled, unless
			// the hub withdraws a queued successor its job no longer needs.
			withdrawn, err := h.withdrawQueuedHandover(ctx, action, task)
			if err != nil || !withdrawn {
				return err
			}
		} else {
			switch cause, withdrawn := spawnHandoverWithdrawCause(task.Outcome.Reason); {
			case withdrawn:
				// The withdrawal's outcome landed before this row was saved.
				handover.Outcome, handover.Reason = handoverWithdrawn, cause
			case task.Status == "succeeded" && task.Outcome.RC == 0:
				handover.Outcome = handoverPlaced
				handover.Reason = task.Outcome.Host + "/" + task.Outcome.Profile
			default:
				handover.Outcome, handover.Reason = handoverFailed, fmt.Sprintf("successor %s rc=%d %s", task.Status, task.Outcome.RC, task.Outcome.Reason)
			}
			if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
				return err
			}
		}
	}
	if handover.Outcome == handoverFailed || handover.Outcome == handoverWithdrawn {
		// No successor holds the task: free the role wherever it sits, the
		// old job's (never transferred) or a successor's that failed. A
		// successor that succeeded (a sibling row placed it) keeps its role.
		ids := []string{action.Data.SpawnRequest}
		if task, err := h.inbox.store.spawnTask(ctx, handover.Successor.RequestID); err == nil && task.Status != "succeeded" {
			ids = append(ids, handover.Successor.RequestID)
		}
		for _, id := range ids {
			if err := h.inbox.store.releaseCompletedSpawnRoleOf(ctx, id); err != nil {
				return err
			}
		}
	}
	// A withdrawn successor's owner hears the successor's own notice, one info
	// line or none (hk 5491), so the hand-over notice is not sent for it.
	if handover.Outcome != handoverWithdrawn {
		text := fmt.Sprintf("[panewire] handed %s over to %s on %s (%s %s)", action.Job, handover.Job, handover.Reason, handover.Pool, handover.Cause)
		kind := "info"
		notice := ownerNoticeFor(action.Job, "hand_over", false)
		if handover.Outcome == handoverFailed {
			kind = "blocked"
			notice = nil
			text = failedHandoverText(action)
		}
		eventID := handoverNoticeID(action)
		owned, err := h.inbox.store.poolNoticeOwned(ctx, action.Data.Owner, eventID)
		if err != nil {
			return err
		}
		if !owned {
			result := h.relayLaneEventContext(ctx, hubJobEventPayload{EventID: eventID, JobID: laneEventTransportID(action.Data.Owner, eventID), OwnerLane: action.Data.Owner, NotifyType: kind, Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1, Notice: notice}, nil)
			if result.ID == 0 || result.PersistFailed {
				return errors.New("owner notice unavailable")
			}
		}
	}
	h.logger.Info("pool hand-over finished", "job", action.Job, "successor", handover.Job, "outcome", handover.Outcome, "action", action.ID)
	action.Phase = poolActionDone
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return err
	}
	h.poolActionObserved.Delete(action.ID)
	h.loopNoteDone(loopPoolActions, action.ID)
	return nil
}

// The causes a queued successor is withdrawn for (hk 5491). They are the
// suffix of its outcome reason, handover_withdrawn: <cause>.
const (
	handoverCauseTerminal = "task_terminal"
	handoverCauseRebound  = "task_rebound"
	handoverCauseClosed   = "successor_closed"
)

// hkTaskTerminalState is an hk task state that needs no more work (hk 5491).
func hkTaskTerminalState(state string) bool {
	return state == "merged" || state == "completed" || state == "canceled"
}

// withdrawQueuedHandover withdraws the successor task while it is still queued
// (accepted, unbound) and its job no longer needs it, and ends the hand-over
// row withdrawn with the cause (hk 5491). It reports false when the successor
// is still wanted or the withdrawal did not apply; the next pass reads again.
func (h *HubServer) withdrawQueuedHandover(ctx context.Context, action poolAction, task hubSpawnTask) (bool, error) {
	cause, err := h.handoverWithdrawCause(ctx, action)
	if err != nil || cause == "" {
		return false, err
	}
	changed, err := h.withdrawHandoverSuccessor(ctx, task, cause)
	if err != nil || !changed {
		return false, err
	}
	handover := action.Data.Handover
	handover.Outcome, handover.Reason = handoverWithdrawn, cause
	if err := h.inbox.store.savePoolAction(ctx, action, h.now().UTC()); err != nil {
		return false, err
	}
	return true, nil
}

// withdrawHandoverSuccessor ends the queued successor task through the unbound
// withdrawal path (releaseUnboundSpawn, the requester's withdrawal's release).
// It takes only an accepted request that no host holds a claim on.
func (h *HubServer) withdrawHandoverSuccessor(ctx context.Context, task hubSpawnTask, cause string) (bool, error) {
	if task.Node != nil || task.Status != "accepted" || spawnHoldsClaim(task) {
		return false, nil
	}
	_, changed, err := h.releaseUnboundSpawn(ctx, task, spawnHandoverWithdrawEnd, cause)
	if changed {
		h.logger.Info("pool hand-over successor withdrawn", "request_id", task.Request.RequestID, "job", task.Job, "owner", task.Owner, "reason", cause)
	}
	return changed, err
}

// handoverWithdrawCause names why a queued successor's job no longer needs it,
// or returns "" while it is still wanted (hk 5491). The successor waits while the
// task names the old job or the successor itself. A task read that fails leaves
// it unbound and unterminal, so it waits too: only a read that proves the cause
// withdraws it.
func (h *HubServer) handoverWithdrawCause(ctx context.Context, action poolAction) (string, error) {
	handover := action.Data.Handover
	in := h.readHandoverInputs(ctx, handover.Task)
	if hkTaskTerminalState(in.state) {
		return handoverCauseTerminal, nil
	}
	if in.bound != "" && in.bound != action.Job && in.bound != handover.Job {
		return handoverCauseRebound, nil
	}
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return "", err
	}
	readCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, handover.Job)
	cancel()
	if err != nil {
		return "", err
	}
	if state, _ := record["state"].(string); exists && hkTerminalState(state) {
		return handoverCauseClosed, nil
	}
	return "", nil
}

// handoverEndReason is the old record's pinned end_reason
// (TestQuotaStopEndReasonFormatIsPinned).
func handoverEndReason(record map[string]any, exhaustion poolExhaustion, newJob string) string {
	pool, _ := record["pool"].(string)
	if !spawnargs.ValuePattern.MatchString(pool) {
		pool = exhaustion.Pool
	}
	key := "replaced_by"
	if exhaustion.Cause == poolCauseQuotaStop {
		// An announced implementer stop uses the pointer its requester
		// contract reads (hk 5780).
		key = "handed_over_to"
	}
	return fleet.QuotaStopEndReason(pool, time.Time{}, key, newJob)
}

// handoverBeforeClose runs under the job's pool-action lock before the first
// close. The node repeats the worktree check inside the guarded close itself.
func (h *HubServer) handoverBeforeClose(ctx context.Context, action *poolAction) (bool, error) {
	if h.spawnGrantDrain || h.spawnRollbackDrain || h.inbox.store.spawnFrozen {
		return false, errors.New("hand-over held while spawn rows drain")
	}
	handover := action.Data.Handover
	if handover == nil || handover.Successor.Repository.Checkout == nil {
		return false, errors.New("hand-over successor unavailable")
	}
	withdraw := func(reason string) (bool, error) {
		handover.Reason = reason
		h.logger.Info("pool hand-over withdrawn before the close", "job", action.Job, "action", action.ID, "reason", reason)
		return false, h.inbox.store.savePoolAction(ctx, *action, h.now().UTC())
	}
	exhaustion := handover.exhaustion()
	if h.poolEventGone(exhaustion, h.now()) || exhaustion.poolWide() && !h.poolSweep.held(exhaustion.key()) {
		return withdraw("recovered")
	}
	if exhaustion.Cause == poolCauseRetired {
		// A catalog row may become live between the periodic trigger passes.
		// Read it now; a missing or unavailable catalog cannot prove the
		// pool is still retired.
		rows, err := h.poolCatalogRows(ctx)
		if err != nil {
			return false, errors.New("retired pool catalog unavailable")
		}
		found, live := catalogPool(rows, exhaustion.Pool)
		if !found {
			return false, errors.New("retired pool absent from catalog")
		}
		if live {
			return withdraw("recovered")
		}
	}
	if in := h.readHandoverInputs(ctx, handover.Task); in.unreadable {
		// A failed read says nothing about the binding: the row stays pending
		// (hk 5780 review); only a confirmed change withdraws it.
		return false, errors.New("task binding unreadable")
	} else if in.bound != action.Job {
		return withdraw("task_rebound")
	}
	// A job that has ended (its watcher wrote it lost after the grace) needs no
	// close, whatever its pane now shows: a plain shell left in the pane has no
	// closable status, and waiting on one would hold the task role for ever.
	// Read before any wait on the pane (hk 5780 review).
	app, err := h.newSpawnApp(io.Discard, io.Discard)
	if err != nil {
		return false, err
	}
	readCtx, cancelRead := context.WithTimeout(ctx, 5*time.Second)
	record, exists, err := app.ExistingJob(readCtx, action.Job)
	cancelRead()
	if err != nil {
		return false, err
	}
	if state, _ := record["state"].(string); exists && hkTerminalState(state) {
		return withdraw("job_ended")
	}
	probe := h.probeHeldPane(ctx, action.Node, action.Data.Pane, action.Data.Label)
	switch {
	case probe.state == heldPaneAbsent || probe.state == heldPanePresent && (probe.row.PaneID != action.Data.Pane || probe.row.Cwd != handover.Cwd):
		return withdraw("pane_changed")
	case probe.state != heldPanePresent:
		return false, errors.New("pane unavailable")
	case handover.Pool == "devin" && handover.Cause == poolCauseFreeLimit && handover.StopSeq == nil && probe.row.AgentStatus == "blocked":
		// A quota-reading sweep cannot fence a close to this dialog. Waiting
		// for a blocked pane to idle can hold the action for the entire stop.
		return withdraw("pane_blocked")
	case !quotaPaneStopped(probe.row.AgentStatus, handover.StopSeq != nil):
		// A pane blocked on the limit dialog is the stop itself, and is closed
		// only for a stop with its sequence: the node's close is fenced to it.
		return false, hubPrintableDiagnostic{msg: "hand-over held until the pane is idle"}
	}
	return true, nil
}
