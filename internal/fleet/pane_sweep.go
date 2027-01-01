package fleet

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"maps"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/durable"
	"github.com/mgh3326/panewire/internal/herdrpanes"
)

// The node's task pane sweep (docs/pane-sweep.md) closes the pane of a job
// that ended: a reviewer or consult on its terminal record, an implementer
// when its task ends or the job is handed over. A pane is the job's own when
// its pane and harness session match the receipt or the sweep proves a
// continued session (pane_sweep_continued.go) (operator decisions 265, 266,
// 268, hk 4693).

// PaneScreenFile is the job-directory file a swept pane's last screen is also
// kept in when hk can store it only as a cut tail; the explicit pane.capture
// node command writes it too.
const PaneScreenFile = "pane-screen.txt"

// DefaultPaneSweepGrace is how long a pane must have stayed not working.
const DefaultPaneSweepGrace = 10 * time.Minute

// paneSweepOwnerAge is the deadline from a job's recorded end to its pane's
// close: the node that created the pane closes it within the hour whatever
// the pane shows (decision 266). A --keep pane gets a day instead (decision
// 268, paneSweepKeepAge).
const paneSweepOwnerAge = time.Hour

// paneSweepKeepAge is how long a --keep pane stays after its job ended.
const paneSweepKeepAge = 24 * time.Hour

// paneSweepNoPRAge is how long after its newest completion a completed author
// with no PR keeps its pane while its task stays open (pane_sweep_no_pr.go):
// the same hour as any other ended job (operator decision 659).
const paneSweepNoPRAge = paneSweepOwnerAge

// paneSweepStaleAge is how old a job's end must be for its still-open, not
// working pane to count as stale: the count each node reports to the hub, whose
// alarm means the host is collecting finished panes (hk 4904). A day is well
// past every close deadline the sweep has (an hour, a kept pane's day), so a
// stale pane is always one the sweep failed to close.
const paneSweepStaleAge = 24 * time.Hour

// TaskStatus is what the sweep reads of one hk task: its state, category and
// title. The title carries the task's "(grade X, Tn)" marker, which the
// automatic outcome records.
type TaskStatus struct{ State, Category, Title, JobID string }

// TaskStateReader answers the status of one hk task.
type TaskStateReader func(ctx context.Context, task string) (TaskStatus, error)

// NewTaskStateReader reads GET /v1/tasks/<id> with an explicit handoffkeep
// endpoint and credential, as NewJobStore does for job records.
func NewTaskStateReader(baseURL, token, cfID, cfSecret string) (TaskStateReader, error) {
	client, err := newNodeHKClient(baseURL, token, cfID, cfSecret)
	if err != nil {
		return nil, err
	}
	return taskStateReader(client), nil
}

// TaskStatus reads one hk task through the App's handoffkeep client, the one
// ExistingJob reads job records with. A nil TaskState is built on first use.
func (a *App) TaskStatus(ctx context.Context, task string) (TaskStatus, error) {
	if a.TaskState == nil {
		client, err := a.quotaClient()
		if err != nil {
			return TaskStatus{}, err
		}
		a.TaskState = taskStateReader(client)
	}
	return a.TaskState(ctx, task)
}

func taskStateReader(client *hkQuota) TaskStateReader {
	return func(ctx context.Context, task string) (TaskStatus, error) {
		id, err := strconv.ParseInt(task, 10, 64)
		if err != nil || id <= 0 {
			return TaskStatus{}, errors.New("task id is not numeric")
		}
		var record struct {
			ID       int64           `json:"id"`
			State    string          `json:"state"`
			Category string          `json:"category"`
			Title    string          `json:"title"`
			Refs     json.RawMessage `json:"refs"`
		}
		if err := client.get(ctx, "/v1/tasks/"+url.PathEscape(task), &record); err != nil {
			return TaskStatus{}, err
		}
		if record.ID != id || record.State == "" {
			return TaskStatus{}, errors.New("task record is invalid")
		}
		var refs struct {
			JobID string `json:"job_id"`
		}
		if len(record.Refs) > 0 {
			if err := json.Unmarshal(record.Refs, &refs); err != nil {
				return TaskStatus{}, errors.New("task refs are invalid")
			}
		}
		return TaskStatus{State: record.State, Category: record.Category, Title: record.Title, JobID: refs.JobID}, nil
	}
}

// PRChange is one PR handoffkeep links to a task: its number, its state and
// the commit it heads.
type PRChange struct {
	Number   int
	State    string
	Head     string
	Repo     string
	OpenedAt string
	MergedAt string
}

// PRReader lists the PRs handoffkeep links to one task. It is what keeps a
// task-derived close from closing a pane whose worktree is on an open PR.
type PRReader func(ctx context.Context, task string) ([]PRChange, error)

// NewPRReader reads GET /v1/changes?task=<id> with an explicit handoffkeep
// endpoint and credential, as NewTaskStateReader does for the task itself.
// That is the source pr status already reads (docs/pr-status.md): a change
// carries the PR's state and head, so no GitHub request is spent.
func NewPRReader(baseURL, token, cfID, cfSecret string) (PRReader, error) {
	client, err := newNodeHKClient(baseURL, token, cfID, cfSecret)
	if err != nil {
		return nil, err
	}
	return prReader(client), nil
}

// PRs lists the PRs hk links to a task through the App's handoffkeep client,
// as TaskStatus reads the task. A nil PR is built on first use; a client that
// cannot be built is an error for this read and is tried again on the next.
func (a *App) PRs(ctx context.Context, task string) ([]PRChange, error) {
	if a.PR == nil {
		client, err := a.quotaClient()
		if err != nil {
			return nil, err
		}
		a.PR = prReader(client)
	}
	return a.PR(ctx, task)
}

func prReader(client *hkQuota) PRReader {
	return func(ctx context.Context, task string) ([]PRChange, error) {
		id, err := strconv.ParseInt(task, 10, 64)
		if err != nil || id <= 0 {
			return nil, errors.New("task id is not numeric")
		}
		var list struct {
			Changes []struct {
				PRNumber int    `json:"pr_number"`
				State    string `json:"state"`
				HeadSHA  string `json:"head_sha"`
				Repo     string `json:"repo"`
				OpenedAt string `json:"opened_at"`
				MergedAt string `json:"merged_at"`
			} `json:"changes"`
		}
		if err := client.get(ctx, "/v1/changes?task="+url.PathEscape(task), &list); err != nil {
			return nil, err
		}
		changes := make([]PRChange, 0, len(list.Changes))
		for _, change := range list.Changes {
			if change.PRNumber <= 0 {
				continue
			}
			changes = append(changes, PRChange{Number: change.PRNumber, State: change.State, Head: change.HeadSHA,
				Repo: change.Repo, OpenedAt: change.OpenedAt, MergedAt: change.MergedAt})
		}
		return changes, nil
	}
}

// The hk task categories that end a job. A state such as deployed or merged
// belongs to one of them, so the sweep follows the category and does not need
// to know every state name.
const (
	taskCategoryCompleted = "completed"
	taskCategoryCanceled  = "canceled"
)

// taskEndedStates are the hk task states that end a task when the record
// carries no category.
var taskEndedStates = []string{"merged", "deployed", "done", "dropped", "canceled", "completed", "duplicate"}

// Ended reports whether nobody works the task any more: hk's completed or
// canceled category (merged, deployed, dropped, canceled), or, for a record
// without a category, one of taskEndedStates.
func (t TaskStatus) Ended() bool {
	switch t.Category {
	case taskCategoryCompleted, taskCategoryCanceled:
		return true
	case "":
		return slices.Contains(taskEndedStates, t.State)
	}
	return false
}

// paneSweepStateFallback is the hk job state a sweep writes for each task
// state that makes a pane eligible when the task record carries no category.
var paneSweepStateFallback = map[string]string{"merged": "completed", "done": "completed", "dropped": "lost"}

// paneSweepEnd says why a pane is swept and what the sweep then writes and
// removes.
type paneSweepEnd struct {
	state     string // the hk job state to write: completed or lost
	reason    string // the job.reaped reason
	taskState string // the hk task state read, "" when none was read
	// merged: the task completed, so its work landed (the worktree is removed
	// only clean and merged). discard: the end is not a merge — the task was
	// canceled, or the job was closed abandoned or superseded — so the
	// worktree is saved and removed whatever its state.
	merged, discard bool
	// byJob: no task ended; the job's own closing record is the only reason,
	// and a revived job cancels the close.
	byJob bool
	// due: the pass closes the pane because its close deadline passed, not
	// on an idle pane's early close.
	due bool
	// prChecked: the open-PR check ran over the task's change list and found
	// nothing to keep the pane (paneSweepPRCheck), so a completed author's close
	// notice may say that no open PR matched (hk 7510).
	prChecked   bool
	taskRebound bool
	// boundTo is the job that holds the task of a live or lost implementer
	// closed as taken over (pane_sweep_taken_over.go).
	boundTo string
	// noPR: a completed author bound to its live task, closed because it
	// proved to have no PR (pane_sweep_no_pr.go).
	noPR bool
	// noPRAge is how long before the pass that closed it such an author's job
	// ended.
	noPRAge time.Duration
	// keepWorktree: the reap leaves the worktree and its hand-over refs alone
	// (pane_sweep_failed_spawn.go).
	keepWorktree bool
	// awaitHK: the reap waits until hk has the job's end
	// (finishLeftoverShell).
	awaitHK bool
	// endRecorded: the ledger already holds the job's end, so the reap writes
	// no second one (pane_sweep_failed_spawn.go).
	endRecorded bool
	// A silent close (pane_sweep_silent.go): the activity it was judged on,
	// the kind of the newest event then, and where the screen was saved.
	silentActivity time.Time
	silentKind     string
	// Evidence for the notice must survive the sweep's own final job.lost.
	screenAt, lossReason string
	// endAt is when the end took effect, as the pass dates it for an ordinary
	// close; leftoverShell marks the close of a bare shell the job's agent left
	// (pane_sweep_leftover_shell.go).
	endAt time.Time
	// shellPR reads why a leftover shell of this end must stay for an open PR
	// its own rules did not check; nil when there is nothing more to read.
	shellPR       func() string
	leftoverShell bool
}

const paneSweepEndIntentKind = "job.pane_sweep_end_intent"

func (a *App) recordPaneSweepEndIntent(ctx context.Context, j Job, end paneSweepEnd) error {
	attempt := viewLedger(j.Events).Attempt
	for i := len(j.Events) - 1; i >= 0; i-- {
		ev := j.Events[i]
		if ev.Kind != paneSweepEndIntentKind || str(ev.Payload, "attempt") != attempt || payloadBool(ev.Payload, "pane_gone") {
			continue
		}
		if paneSweepEndMatches(ev.Payload, end) {
			return nil
		}
		break
	}
	payload := map[string]any{
		"attempt": attempt, "owner_epoch": j.OwnerEpoch, "state": end.state,
		"reason": end.reason, "task_state": end.taskState, "merged": end.merged,
		"discard": end.discard, "by_job": end.byJob, "due": end.due,
		"pr_checked": end.prChecked, "task_rebound": end.taskRebound, "bound_to": end.boundTo,
	}
	if end.reason == paneSweepSilentReason {
		payload["activity_at"] = end.silentActivity.Format(time.RFC3339Nano)
		payload["last_kind"] = end.silentKind
	}
	if end.reason == paneSweepSilentReason || end.reason == "job_lost" {
		payload["screen_at"] = end.screenAt
	}
	if end.lossReason != "" {
		payload["loss_reason"] = end.lossReason
	}
	if end.leftoverShell {
		payload["leftover_shell"] = true
	}
	return a.event(ctx, j.ID, paneSweepEndIntentKind, payload)
}

// recordPaneSweepPaneGone puts on record that this attempt's pane is closed or
// verified gone, so a reap that has to wait does not depend on herdr leaving
// the pane id free. The record carries no end: paneSweepEndIntent skips it.
func (a *App) recordPaneSweepPaneGone(ctx context.Context, j Job) error {
	if paneSweepPaneGone(j) {
		return nil
	}
	return a.event(ctx, j.ID, paneSweepEndIntentKind, map[string]any{
		"attempt": viewLedger(j.Events).Attempt, "pane_gone": true,
	})
}

// paneSweepPaneGone reads that record, whoever owns the job by now.
func paneSweepPaneGone(j Job) bool {
	attempt := viewLedger(j.Events).Attempt
	return slices.ContainsFunc(j.Events, func(ev Event) bool {
		return ev.Kind == paneSweepEndIntentKind && str(ev.Payload, "attempt") == attempt && payloadBool(ev.Payload, "pane_gone")
	})
}

// cancelPaneSweepEndIntent withdraws the attempt's end intent: the close it
// was written for did not happen, so a pane found gone later is not that close.
func (a *App) cancelPaneSweepEndIntent(ctx context.Context, j Job) {
	err := a.event(context.WithoutCancel(ctx), j.ID, paneSweepEndIntentKind, map[string]any{
		"attempt": viewLedger(j.Events).Attempt, "owner_epoch": j.OwnerEpoch, "cancelled": true,
	})
	if err != nil {
		a.warn("pane sweep end intent not withdrawn for job %s: %v", j.ID, err)
	}
}

func paneSweepEndMatches(payload map[string]any, end paneSweepEnd) bool {
	return str(payload, "state") == end.state && str(payload, "reason") == end.reason &&
		str(payload, "task_state") == end.taskState && payloadBool(payload, "merged") == end.merged &&
		payloadBool(payload, "discard") == end.discard && payloadBool(payload, "by_job") == end.byJob &&
		payloadBool(payload, "due") == end.due && payloadBool(payload, "pr_checked") == end.prChecked &&
		payloadBool(payload, "task_rebound") == end.taskRebound && str(payload, "bound_to") == end.boundTo &&
		payloadBool(payload, "leftover_shell") == end.leftoverShell &&
		str(payload, "screen_at") == end.screenAt && str(payload, "loss_reason") == end.lossReason &&
		(end.reason != paneSweepSilentReason || str(payload, "activity_at") == end.silentActivity.Format(time.RFC3339Nano))
}

func payloadBool(payload map[string]any, key string) bool {
	value, _ := payload[key].(bool)
	return value
}

func paneSweepEndIntent(j Job) (paneSweepEnd, bool) {
	attempt := viewLedger(j.Events).Attempt
	for i := len(j.Events) - 1; i >= 0; i-- {
		ev := j.Events[i]
		if ev.Kind != paneSweepEndIntentKind || str(ev.Payload, "attempt") != attempt {
			continue
		}
		epoch, _ := number(ev.Payload, "owner_epoch")
		if uint64(epoch) != j.OwnerEpoch {
			continue
		}
		if payloadBool(ev.Payload, "cancelled") {
			break
		}
		state, reason := str(ev.Payload, "state"), str(ev.Payload, "reason")
		if (state != "completed" && state != "lost") || reason == "" {
			continue
		}
		end := paneSweepEnd{
			state: state, reason: reason, taskState: str(ev.Payload, "task_state"),
			merged: payloadBool(ev.Payload, "merged"), discard: payloadBool(ev.Payload, "discard"),
			byJob: payloadBool(ev.Payload, "by_job"), due: payloadBool(ev.Payload, "due"),
			prChecked: payloadBool(ev.Payload, "pr_checked"), taskRebound: payloadBool(ev.Payload, "task_rebound"),
			boundTo:       str(ev.Payload, "bound_to"),
			leftoverShell: payloadBool(ev.Payload, "leftover_shell"),
		}
		// A leftover shell's close adds no end to the one the job has.
		end.endRecorded = end.leftoverShell
		if reason == paneSweepSilentReason {
			activity, _ := time.Parse(time.RFC3339Nano, str(ev.Payload, "activity_at"))
			silent := paneSweepSilentEnd(end.taskState, paneSweepSilence{activity: activity, lastKind: str(ev.Payload, "last_kind")})
			silent.screenAt = str(ev.Payload, "screen_at")
			return silent, true
		}
		if reason == "job_lost" {
			end.screenAt = str(ev.Payload, "screen_at")
			end.lossReason = str(ev.Payload, "loss_reason")
		}
		return end, true
	}
	return paneSweepEnd{}, false
}

// paneSweepTaskEnd judges a task by its category; the explicit state names
// decide only when the category is absent.
func paneSweepTaskEnd(t TaskStatus) (paneSweepEnd, bool) {
	end := paneSweepEnd{taskState: t.State, reason: "task_" + t.State}
	switch t.Category {
	case taskCategoryCompleted:
		end.state, end.merged = "completed", true
	case taskCategoryCanceled:
		end.state, end.discard = "lost", true
	case "":
		state, ok := paneSweepStateFallback[t.State]
		if !ok {
			return end, false
		}
		end.state, end.merged, end.discard = state, state == "completed", state == "lost"
	default:
		return end, false
	}
	return end, true
}

// foldSpawnRole folds the names older receipts used into the spawn role: a
// worker or tester is an implementer, a counsel a consult. The default limit
// and the pane sweep both read the folded name.
func foldSpawnRole(role string) string {
	switch role {
	case "worker", "tester":
		return "implementer"
	case "counsel":
		return "consult"
	}
	return role
}

// paneSweepRole is the job's spawn role with the names older receipts used
// folded in (foldSpawnRole).
func paneSweepRole(j Job) string {
	return foldSpawnRole(j.QuotaRole())
}

// paneSweepTaskRole reports that the job's pane is judged by its hk task and
// its open PRs: an implementer. Any other role's pane is judged by the
// job's own end alone. The role is the spawn role when the job has one, since
// the claim records only implementer or builder (arbiter/jobs.go).
func paneSweepTaskRole(j Job) bool {
	return paneSweepRole(j) == "implementer"
}

// paneSweepClosed reports that the job's latest record ended it for the pane
// close (decision 266): a reviewer or consult ends on any terminal record —
// completed, revoked, handed off, or lost, including a quota stop the hub
// hands to a replacement pane — while an implementer ends on a terminal
// record other than a plain loss: its job.lost ends the pane only when it
// announces a quota hand-over or the sweep already recorded its final loss.
// A job.joined is not an end: the hub or another lane owns it.
func paneSweepClosed(j Job) bool {
	if !j.Terminal || j.Ended == "job.joined" {
		return false
	}
	if paneSweepTaskRole(j) && j.Ended == "job.lost" {
		_, quota := announcedQuotaStop(j)
		return quota || paneSweepFinalLossRecorded(j, paneSweepFinalLossReason)
	}
	return true
}

// paneSweepNonClosingLoss is an implementer's terminal job.lost that does not
// close a live pane: no quota hand-over or final loss yet. A record-settled
// loss stays nonclosing until job.completed exists; once both herdr listings
// prove the pane itself is gone, the loss is still the end the pane-gone
// settlement acts on.
func paneSweepNonClosingLoss(j Job) bool {
	return j.Terminal && paneSweepTaskRole(j) && j.Ended == "job.lost" && !paneSweepClosed(j)
}

const paneSweepFinalLossReason = "pane_gone_after_loss"

// paneSweepFinalLossRecorded also recognizes legacy final losses recorded
// during this attempt without an ownership epoch. That is local evidence
// against writing a duplicate, independent of the relay's wire epoch.
func paneSweepFinalLossRecorded(j Job, reason string) bool {
	attemptSeq := ledgerSeq(viewLedger(j.Events).Attempt)
	return slices.ContainsFunc(j.Events, func(ev Event) bool {
		if ev.Kind != "job.lost" || !payloadBool(ev.Payload, "final") ||
			(reason != "" && str(ev.Payload, "reason") != reason) {
			return false
		}
		epoch := ev.Epoch
		if epoch == 0 {
			payloadEpoch, _ := number(ev.Payload, "owner_epoch")
			epoch = uint64(payloadEpoch)
		}
		if epoch != 0 && epoch != j.OwnerEpoch {
			return false
		}
		if attemptSeq >= 0 {
			return ledgerSeq(ev.name) > attemptSeq
		}
		return epoch != 0 || j.OwnerEpoch == 1
	})
}

// paneSweepAwaitsPR reports that the job's own record completed it: the
// implementer's job.completed (READY), with no other outcome. Such an implementer stays
// its PR's author until the PR merges or its owner releases it (the wake
// method), so its pane can wait on its task binding or open PR. A job.revoked of
// any outcome (panewire job close: abandoned, superseded, or released as
// completed) is the owner giving the job up or releasing it, and is swept
// whatever its PRs say (hk 3383). A reviewer or a consult never
// authors the PR it looked at.
func paneSweepAwaitsPR(j Job) bool {
	if !paneSweepClosed(j) || j.Ended != "job.completed" || (j.Outcome != "" && j.Outcome != "completed") {
		return false
	}
	switch firstNonempty(j.SpawnRole, j.Role) {
	case "reviewer", "consult":
		return false
	}
	return !strings.HasPrefix(j.Label, "mwr-")
}

// paneSweepReplacedBy is the successor a job.replaced event names for a job
// whose work a successor took over (spawn.go recordReplaced), "" when the job
// dir holds no such event. The name is the successor's job id.
func paneSweepReplacedBy(j Job) string {
	for _, ev := range j.Events {
		if ev.Kind == "job.replaced" {
			if by := str(ev.Payload, "replaced_by"); by != "" {
				return by
			}
		}
	}
	return ""
}

// paneSweepReplaced reports that a non-keep job counts as ended because a
// successor replaced it (docs/pane-sweep.md, "Replaced jobs"): the successor
// owns the task and the PR, so the job's own pane, its PR and its state never
// keep it. --keep jobs keep their own rule (hk 5295).
func paneSweepReplaced(j Job) bool { return !j.Keep && paneSweepReplacedBy(j) != "" }

// paneSweepWaitsOnPR reports that an open PR from the job's worktree keeps its
// pane: a task-derived end, or a completed author. A replaced job never waits:
// the PR is its successor's.
func paneSweepWaitsOnPR(j Job) bool {
	return !paneSweepReplaced(j) && (!paneSweepClosed(j) || paneSweepAwaitsPR(j))
}

// paneSweepJobEnd is the end a closed job gives when its task has not ended.
func paneSweepJobEnd(j Job, taskState string) paneSweepEnd {
	end := paneSweepEnd{state: "lost", taskState: taskState, byJob: true}
	switch {
	case j.Outcome != "":
		end.reason = "job_" + j.Outcome
	case j.Ended == "job.completed":
		end.reason = "job_completed"
	case j.Ended == "job.lost":
		end.reason = "job_lost"
		end.lossReason = paneSweepLostReason(j)
	case j.Ended == "job.handed_off":
		end.reason = "job_handed_off"
	default:
		end.reason = "job_revoked"
	}
	if paneSweepReplaced(j) {
		end.reason = "job_replaced"
	}
	if j.Ended == "job.completed" || j.Outcome == "completed" {
		end.state = "completed"
	}
	end.discard = j.Outcome == "abandoned" || j.Outcome == "superseded"
	return end
}

// paneSweepIdleStatus is the herdr agent status of a pane that is not working
// and is not stopped at a prompt. A blocked worker may be waiting on an ESC
// answer, so unlike a reviewer it is never swept (see nodePaneClosableStatus).
var paneSweepIdleStatus = []string{"idle", "done"}

// TaskPaneSweeper holds what the sweep must remember between passes: the first
// time each pane was seen not working. That time is the sweeper's own, so the
// grace counts real idle time, not time since the job spawned.
type TaskPaneSweeper struct {
	Grace     time.Duration
	TaskState TaskStateReader
	// PR lists the PRs hk links to a task, so a task-derived end waits while
	// the job's worktree is on an open PR (hk 3401). A nil reader leaves that
	// state unknown, and an unknown state keeps a worktree's pane.
	PR PRReader
	// WorkRoot is the node's own work root: the clone it prepares job
	// worktrees from. Empty keeps every worktree, since nothing then proves
	// one was the node's (sweep_worktree.go).
	WorkRoot string
	// orphanPatches is where the checkout sweep saves the patch of a checkout
	// whose job directory is gone (sweep_checkout.go). Empty, the patch goes
	// only into the job directory.
	orphanPatches string
	// Info receives one line per closed pane, one per kept candidate and one per
	// duplicated workspace label. It gets ids, labels and states only, never
	// screen text.
	Info func(message string, attrs ...any)
	// Exclusive, when set, is called before each close and the function it
	// returns after it, so a close never interleaves with another acting node
	// command (node_command.go nodeCommandMu).
	Exclusive func() (release func())
	// BeforeFailedSpawnLoss runs right before a failed spawn's final job.lost is
	// appended; tests only (pane_sweep_failed_spawn.go).
	BeforeFailedSpawnLoss func()
	// EndedOpen receives this pass's count of ended-job panes still open past
	// paneSweepStaleAge, which the node reports to the hub for its alarm (hk
	// 4904). It is called once per measured pass, zero included; a pass that
	// could not read herdr reports nothing.
	EndedOpen func(open int)
	// NoteWorktreeSeen and NoteWorktreeRemoved report the worktree tail's flow
	// to the node's loop ledger (hk 5117): a worktree of an ended job enters
	// when worktreePlan clears it for removal, and exits when the removal
	// succeeds. Both are nil except on the node's own sweeper; the checkout
	// sweep command counts its rows itself.
	NoteWorktreeSeen    func(jobID string)
	NoteWorktreeRemoved func(jobID string)

	// staleOpen is the count the pass is reporting, for its log line.
	staleOpen int

	idleSince map[string]time.Time
	// continuedIdle is the continued-session clock (pane_sweep_continued.go).
	continuedIdle map[string]continuedIdle
	// reviveIdle maps a completed job to its completion time once its pane was
	// seen not working after that completion: the armed state a busy pane needs
	// before the job is revived (completed_revive.go, hk 5799).
	reviveIdle map[string]time.Time
	// endedSince is the first pass each pane's end held: the close deadline of
	// an end the job record does not date (a task-derived end) starts there.
	endedSince map[string]time.Time
	// failures caches the pending outcome files. settledFailures holds the jobs
	// whose outcome is final
	// (outcome_failed.go).
	failures        map[string]deferredFailure
	settledFailures map[string]bool
	// failureSaveBlocked keeps job-directory expiry from deleting the only
	// current ledger after a newer joined PR could not replace its snapshot.
	failureSaveBlocked map[string]bool
	// saveDeferredFailure is a test seam for the durable pending snapshot write.
	saveDeferredFailure func(jobs string, d deferredFailure) error
	// textfileWarned holds the textfile publication failures already warned
	// about, by reason, so a daemon logs each one once
	// (publishPaneMetricTextfile).
	textfileWarned map[string]bool
	// reportNoted holds the republish outcomes already logged, by job, report
	// and reason, so a report that cannot be published yet is one line rather
	// than one per pass (report_republish.go).
	reportNoted map[string]bool
	// reportPins holds each report's pin attempts, so a record hk never answers
	// cannot hold the pass's pin budget ahead of other jobs, and reportPass
	// counts this sweeper's republish passes, the unit that back-off measures in
	// (report_republish.go).
	reportPins map[string]reportPinState
	reportPass int
	// RelayOwed reports whether the node still owes the hub a relay row of a
	// job (hk 3704). The at-end job dir delete reads it, and a nil reader
	// means no at-end delete. The node's own sweeper sets it.
	RelayOwed func(ctx context.Context, job string) (bool, error)
	// PaneDelivered is the newest prompt or relayed order the node's delivery
	// journals show reaching pane; ok is false when they hold none. The
	// consult report rule reads it (pane_sweep_consult_report.go), and a nil
	// reader means that rule completes nothing. The node's own sweeper sets it.
	PaneDelivered func(ctx context.Context, pane string) (at time.Time, ok bool, err error)
	// PaneHold keeps the node from starting a delivery into pane until release
	// runs, so none starts between a takeover's last delivery read and its
	// close. ok is false while one is being typed. Nil where nothing types
	// into panes on its own.
	PaneHold func(pane string) (release func(), ok bool)
	// endedDirs holds the jobs whose at-end dir delete is still owed, by job
	// id, with the time the end was recorded (job_dir_end.go).
	endedDirs map[string]time.Time
	// paneKept is why the newest pass kept each candidate's pane, by job id,
	// and staleUntold is when a job's stale-pane notice was last tried without
	// being recorded (pane_stale_told.go).
	paneKept map[string]string
	// paneLost is, by job id, the reason of the job.lost of an implementer the
	// newest pass left open because its task still names it.
	paneLost    map[string]string
	staleUntold map[string]time.Time
	// longRunTried is when a job's long-run notice was last tried without
	// being recorded, longRunWarned when its unreadable checkout was last
	// warned of, and longRunBadSetting the invalid setting already warned of
	// (long_run_notice.go). Only TellLongRuns touches them.
	longRunTried      map[string]time.Time
	longRunWarned     map[string]time.Time
	longRunBadSetting string
}

func (s *TaskPaneSweeper) info(message string, attrs ...any) {
	if s.Info != nil {
		s.Info(message, attrs...)
	}
}

// paneSweepKey names one pane of one job, so a job that is respawned into a new
// pane starts its idle time again.
func paneSweepKey(j Job) string { return j.ID + "\x00" + j.Pane }

// paneSweepCandidate admits a job whose pane the sweep may close: a pane a
// job.spawned names, and either an implementer (judged by its task), a job of
// any other role but lead that its own record ended, or a job a successor
// replaced. A live job of another role is no candidate, and a lead's pane is
// never the sweep's.
func paneSweepCandidate(j Job) bool {
	return !j.Reaped && !j.Keep && j.Pane != "" && j.Label != "" && paneSweepRole(j) != "lead" &&
		(paneSweepTaskRole(j) || paneSweepClosed(j) || paneSweepReplaced(j))
}

// paneSweepKeepCandidate admits a --keep job: an implementer always, so its
// task can be read and the day counted from the task's end; any other role
// only once its own record ended it at least paneSweepKeepAge ago (decision
// 268). Either way the pane closes a day after its end, and an open PR or a
// live task does not hold it.
func paneSweepKeepCandidate(j Job, now time.Time) bool {
	if !j.Keep || j.Reaped || j.Pane == "" || j.Label == "" ||
		!slices.Contains(spawnRoles, paneSweepRole(j)) {
		return false
	}
	if paneSweepTaskRole(j) {
		return true
	}
	return paneSweepClosed(j) && !j.At.IsZero() && now.Sub(j.At) >= paneSweepKeepAge
}

// paneSweepEndAt is the time the job's end took effect for the close
// deadline: the terminal event's time when the job's own record ended it, else
// the first pass that saw the task-derived end (there is no earlier record of
// it). At alone does not prove a closed job — a reviving claim, spawn or
// reprompt clears it — so a live implementer's task end always dates from the
// sweep's first sighting.
func (s *TaskPaneSweeper) paneSweepEndAt(j Job, now time.Time) time.Time {
	if paneSweepClosed(j) && !j.At.IsZero() {
		return j.At
	}
	key := paneSweepKey(j)
	if s.endedSince == nil {
		s.endedSince = map[string]time.Time{}
	}
	if _, seen := s.endedSince[key]; !seen {
		s.endedSince[key] = now
	}
	return s.endedSince[key]
}

// announcedQuotaStopEventTime is the ledger time of the job's announced quota
// stop. An event without a readable created_at or ts counts as now for the
// idle grace, so only the close deadline ends that pane.
func announcedQuotaStopEventTime(j Job, now time.Time) time.Time {
	events := sequenceGroups(j.Events)
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev.Kind != "job.lost" || str(ev.Payload, "reason") != "quota_stop" || payloadBool(ev.Payload, "final") {
			continue
		}
		for _, raw := range []string{ev.CreatedAt, ev.TS} {
			if at, err := time.Parse(time.RFC3339Nano, raw); err == nil {
				return at
			}
		}
		return now
	}
	return now
}

// paneSweepMatches reports that herdr's row is the job's pane: the job's pane
// id and tab, and its name. A row whose name was lost matches by the job's
// worktree instead, so a nameless row in another worktree is not the job's.
func paneSweepMatches(j Job, ag Agent) bool {
	if ag.Pane != j.Pane || (j.Tab != "" && ag.Tab != j.Tab) {
		return false
	}
	if ag.Name == j.Label {
		return true
	}
	return ag.Name == "" && sweepSamePath(ag.CWD, str(j.Receipt, "cwd"))
}

// paneRowReason is why herdr's rows do not prove j's pane: "pane-gone" when no
// row has the job's pane id, "pane-mismatch" when the row with that id is not
// the job's (paneSweepMatches), and "" when it is.
func paneRowReason(j Job, agents []Agent) string {
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			if !paneSweepMatches(j, ag) {
				return "pane-mismatch"
			}
			return ""
		}
	}
	return "pane-gone"
}

// Pass runs one sweep over the jobs under a.Jobs. A pass that cannot read
// herdr changes nothing; one that cannot read a task keeps that job's pane.
func (s *TaskPaneSweeper) Pass(ctx context.Context, a *App) error {
	_, err := s.pass(ctx, a, paneSweepOwnerAge)
	return err
}

// pass runs one sweep: the panes of ended jobs whose end lay at least
// ownerAge ago close whatever they show; an idle ended pane whose grace ran
// closes early. It returns the panes it closed.
func (s *TaskPaneSweeper) pass(ctx context.Context, a *App, ownerAge time.Duration) ([]SweptPane, error) {
	// Before any early return: a duplicate label refuses spawns whether or not
	// a pane is due.
	s.reportWorkspaceDuplicates(ctx, a)
	s.paneKept, s.paneLost = map[string]string{}, map[string]string{}
	entries, err := os.ReadDir(a.Jobs)
	if errors.Is(err, os.ErrNotExist) {
		clear(s.idleSince)
		clear(s.continuedIdle)
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	s.retryDeferredFailures(ctx, a, entries)
	s.expireEndedJobDirs(ctx, a)
	now := a.Now()
	var candidates, abandoned, all []Job
	var failed []failedSpawn
	unreadable := ""
	for _, entry := range entries {
		if !entry.IsDir() || !validID(entry.Name()) {
			continue
		}
		j, err := a.job(entry.Name())
		if err != nil {
			// A directory with no events/ is not this node's ledger (a
			// submitter's submission.json, a lead's or reviewer's inbox): it
			// does not make the node's jobs unreadable (hk 7498).
			if unreadable == "" && !ledgerlessDir(a, entry.Name()) {
				unreadable = entry.Name()
			}
			continue
		}
		all = append(all, j)
		// A failed spawn first: a reclaimed job can still carry an earlier
		// attempt's pane, which no other rule of the pass may judge it by.
		if f, ok := failedSpawnOf(j); ok {
			failed = append(failed, f)
			continue
		}
		switch {
		case paneSweepAbandoned(j):
			abandoned = append(abandoned, j)
		case paneSweepCandidate(j) || paneSweepKeepCandidate(j, now):
			candidates = append(candidates, j)
		}
	}
	// A completed job whose pane is busy again is revived before any close
	// decision (completed_revive.go, hk 5799): the pass neither closes that
	// pane nor judges the job as ended.
	revived := s.reviveCompletedPanes(ctx, a, all, unreadable)
	s.restartRevivedWatchers(a, all, revived)
	if len(revived) > 0 {
		candidates = withoutRevivedJobs(candidates, revived)
		abandoned = withoutRevivedJobs(abandoned, revived)
	}
	counts := map[string]int{}
	defer s.reportEndedPanes(a, counts)
	if len(candidates) == 0 && len(abandoned) == 0 && len(failed) == 0 {
		clear(s.idleSince)
		clear(s.continuedIdle)
		s.reportStalePanes(0)
		return nil, nil
	}
	agents, err := a.agents(ctx)
	if err != nil {
		// Nothing proved the panes stayed idle through this pass, so the
		// grace starts again once herdr answers.
		clear(s.idleSince)
		clear(s.continuedIdle)
		s.info("task pane sweep kept every pane", "reason", "herdr-unreadable")
		return nil, nil
	}
	// A revival read can see work after the pass began. Date the new
	// idle hour from the successful listing that actually saw idle.
	s.observeContinuedIdle(a.herdrSession(), candidates, agents, a.Now())
	// A consult that left its report and never ran `done` is completed from it
	// (pane_sweep_consult_report.go, hk 10040), before anything is judged.
	// endAbandonedReviews needs no such filter: it writes only over the ledger
	// it was handed, and a pane loss before the settle keeps its end.
	if held := s.completeReportedConsults(ctx, a, all, agents, now); len(held) > 0 {
		candidates = withoutRevivedJobs(candidates, held)
	}
	// The node ends its own reviewer and consult jobs that never ran `done`
	// before their panes are judged (hk 4747). Such a job is not one of this
	// pass's candidates — it is still live until the end above.
	swept := s.endAbandonedReviews(ctx, a, abandoned, agents, now)
	// A spawn that failed after its pane opened has no other ender
	// (pane_sweep_failed_spawn.go, hk 10039).
	swept = append(swept, s.endFailedSpawns(ctx, a, failed, now)...)
	if s.idleSince == nil {
		s.idleSince = map[string]time.Time{}
	}
	live := map[string]bool{}
	for _, j := range candidates {
		key := paneSweepKey(j)
		live[key] = true
		if j.Keep || !s.idle(j, agents) {
			delete(s.idleSince, key)
			continue
		}
		if _, seen := s.idleSince[key]; !seen {
			s.idleSince[key] = now
		}
	}
	for key := range s.idleSince {
		if !live[key] {
			delete(s.idleSince, key)
		}
	}
	for key := range s.continuedIdle {
		if !live[key] {
			delete(s.continuedIdle, key)
		}
	}
	for key := range s.endedSince {
		if !live[key] {
			delete(s.endedSince, key)
		}
	}
	statuses := map[string]paneSweepTaskRead{}
	prs := map[string]paneSweepPRRead{}
	parents := map[string]paneSweepInherited{}
	// A refusal belongs to one job. An older job may still name a pane
	// whose current owner tried and failed to close it.
	excludedJobs := map[string]bool{}
	// settle records what one close attempt did.
	settle := func(j Job, task string, end paneSweepEnd, attempt paneSweepClose) {
		if attempt.reason != "" {
			s.info("task pane kept", "job", j.ID, "task", task, "task_state", end.taskState, "pane", j.Pane, "reason", attempt.reason)
			s.paneKept[j.ID] = attempt.reason
			// An open PR's keep is never counted, also for a leftover shell,
			// which is judged past the deadline. Nor is a reap still owed: its
			// pane is closed.
			uncounted := attempt.reason == "open_pr" || attempt.reason == "reap_unfinished"
			if !uncounted && (end.due || (!j.Keep && paneSweepCounted(attempt.reason))) {
				counts[attempt.reason]++
			}
			// An unowned pane is the close's refusal, not a collection failure:
			// the alarm count leaves it out even when the reason is otherwise
			// diagnostic, and even when only the fresh pre-close listing saw the
			// reassignment (hk 4919).
			if !paneSweepCounted(attempt.reason) || attempt.unowned {
				excludedJobs[paneSweepKey(j)] = true
			}
			return
		}
		attrs := []any{"job", j.ID, "task", task, "task_state", end.taskState, "pane", j.Pane, "reason", attempt.swept.Reason}
		if attempt.leftoverShell {
			attrs = append(attrs, "leftover_shell", true)
		}
		if attempt.continuedSession != "" {
			attrs = append(attrs, "continued_session", attempt.continuedSession, "recorded_session", paneRecordedSession(j))
		}
		s.info("task pane closed", attrs...)
		swept = append(swept, attempt.swept)
	}
	for _, j := range candidates {
		replaced := paneSweepReplaced(j)
		closed := paneSweepClosed(j) || replaced
		lossPaneGone := paneSweepNonClosingLoss(j) && paneOwnershipProof(j, agents) == "pane_unlisted"
		var task string
		var taskErr error
		if paneSweepTaskRole(j) {
			task = j.Task
			if task == "" {
				// A fix author spawned with --parent-job is judged on its parent's
				// task. A task that could not be established (taskErr) keeps a
				// completed author's pane below.
				task, taskErr = s.inheritedTask(ctx, a, j, parents)
			}
		}
		var status TaskStatus
		switch {
		case task == "":
			if !closed && !lossPaneGone {
				s.info("task pane kept", "job", j.ID, "pane", j.Pane, "reason", "no_task")
				s.paneKept[j.ID] = "no_task"
				excludedJobs[paneSweepKey(j)] = true
				continue
			}
		default:
			read, known := statuses[task]
			if !known {
				read = s.readTask(ctx, task)
				statuses[task] = read
			}
			if read.err != nil && !closed && !lossPaneGone {
				s.info("task pane kept", "job", j.ID, "task", task, "pane", j.Pane, "reason", "task_read_failed")
				s.paneKept[j.ID] = "task_read_failed"
				if !j.Keep {
					counts["task_read_failed"]++
				}
				continue
			}
			status, taskErr = read.status, read.err
		}
		// The hk change record is the merged signal panewire already polls:
		// record the job's one outcome from it before deciding the pane. Only
		// a job that joined a PR can own the change, and only such a job pays
		// for the read.
		s.recordMergedOutcomes(ctx, a, j, task, status, prs)
		// A live job that already ended as escalated or lost keeps its failure
		// rep owed until it is final (outcome_failed.go).
		s.observeFailure(ctx, a, j, task)
		// A lost close left unjudged owes its reap, and its pane is gone: unless
		// herdr lists the job's own agent there, whatever holds the id now is
		// another's.
		if paneSweepPaneGone(j) && paneOwnershipProof(j, agents) != "" {
			end, ok := paneSweepEndIntent(j)
			if !ok {
				end = paneSweepJobEnd(j, "")
			}
			gone := SweptPane{Job: j.ID, Pane: j.Pane, Role: paneSweepRole(j), Reason: SweepPaneGone}
			settle(j, task, end, s.finishGonePane(ctx, a, j, task, end, gone))
			continue
		}
		// A task that ended decides the end state; a closed job whose task is
		// still live, or unreadable, ends by its own record.
		end, eligible := paneSweepTaskEnd(status)
		if replaced {
			// The successor owns the task: a replaced job's end is its own
			// record's, so a task that ended never sets its state (hk record).
			eligible = false
		}
		if !eligible {
			// A task that is live again has no end to date: forget the first
			// sighting of an earlier end, so a task that ends again starts a
			// fresh deadline instead of reusing the old one. A replaced job
			// stays ended whatever its task says, so its first sighting stands.
			if !replaced {
				delete(s.endedSince, paneSweepKey(j))
			}
			// A leftover shell's close whose reap is still owed, on a live job
			// its task no longer ends, is finished or withdrawn. A task that
			// cannot be read says neither, so the intent waits. A replaced job
			// stays ended and recovers on the close's own path.
			if intent, ok := paneSweepEndIntent(j); ok && intent.leftoverShell && !closed {
				if taskErr != nil {
					s.info("task pane kept", "job", j.ID, "task", task, "pane", j.Pane, "reason", "task_read_failed")
					s.paneKept[j.ID] = "task_read_failed"
					if !j.Keep {
						counts["task_read_failed"]++
					}
					continue
				}
				if task != "" {
					settle(j, task, intent, s.finishLeftoverShell(ctx, a, j, task, intent))
					continue
				}
			}
			// A silent close whose reap is still owed finishes once the pane is
			// gone. It did not happen only if the job's own agent is still
			// there (paneSweepSilentOwnAgent): another agent may hold a used
			// pane id, so any other row keeps the intent and the worktree hold.
			if intent, ok := paneSweepEndIntent(j); ok && intent.reason == paneSweepSilentReason && paneSweepSilentSubject(j) {
				switch {
				case paneOwnershipProof(j, agents) == "pane_unlisted":
					if task != "" && taskErr == nil {
						gone := SweptPane{Job: j.ID, Pane: j.Pane, Role: paneSweepRole(j), Reason: intent.reason}
						settle(j, task, intent, s.paneUnlisted(ctx, a, j, task, intent, gone, "pane_unlisted"))
						continue
					}
				case paneSweepSilentOwnAgent(j, agents):
					a.cancelPaneSweepEndIntent(ctx, j)
					a.releaseSilentWorktree(j)
				}
			}
			// A live implementer, or a lost one, whose task another job took
			// is over on its own conditions (pane_sweep_taken_over.go).
			if task != "" && taskErr == nil && !replaced {
				// A close whose reap is still owed: the pane is gone by now.
				// A takeover that no longer holds leaves the job to the rules
				// below.
				if intent, ok := paneSweepEndIntent(j); ok && intent.reason == paneSweepTaskRebound &&
					paneSweepTakenOverSubject(j) && paneOwnershipProof(j, agents) == "pane_unlisted" {
					holder, kept := s.paneSweepTakeoverHolder(ctx, a, j, task)
					if kept != "" {
						settle(j, task, intent, paneSweepKept(kept))
						continue
					}
					if holder != "" {
						settle(j, task, intent, s.finishTakenOver(ctx, a, j, task, intent))
						continue
					}
				}
				holder, kept := s.paneSweepTakenOver(ctx, a, j, status, agents, now)
				if kept != "" {
					s.info("task pane kept", "job", j.ID, "task", task, "task_state", status.State, "pane", j.Pane, "reason", kept)
					s.paneKept[j.ID] = kept
					excludedJobs[paneSweepKey(j)] = true
					continue
				}
				if holder != "" {
					end = paneSweepTakenOverEnd(status.State, holder)
					settle(j, task, end, s.closePane(ctx, a, j, task, end, agents, now))
					continue
				}
			}
			if paneSweepNonClosingLoss(j) && task != "" && taskErr == nil && status.JobID == j.ID {
				s.paneLost[j.ID] = firstNonempty(paneSweepLostReason(j), "no reason recorded")
			}
			// A live implementer, or a lost one, that its open task still names
			// is closed once it has been silent for two days
			// (pane_sweep_silent.go).
			if task != "" && taskErr == nil && paneSweepSilentSubject(j) && paneSweepSilentTask(j, status) {
				if silence, due := s.paneSweepSilentDue(ctx, j, now); due && s.paneSweepSilentPaneLeft(a, j, agents, now, false) {
					if reason := s.paneSweepSilentPR(ctx, j, task, prs); reason != "" {
						s.info("task pane kept", "job", j.ID, "task", task, "task_state", status.State, "pane", j.Pane, "reason", reason)
						s.paneKept[j.ID] = reason
						continue
					}
					end = paneSweepSilentEnd(status.State, silence)
					settle(j, task, end, s.closePane(ctx, a, j, task, end, agents, now))
					continue
				}
			}
			if !closed && !lossPaneGone {
				continue
			}
			end = paneSweepJobEnd(j, status.State)
		}
		key := paneSweepKey(j)
		since, idle := s.idleSince[key]
		graceSince := since
		if end.byJob && paneSweepTaskRole(j) {
			if _, stopped := announcedQuotaStop(j); stopped {
				if announcedAt := announcedQuotaStopEventTime(j, now); announcedAt.After(graceSince) {
					graceSince = announcedAt
				}
			}
		}
		// Past the deadline the pane closes whatever it shows; before it, an
		// idle pane may still close once its grace ran. A --keep pane has only
		// the day deadline (decision 268), never the idle early close.
		deadline := ownerAge
		if j.Keep {
			deadline = paneSweepKeepAge
		}
		endAt := j.At
		if !lossPaneGone || endAt.IsZero() {
			endAt = s.paneSweepEndAt(j, now)
		}
		due := now.Sub(endAt) >= deadline
		if j.Keep && !due {
			continue
		}
		switch {
		case replaced:
			// A replaced job closes on the first sweep that finds its pane not
			// working: no grace, no owner-age wait, and no open-PR keep (the
			// rule below comes first). A working pane is never forced.
			if !paneSweepReadyToClose(j, agents) {
				s.paneKept[j.ID] = s.notIdleReason(j, agents)
				s.info("task pane kept", "job", j.ID, "task", task, "pane", j.Pane, "reason", s.paneKept[j.ID])
				continue
			}
		case due:
		case !idle:
			s.paneKept[j.ID] = s.notIdleReason(j, agents)
			s.info("task pane kept", "job", j.ID, "task", task, "task_state", end.taskState, "pane", j.Pane, "reason", s.paneKept[j.ID])
			continue
		case now.Sub(graceSince) < s.Grace:
			s.info("task pane kept", "job", j.ID, "task", task, "task_state", end.taskState, "pane", j.Pane, "reason", "grace", "idle_seconds", int(now.Sub(graceSince).Seconds()))
			s.paneKept[j.ID] = "grace"
			continue
		}
		// A completed author can wait on its task binding beyond both timing
		// limits. Preserve the open-PR check for task-derived ends and for
		// older author records without a binding.
		if !lossPaneGone && !j.Keep && paneSweepTaskRole(j) && paneSweepWaitsOnPR(j) {
			var reason string
			var number int
			author := paneSweepAwaitsPR(j)
			switch {
			case author && taskErr != nil:
				reason = "pr_state_unknown"
			case author && status.JobID == j.ID && !status.Ended() &&
				!slices.Contains([]string{"merged", "deployed", "completed", "dropped", "duplicate"}, status.State):
				reason = s.paneSweepNoPRKeep(ctx, a, j, task, status, endAt, now, agents, prs)
				end.noPR, end.noPRAge = reason == "", now.Sub(endAt)
			case end.byJob && status.JobID != "" && status.JobID != j.ID:
				// A binding that still names this job's parent or an ancestor
				// is a failed rebind, not a move: the author waits on its open
				// PR as before #986. Only a job outside the chain moved it, and
				// a chain no record resolves never closes the pane (hk 7573).
				switch ancestor, err := s.boundToAncestor(ctx, a, j, status.JobID); {
				case err != nil:
					reason = "pr_state_unknown"
				case ancestor:
					reason, number, end.prChecked = s.paneSweepPRCheck(ctx, a, j, task, taskErr, prs)
				default:
					end.taskRebound = true
				}
			default:
				reason, number, end.prChecked = s.paneSweepPRCheck(ctx, a, j, task, taskErr, prs)
			}
			if reason != "" {
				attrs := []any{"job", j.ID, "task", task, "task_state", end.taskState, "pane", j.Pane, "reason", reason}
				if number > 0 {
					attrs = append(attrs, "pr", number)
				}
				s.info("task pane kept", attrs...)
				s.paneKept[j.ID] = reason
				if due && reason != "open_pr" {
					counts[reason]++
				}
				if !paneSweepCounted(reason) {
					excludedJobs[paneSweepKey(j)] = true
				}
				continue
			}
		}
		end.due, end.endAt = due, endAt
		// The ordinary close does not wait on a PR for every end (a task moved
		// to another job, a loss, a hand-off, a revoke), but a shell's worktree
		// is still its open PR's. A replaced job's PR is its successor's.
		if !end.prChecked && !end.noPR && !replaced && paneSweepTaskRole(j) {
			end.shellPR = func() string {
				reason, _, _ := s.paneSweepPRCheck(ctx, a, j, task, taskErr, prs)
				return reason
			}
		}
		settle(j, task, end, s.closePane(ctx, a, j, task, end, agents, now))
	}
	// The count is what the host still holds after this pass's closes: a pane
	// closed here is not a pane the host is collecting, and reporting it would
	// raise the hub's alarm over a pane that is already gone (hk 4904).
	s.reportStalePanes(s.stalePanes(a, candidates, agents, now, ownerAge, excludedJobs, swept))
	return swept, nil
}

// paneSweepCounted reports that a keep reason belongs in the ended-job pane
// count even before the job's close deadline: a reason that is not "still
// inside its bound" is never a final state, so it is counted whenever it
// keeps an admitted candidate.
func paneSweepCounted(reason string) bool {
	switch reason {
	case "open_pr", "grace", "no_task", "job_changed", "reap_unfinished", SweepPaneGone:
		return false
	}
	return !strings.HasPrefix(reason, "pane-")
}

// recordMergedOutcomes records the job's one outcome from its task's merged
// changes before its pane is judged (docs/pane-sweep.md). Only a job that
// joined a PR can own the change, and only such a job pays for the read.
func (s *TaskPaneSweeper) recordMergedOutcomes(ctx context.Context, a *App, j Job, task string, status TaskStatus, prs map[string]paneSweepPRRead) {
	if task == "" || status.State == "" || s.PR == nil || !jobHasJoinedPR(j) {
		return
	}
	read, known := prs[task]
	if !known {
		read = s.readPRs(ctx, task)
		prs[task] = read
	}
	if read.err != nil {
		return
	}
	for _, change := range read.changes {
		if !strings.EqualFold(change.State, "merged") {
			continue
		}
		if err := a.recordMergedOutcome(ctx, j, task, status, change); err != nil {
			s.info("merged outcome not recorded", "job", j.ID, "pr", change.Number, "reason", err.Error())
		}
	}
}

// paneSweepTaskRead is one task read, kept for the pass so a task shared by
// several jobs is read once.
type paneSweepTaskRead struct {
	status TaskStatus
	err    error
}

func (s *TaskPaneSweeper) readTask(ctx context.Context, task string) paneSweepTaskRead {
	if s.TaskState == nil {
		return paneSweepTaskRead{err: errors.New("no task reader")}
	}
	status, err := s.TaskState(ctx, task)
	return paneSweepTaskRead{status: status, err: err}
}

// paneSweepPRRead is one task's change list, kept for the pass so a task
// shared by several jobs is read once.
type paneSweepPRRead struct {
	changes []PRChange
	err     error
}

func (s *TaskPaneSweeper) readPRs(ctx context.Context, task string) paneSweepPRRead {
	if s.PR == nil {
		return paneSweepPRRead{err: errors.New("no PR reader")}
	}
	changes, err := s.PR(ctx, task)
	return paneSweepPRRead{changes: changes, err: err}
}

// paneSweepPRKeep reports why the job's worktree keeps its close (a
// task-derived end or a completed author), and the open PR's number when one
// is found. "" means no open PR: the close goes ahead. task is the job's task,
// "" when it has none; taskErr says the task could not be established
// (inheritedTask: hk could not be read, or a named parent did not resolve to a
// task). A task that could not be established, an unreadable change list, or an
// unreadable worktree when the task has an open PR keeps the pane, so a failure
// never closes a pane that may still own an open PR. When the change list has
// no open PR (empty, or all PRs merged or closed), nothing waits on a PR and
// the close goes ahead without inspecting git. The worktree is on an open PR
// when the change's recorded head equals one of its commits or is an ancestor
// of one (paneSweepDescendantPR); a recorded head git cannot judge keeps the
// pane as pr_state_unknown, never as "no open PR" (hk 7498).
func (s *TaskPaneSweeper) paneSweepPRKeep(ctx context.Context, a *App, j Job, task string, taskErr error, cache map[string]paneSweepPRRead) (reason string, number int) {
	reason, number, _ = s.paneSweepPRCheck(ctx, a, j, task, taskErr, cache)
	return reason, number
}

// paneSweepPRCheck is paneSweepPRKeep, and also reports whether the open-PR
// check ran over the task's change list (checked). A close the check never ran
// for (a --keep job, a job with no worktree or no task) must not tell its owner
// that no open PR matched (announceCompletedAuthorClose, hk 7510).
func (s *TaskPaneSweeper) paneSweepPRCheck(ctx context.Context, a *App, j Job, task string, taskErr error, cache map[string]paneSweepPRRead) (reason string, number int, checked bool) {
	cwd := str(j.Receipt, "cwd")
	if cwd == "" {
		// No worktree: nothing it could have an open PR on.
		return "", 0, false
	}
	if taskErr != nil {
		return "pr_state_unknown", 0, false
	}
	if task == "" {
		// No task, and no parent named: hk links PRs to a task, so there is no
		// change list to wait on.
		return "", 0, false
	}
	read, known := cache[task]
	if !known {
		read = s.readPRs(ctx, task)
		cache[task] = read
	}
	if read.err != nil {
		return "pr_state_unknown", 0, false
	}
	if !paneSweepHasOpenPR(read.changes) {
		return "", 0, true
	}
	heads, ok := paneSweepHeads(ctx, a, cwd)
	if !ok {
		return "pr_state_unknown", 0, true
	}
	changes := paneSweepNamedPR(j, read.changes)
	if number, open := paneSweepOpenPR(changes, heads); open {
		return "open_pr", number, true
	}
	// hk records a change's head when it polls the PR, so the head it holds
	// trails a push: a worktree that pushed since is still on that change
	// when the recorded head is an ancestor of its commits (hk 7498).
	origin := paneSweepOriginRepo(ctx, a, cwd)
	ancestor := func(recorded, head string) paneSweepAncestry {
		return paneSweepIsAncestor(ctx, a, cwd, recorded, head)
	}
	switch number, ancestry := paneSweepDescendantPR(changes, heads, origin, ancestor); ancestry {
	case paneSweepAncestorYes:
		return "open_pr", number, true
	case paneSweepAncestorUnknown:
		return "pr_state_unknown", 0, true
	}
	return "", 0, true
}

// paneSweepNamedPR is the change list the open-PR match runs over. A job that
// joined a PR (job.joined names its number) and whose change is open in the
// list is matched to that change only: a branch merely based on another open
// PR's head (a stacked branch) cannot be kept by that other PR (#983 review,
// hk 7510). A job that names no open PR of its own keeps the whole list, so the
// hk 7498 ancestry rule still applies to it.
func paneSweepNamedPR(j Job, changes []PRChange) []PRChange {
	pr, _ := joinedPR(j)
	n := prNumber(pr)
	if n == 0 {
		return changes
	}
	// A PR number is unique only within its repository: the joined URL names
	// the job's repository, and a change of another repository with the same
	// number is not the job's PR (hk 7510 review).
	repo := prRepoName(pr)
	for _, c := range changes {
		if c.Number != n || !strings.EqualFold(c.State, "open") {
			continue
		}
		if repo != "" && strings.TrimSpace(c.Repo) != "" && !strings.EqualFold(strings.TrimSpace(c.Repo), repo) {
			continue
		}
		return []PRChange{c}
	}
	return changes
}

// prRepoName is the OWNER/NAME a joined PR URL names (…/OWNER/NAME/pull/N), ""
// for a bare number or a URL with no repository path.
func prRepoName(pr string) string {
	pr = strings.TrimSuffix(strings.TrimSpace(pr), "/")
	i := strings.LastIndex(pr, "/pull/")
	if i < 0 {
		return ""
	}
	return originRepoName(pr[:i])
}

// paneSweepHasOpenPR reports whether any change in the list is in open state.
func paneSweepHasOpenPR(changes []PRChange) bool {
	for _, change := range changes {
		if strings.EqualFold(change.State, "open") {
			return true
		}
	}
	return false
}

// paneSweepHeads is the commit(s) that identify the job's worktree: HEAD, and
// for an attached worktree the tip of its branch on origin, which is the PR
// head hk records (a change carries no head branch). The tip is read from
// origin itself (ls-remote), not from refs/remotes/origin/<branch>: that ref is
// only as fresh as this clone's last fetch, and a PR head pushed from another
// checkout would be missed. A worktree with no readable HEAD, or an origin
// that cannot be read, leaves the answer unknown; a branch that is not on
// origin is identified by HEAD alone.
func paneSweepHeads(ctx context.Context, a *App, cwd string) ([]string, bool) {
	r := a.call(ctx, "git", "-C", cwd, "rev-parse", "HEAD")
	head := strings.TrimSpace(r.Out)
	if r.Code != 0 || head == "" {
		return nil, false
	}
	heads := []string{head}
	if b := a.call(ctx, "git", "-C", cwd, "branch", "--show-current"); b.Code == 0 {
		if branch := strings.TrimSpace(b.Out); branch != "" {
			t := a.call(ctx, "git", "-C", cwd, "ls-remote", "--exit-code", "origin", "refs/heads/"+branch)
			switch t.Code {
			case 0:
				tip, _, _ := strings.Cut(strings.TrimSpace(t.Out), "\t")
				if tip = strings.TrimSpace(tip); tip != "" && tip != head {
					heads = append(heads, tip)
				}
			case 2:
				// --exit-code: origin has no such branch.
			default:
				return nil, false
			}
		}
	}
	return heads, true
}

// paneSweepOpenPR is the number of an open change whose head is one of the
// worktree's commits.
func paneSweepOpenPR(changes []PRChange, heads []string) (int, bool) {
	for _, change := range changes {
		if !strings.EqualFold(change.State, "open") {
			continue
		}
		changeHead := strings.TrimSpace(change.Head)
		for _, head := range heads {
			if head != "" && strings.EqualFold(changeHead, head) {
				return change.Number, true
			}
		}
	}
	return 0, false
}

// paneSweepAncestry is what git answers for one recorded change head and one
// of the worktree's commits.
type paneSweepAncestry int

const (
	// paneSweepAncestorNo: the recorded head is a commit this clone holds and
	// it is not an ancestor of the worktree's commit.
	paneSweepAncestorNo paneSweepAncestry = iota
	// paneSweepAncestorYes: the recorded head is an ancestor of the
	// worktree's commit, so the worktree pushed past it.
	paneSweepAncestorYes
	// paneSweepAncestorUnknown: the recorded head is not a commit this clone
	// holds, it is not a commit id at all, or git could not answer.
	paneSweepAncestorUnknown
)

// paneSweepCommitID is the form a recorded change head must have before it
// reaches git as an argument: a full or abbreviated hex object id.
var paneSweepCommitID = regexp.MustCompile(`^[0-9a-fA-F]{7,64}$`)

// paneSweepDescendantPR is the number of an open change whose recorded head
// is an ancestor of one of the worktree's commits (heads), and
// paneSweepAncestorYes; else paneSweepAncestorUnknown when some open change
// that may be this worktree's could not be checked, else paneSweepAncestorNo.
// A change with no recorded head, or one that is no commit id, cannot be
// checked. A change whose repository is not origin's (originRepo, "" when
// origin could not be read) is still matched by ancestry, since hk names a
// fork PR by its base repository while the author's origin is the fork; but
// it cannot make the answer unknown: its head need not be in this clone, and
// reading it as unknown would keep the pane for another repository's PR.
func paneSweepDescendantPR(changes []PRChange, heads []string, originRepo string, ancestor func(recorded, head string) paneSweepAncestry) (int, paneSweepAncestry) {
	unknown := false
	for _, change := range changes {
		if !strings.EqualFold(change.State, "open") {
			continue
		}
		repo := strings.TrimSpace(change.Repo)
		mayBeOurs := repo == "" || originRepo == "" || strings.EqualFold(repo, originRepo)
		recorded := strings.TrimSpace(change.Head)
		if !paneSweepCommitID.MatchString(recorded) {
			unknown = unknown || mayBeOurs
			continue
		}
		for _, head := range heads {
			if head == "" {
				continue
			}
			switch ancestor(recorded, head) {
			case paneSweepAncestorYes:
				return change.Number, paneSweepAncestorYes
			case paneSweepAncestorUnknown:
				unknown = unknown || mayBeOurs
			}
		}
	}
	if unknown {
		return 0, paneSweepAncestorUnknown
	}
	return 0, paneSweepAncestorNo
}

// paneSweepIsAncestor asks git in the worktree whether recorded is an ancestor
// of head. Exit 0 is yes, and exit 1 with nothing on stderr is no: that is
// git's own "not an ancestor". Every other answer is unknown: 128 for an
// object this clone does not hold, and a failed run (the runner reports a
// missing binary or a signal as exit 1 with the error on stderr, and a timeout
// as exitTimeout).
func paneSweepIsAncestor(ctx context.Context, a *App, cwd, recorded, head string) paneSweepAncestry {
	r := a.call(ctx, "git", "-C", cwd, "merge-base", "--is-ancestor", recorded, head)
	switch {
	case r.Code == 0:
		return paneSweepAncestorYes
	case r.Code == 1 && strings.TrimSpace(r.Err) == "":
		return paneSweepAncestorNo
	}
	return paneSweepAncestorUnknown
}

// paneSweepOriginRepo is the OWNER/NAME of the worktree's origin as hk names a
// change's repository, "" when origin cannot be read or its URL names no such
// path. It accepts the https, ssh and scp-style forms, with or without .git.
func paneSweepOriginRepo(ctx context.Context, a *App, cwd string) string {
	r := a.call(ctx, "git", "-C", cwd, "remote", "get-url", "origin")
	if r.Code != 0 {
		return ""
	}
	return originRepoName(strings.TrimSpace(r.Out))
}

// originRepoName is the last two path parts of a git remote URL, OWNER/NAME,
// with a trailing .git and slash removed; "" when the URL has fewer parts.
func originRepoName(origin string) string {
	origin = strings.TrimSuffix(strings.TrimSuffix(origin, "/"), ".git")
	if _, rest, scp := strings.Cut(origin, ":"); scp && !strings.Contains(origin, "://") {
		origin = rest
	}
	parts := strings.Split(origin, "/")
	if len(parts) < 2 {
		return ""
	}
	owner, name := parts[len(parts)-2], parts[len(parts)-1]
	if owner == "" || name == "" {
		return ""
	}
	return owner + "/" + name
}

// paneSweepInherited is one parent job's task, kept for the pass so a parent
// shared by several fix authors is read once.
type paneSweepInherited struct {
	task string
	err  error
}

// errParentTaskUnresolved says the job names a parent whose task no answer
// names yet: neither the parent's record on this node nor its hk record names
// one, or hk holds no record of the parent. An hk record can lag its job
// (resolveParent waits on such a lag), so this is not a confirmed absence: the
// next pass reads the parent again.
var errParentTaskUnresolved = errors.New("parent job's task not resolved")

// inheritedTask resolves the task of a job whose claim names none: the task of
// the job it was spawned under (--parent-job), through that job's record on
// this node, else its hk job record's task_id. The parent id is the claim's
// task_inherited_from, else the job's own hk record's parent_job.
//
// "" with a nil error is a confirmed absence, and only one answer gives it: no
// parent is named anywhere (the claim names none, and hk's record of the job
// names none or hk holds no record of it). A named parent must resolve to a
// task; one that does not (hk holds no record of it, its records name no task,
// or the name is not a job id) is errParentTaskUnresolved. Any other error
// means hk, which the answer needed, could not be built or read. A live job
// keeps its pane either way (no_task); a completed author is kept only on an
// error (paneSweepPRKeep).
func (s *TaskPaneSweeper) inheritedTask(ctx context.Context, a *App, j Job, cache map[string]paneSweepInherited) (string, error) {
	store, storeErr := a.jobStore()
	parent := j.Inherited
	if parent == "" {
		if storeErr != nil {
			return "", storeErr
		}
		rec, err := store.Get(ctx, j.ID)
		switch {
		case err == nil:
			parent = str(rec, "parent_job")
		case !errors.Is(err, errJobNotFound):
			return "", err
		}
	}
	if parent == "" {
		return "", nil
	}
	if parent == j.ID || !validID(parent) {
		return "", errParentTaskUnresolved
	}
	if read, ok := cache[parent]; ok {
		return read.task, read.err
	}
	var read paneSweepInherited
	if local, err := a.job(parent); err == nil {
		read.task = local.Task
	}
	if read.task == "" {
		if storeErr != nil {
			read.err = storeErr
		} else if rec, err := store.Get(ctx, parent); err == nil {
			read.task = scalar(rec["task_id"])
		} else if !errors.Is(err, errJobNotFound) {
			read.err = err
		}
		if read.task == "" && read.err == nil {
			read.err = errParentTaskUnresolved
		}
	}
	cache[parent] = read
	return read.task, read.err
}

// errAncestryUnresolved says a job in the --parent-job chain has no record that
// names its parent or proves it has none: it is held neither on this node nor
// by a complete hk record, the chain loops, or it is longer than
// rebindInherited would follow.
var errAncestryUnresolved = errors.New("job ancestry not resolved")

// paneSweepAncestryDepth is isAncestorJob's hop budget. rebindInherited applies
// it above the direct parent, so a binding up to this many hops past the parent
// is one a failed rebind can leave behind.
const paneSweepAncestryDepth = 32

// boundToAncestor reports whether bound, the job its task's refs.job_id names,
// is j's parent or an ancestor along j's --parent-job chain (hk 7573), the jobs
// rebindInherited takes the task over from: the parent and up to
// paneSweepAncestryDepth hops above it. A fix author's failed rebind leaves the
// binding there. Each job's parent is its claim's task_inherited_from, else its
// hk record's parent_job, the order inheritedTask reads them in.
//
// A job whose records name no parent ends the chain only on evidence that it
// has none (paneSweepRootJob). Any other answer, and an hk read error, is an
// error, so the sweep never closes on an unknown.
func (s *TaskPaneSweeper) boundToAncestor(ctx context.Context, a *App, j Job, bound string) (bool, error) {
	store, storeErr := a.jobStore()
	parentOf := func(id string, local Job, held bool) (string, error) {
		if held && local.Inherited != "" {
			return local.Inherited, nil
		}
		if storeErr != nil {
			return "", storeErr
		}
		rec, err := store.Get(ctx, id)
		switch {
		case err != nil && !errors.Is(err, errJobNotFound):
			return "", err
		case str(rec, "parent_job") != "":
			return str(rec, "parent_job"), nil
		case held || paneSweepRootJob(rec):
			return "", nil
		}
		return "", errAncestryUnresolved
	}
	id, local, held := j.ID, j, paneSweepClaimedHere(j)
	seen := map[string]bool{}
	for range paneSweepAncestryDepth + 1 {
		seen[id] = true
		parent, err := parentOf(id, local, held)
		switch {
		case err != nil:
			return false, err
		case parent == "":
			return false, nil
		case parent == bound:
			return true, nil
		case seen[parent] || !validID(parent):
			return false, errAncestryUnresolved
		}
		var localErr error
		id = parent
		local, localErr = a.job(parent)
		held = localErr == nil && paneSweepClaimedHere(local)
	}
	return false, errAncestryUnresolved
}

// paneSweepClaimedHere reports that the job's ledger on this node holds its
// claim. The claim is written at spawn and names the --parent-job parent as
// task_inherited_from, so a claim without one shows that the job has none.
func paneSweepClaimedHere(j Job) bool {
	return slices.ContainsFunc(j.Events, func(ev Event) bool {
		return ev.Kind == "job.claim" || ev.Kind == "job.claimed" || ev.Kind == "job.reclaim"
	})
}

// paneSweepRootJob reports that an hk job record without parent_job proves the
// job has no parent. A claim carries no parent_job, and a later write can add
// state without it (#989 review). The spawned record (spawnedJobRecord) is the
// one write that stores harness, and it carries parent_job whenever the job
// has a parent. So only a record that holds harness is evidence of a root.
func paneSweepRootJob(rec map[string]any) bool {
	return rec != nil && str(rec, "harness") != ""
}

// idle reports that the job's pane is listed under the job's own name and is
// not working. A missing pane, a renamed one or an unreadable status is not.
func (s *TaskPaneSweeper) idle(j Job, agents []Agent) bool {
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			return paneSweepMatches(j, ag) && slices.Contains(paneSweepIdleStatus, ag.Status)
		}
	}
	return false
}

// paneSweepReadyToClose reports that a replaced job's pane may close now: its
// row matches the job (paneSweepMatches, so a pane another job's label has
// taken stays) and is not working, or no row lists the pane at all, which the
// close's ownership proof then settles (pane_unlisted). A working pane is never
// forced.
func paneSweepReadyToClose(j Job, agents []Agent) bool {
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			return paneSweepMatches(j, ag) && ag.Status != "working"
		}
	}
	return true
}

func (s *TaskPaneSweeper) notIdleReason(j Job, agents []Agent) string {
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			if !paneSweepMatches(j, ag) {
				return "pane-mismatch"
			}
			return "pane-" + ag.Status
		}
	}
	return "pane-gone"
}

// paneOwnershipProof is why herdr's rows do not prove the pane is the job's own
// (decisions 265, 4904), "" when they do. "pane_unlisted" when no agent row
// has the job's pane id; "session_mismatch" when the receipt recorded a
// harness session id and the row carries another. A receipt that recorded no
// session at all (hk 4904: the spawner could not read the pane's session, or
// the receipt predates the field) proves the pane by the facts `panewire reap`
// uses — the row carries the job's name and tab and is not working — because
// comparing a placeholder with a live row matches nothing and kept every such
// ended pane open for good.
func paneOwnershipProof(j Job, agents []Agent) string {
	for _, ag := range agents {
		if ag.Pane != j.Pane {
			continue
		}
		want := paneRecordedSession(j)
		if want != "" {
			if agentSessionID(ag) != want {
				return "session_mismatch"
			}
			return ""
		}
		if !paneReapProof(j, ag) {
			return "session_unrecorded"
		}
		return ""
	}
	return "pane_unlisted"
}

// paneReapProof reports that herdr's row proves the pane by the facts
// `panewire reap` uses: the job's exact name, the job's tab, and any status but
// `working` (reap closes a `blocked` or `unknown` row too; hygiene.go). It is
// stricter than paneSweepMatches, which accepts a nameless row that sits in the
// job's worktree: with no recorded session the name is the only identity the
// close has, and an unnamed shell in that worktree is not the job's agent.
func paneReapProof(j Job, ag Agent) bool {
	return ag.Name == j.Label && (j.Tab == "" || ag.Tab == j.Tab) && ag.Status != "working"
}

// paneRecordedSession is the harness session id the job's newest spawn
// receipt recorded (payload.harness_session.id), "" when it names no session.
// A spawner that could not read the pane's session records the placeholder
// "unknown" with source "unavailable" (harness_session.go); it is not a
// session, so it proves nothing and the caller falls back to the reap proof.
func paneRecordedSession(j Job) string {
	m, ok := j.Receipt["harness_session"].(map[string]any)
	if !ok || str(m, "source") == "unavailable" {
		return ""
	}
	return str(m, "id")
}

// agentSessionID reads the session id out of a herdr agent row's
// agent_session field: an object carrying "value" in current herdr, a plain
// string in older snapshots.
func agentSessionID(ag Agent) string {
	if len(ag.Session) == 0 {
		return ""
	}
	var v any
	if json.Unmarshal(ag.Session, &v) != nil {
		return ""
	}
	switch s := v.(type) {
	case string:
		return s
	case map[string]any:
		return str(s, "value")
	}
	return ""
}

// paneSweepClose is one close decision's answer: the swept pane once the pane
// is gone (closed here, or already absent from herdr), the reason it was kept
// otherwise, and whether herdr's rows refused to prove the pane is the job's
// own (closeOwnershipProof, any check). The pass keeps a refused pane out of
// the stale count: the close will not take it, so it is not a pane this host
// failed to collect — though the per-reason textfile still names it (hk 4919).
type paneSweepClose struct {
	swept            SweptPane
	reason           string
	unowned          bool
	continuedSession string
	leftoverShell    bool
}

// paneSweepKept is one close decision that kept the pane for reason.
func paneSweepKept(reason string) paneSweepClose {
	return paneSweepClose{reason: reason}
}

// paneSweepUnproven is one close decision that kept the pane because
// paneOwnershipProof refused to prove it is the job's own: the keep reason is
// the refusal.
func paneSweepUnproven(reason string) paneSweepClose {
	return paneSweepClose{reason: reason, unowned: true}
}

// closePane closes an ended job's pane and reaps what it leaves. The proof is
// checked before the screen read and again on a fresh listing under the acting
// lock immediately before `herdr pane close`, so the screen and the close both
// belong to the pane the job spawned (decision 265). Either refusal is reported
// as an unowned pane: the pass then keeps it out of the stale count, whose
// authority is that same proof (hk 4919). A pane no agent row lists has no such
// proof and takes the same close only as a leftover shell
// (pane_sweep_leftover_shell.go).
func (s *TaskPaneSweeper) closePane(ctx context.Context, a *App, j Job, task string, end paneSweepEnd, agents []Agent, now time.Time) paneSweepClose {
	swept := SweptPane{Job: j.ID, Pane: j.Pane, Role: paneSweepRole(j), Reason: end.reason}
	key := paneSweepKey(j)
	var shell *leftoverShell
	if reason := s.closeOwnershipProof(a, j, agents, now, false); reason != "" {
		// An hour still accruing must survive the ordinary grace check.
		// Once due, a refused proof discards the hour on any of the reads.
		if reason == "session_mismatch" && s.continuedIdleHour(j, now) {
			delete(s.continuedIdle, key)
		}
		// A taken-over or silent job closes on an idle row only: a row that
		// has gone since is judged again, not reaped here.
		if paneSweepIdleRowOnly(end) {
			return paneSweepUnproven(reason)
		}
		if reason == "pane_unlisted" && paneSweepLeftoverShellDue(j, end, now) && !paneSweepAgentClaims(j, agents) {
			if read, ok := a.readLeftoverShell(ctx, j); ok {
				if end.shellPR != nil {
					if kept := end.shellPR(); kept != "" {
						return paneSweepKept(kept)
					}
				}
				shell = &read
				// The job keeps the end it has: the reap writes no second one.
				end.leftoverShell, end.endRecorded = true, true
			}
		}
		if shell == nil {
			return s.paneUnlisted(ctx, a, j, task, end, swept, reason)
		}
	}
	continued := paneOwnershipProof(j, agents) == "session_mismatch"
	// A pane gone before the close: a taken-over or silent job closes on an
	// idle row only, so it is judged again, not reaped here.
	gone := func(current Job, reason string) paneSweepClose {
		if paneSweepIdleRowOnly(end) {
			return paneSweepUnproven(reason)
		}
		return s.paneUnlistedHeld(ctx, a, current, task, swept, reason)
	}
	// prove is the close's proof on a fresh listing: the pane is the job's own,
	// or neither that listing nor a new read says it is another than the same
	// leftover shell.
	prove := func(current Job, agents []Agent) string {
		if shell == nil {
			return s.closeOwnershipProof(a, current, agents, now, continued)
		}
		if paneSweepAgentClaims(current, agents) {
			return "pane_unlisted"
		}
		if again, ok := a.readLeftoverShell(ctx, current); !ok || again != *shell {
			return "pane_unlisted"
		}
		return ""
	}
	screenAt, err := a.savePaneScreen(ctx, j, task)
	if err != nil {
		return paneSweepKept("screen_save_failed")
	}
	if end.reason == paneSweepSilentReason || end.reason == "job_lost" {
		end.screenAt = strings.Join(screenAt, " and ")
	}
	// A shell is read again after the settle, so a command just typed into it
	// is seen.
	if shell != nil {
		if err := a.Sleep(ctx, FailedSpawnCloseSettle); err != nil {
			return paneSweepKept("interrupted")
		}
	}
	// Reading and uploading the last screen may wait on herdr or handoffkeep.
	// Keep both outside the node-command lock. Lock order is taskPaneSweepMu
	// -> nodeCommandMu (Exclusive) -> job end lock. Exclusive is taken before
	// re-reading the job and proof, and the end lock is taken non-blockingly
	// so the sweep never holds Exclusive while waiting (hk 5063).
	if s.Exclusive != nil {
		defer s.Exclusive()()
	}
	latest, err := a.job(j.ID)
	if err != nil {
		return paneSweepKept("job_unreadable")
	}
	// A revived or kept job always wins; the close re-judges the latest
	// record rather than the snapshot the pass took.
	if !s.closeStillEnded(ctx, j, latest, task, end, false) || (paneSweepWaitsOnPR(latest) && !paneSweepWaitsOnPR(j)) {
		delete(s.idleSince, key)
		delete(s.continuedIdle, key)
		delete(s.endedSince, key)
		return paneSweepKept("job_changed")
	}
	fresh, err := a.agents(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	// The end lock is taken non-blockingly under Exclusive: if busy, return
	// kept with hub_close_owns_end and retry on the next pass.
	tryCtx, cancel := context.WithCancel(ctx)
	cancel()
	current, endUnlock, refusal := a.lockUnchangedEnd(tryCtx, latest)
	if refusal != "" {
		// A busy end lock is a failed collection, not a new idle period.
		// Without the lock we can only preserve evidence for a retry.
		if continued && refusal == "hub_close_owns_end" {
			seen, err := a.job(j.ID)
			if err == nil && sameJobLedger(j, seen) && s.closeOwnershipProof(a, seen, fresh, now, true) == "" {
				return paneSweepKept(refusal)
			}
		}
		delete(s.idleSince, key)
		delete(s.continuedIdle, key)
		delete(s.endedSince, key)
		return paneSweepKept(refusal)
	}
	defer endUnlock()
	if !s.closeStillEnded(ctx, j, current, task, end, false) || (paneSweepWaitsOnPR(current) && !paneSweepWaitsOnPR(j)) {
		return paneSweepKept("job_changed")
	}
	// A shell was judged on the end the pass saw. A newer record, such as a
	// second completion, starts the wait again.
	if shell != nil && !paneSweepSameRecords(j, current) {
		delete(s.endedSince, key)
		return paneSweepKept("job_changed")
	}
	if reason := prove(current, fresh); reason != "" {
		delete(s.continuedIdle, key)
		return gone(current, reason)
	}
	// The session must be read before the close removes the live reference;
	// it can take time, so the final pane proof follows it.
	session, haveSession := a.readJobSession(ctx, current, true)
	fresh, err = a.agents(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	if reason := prove(current, fresh); reason != "" {
		delete(s.continuedIdle, key)
		return gone(current, reason)
	}
	release, closeTimeout, closeCtx := func() {}, time.Duration(0), ctx
	if end.noPR && shell == nil {
		unlock, reason := s.paneSweepNoPRFence(ctx, tryCtx, a, current, task, end, fresh)
		if reason != "" {
			return paneSweepKept(reason)
		}
		defer unlock()
		release, closeTimeout = unlock, paneSweepNoPRCloseTimeout
	}
	if end.reason == paneSweepTaskRebound {
		latest, unlock, reason := s.paneSweepTakenOverFence(ctx, tryCtx, a, current, task, end, continued)
		if reason != "" {
			return paneSweepKept(reason)
		}
		defer unlock()
		current, release, closeTimeout = latest, unlock, paneSweepNoPRCloseTimeout
	}
	if end.reason == paneSweepSilentReason {
		latest, unlock, reason := s.paneSweepSilentFence(ctx, tryCtx, a, current, task, end, continued)
		if reason != "" {
			return paneSweepKept(reason)
		}
		defer unlock()
		current, release, closeTimeout = latest, unlock, paneSweepNoPRCloseTimeout
	}
	if shell != nil {
		latest, bounded, unlock, reason := s.paneSweepShellFence(ctx, tryCtx, a, current, end, *shell, fresh)
		switch reason {
		case "":
		case "pane_unlisted":
			return paneSweepUnproven(reason)
		default:
			return paneSweepKept(reason)
		}
		defer unlock()
		current, release, closeTimeout, closeCtx = latest, unlock, paneSweepNoPRCloseTimeout, bounded
	}
	if !a.sameJobOwnerEpoch(current) {
		return paneSweepKept("job_changed")
	}
	closed := a.callWithTimeout(closeCtx, closeTimeout, "herdr", "pane", "close", j.Pane)
	// The reap writes the ledger, so the events lock goes first.
	release()
	if check(closed, "herdr") != nil {
		// herdr said no and still lists the pane: it did not close. With no
		// answer the close may yet land, so the intent stays.
		refused := herdrpanes.ErrorCode([]byte(closed.Out)) != "" || herdrpanes.ErrorCode([]byte(closed.Err)) != ""
		if (paneSweepIdleRowOnly(end) || end.leftoverShell) && refused && a.paneStillListed(ctx, j.Pane) {
			a.cancelPaneSweepEndIntent(ctx, current)
			if end.reason == paneSweepSilentReason {
				a.releaseSilentWorktree(current)
			}
		}
		return paneSweepKept("close_failed")
	}
	s.reapSweptPaneHeld(ctx, a, current, current, task, end, session, haveSession, now)
	if paneSweepAuthorCloseNoticed(current, end) {
		a.announceCompletedAuthorClose(ctx, current, task, end, screenAt)
	}
	result := paneSweepClose{swept: swept, leftoverShell: end.leftoverShell}
	if paneOwnershipProof(current, fresh) == "session_mismatch" {
		ag, _ := paneAgentRow(fresh, current.Pane)
		result.continuedSession = agentSessionID(ag)
	}
	return result
}

// paneSweepIdleRowOnly reports an end that closes a pane only while its row
// shows it idle, under an intent the reap can be finished from.
func paneSweepIdleRowOnly(end paneSweepEnd) bool {
	return end.reason == paneSweepTaskRebound || end.reason == paneSweepSilentReason
}

// paneSweepAuthorCloseNoticed reports that a close is one the job's owner
// hears about (hk 7498): a completed author's pane, closed on its deadline or
// as one with no PR while its task is still live (the job's own end, not the
// task's), so the owner may still be talking to it. An idle pane's early close is the
// ordinary end of a READY, a job a successor names (--keep or not) has the
// replaced close's notice, a close after the task ended tells the owner nothing
// new, and a job of another role than implementer is closed as a reviewer's is,
// without one. A leftover shell's close tells nobody: the job's agent is gone.
func paneSweepAuthorCloseNoticed(j Job, end paneSweepEnd) bool {
	return !end.leftoverShell && (end.due || end.noPR) && end.byJob && paneSweepTaskRole(j) && paneSweepAwaitsPR(j) && paneSweepReplacedBy(j) == ""
}

// closeStillEnded reports that the job's latest record still carries the end
// the pass judged: a reaped, revived or renamed job, a lost keep flag, or a
// task that reopened answers false and the close keeps the pane as
// job_changed. A task-derived end re-reads the task at close, because a task
// can come back to life between the pass's read and the close.
func (s *TaskPaneSweeper) closeStillEnded(ctx context.Context, j, latest Job, task string, end paneSweepEnd, allowNonClosingLoss bool) bool {
	if latest.Reaped || latest.Pane != j.Pane || latest.Label != j.Label {
		return false
	}
	if j.Keep {
		if !latest.Keep {
			return false
		}
	} else if !paneSweepCandidate(latest) {
		return false
	}
	if end.reason == paneSweepTaskRebound {
		return paneSweepTakenOverSubject(latest)
	}
	if end.reason == paneSweepSilentReason {
		return paneSweepSilentSubject(latest)
	}
	if paneSweepClosed(latest) || paneSweepReplaced(latest) || (allowNonClosingLoss && paneSweepNonClosingLoss(latest)) {
		return true
	}
	if end.byJob || task == "" {
		return false
	}
	read := s.readTask(ctx, task)
	if read.err != nil {
		return false
	}
	_, eligible := paneSweepTaskEnd(read.status)
	return eligible
}

// paneUnlisted answers a proof failure: a pane no agent row lists is gone for
// real only when `herdr pane list` does not carry it either — then the job is
// reaped as if the close ran. Anything else is the keep reason itself, and an
// unowned pane: the stale count must not treat it as a pane this host failed to
// collect (hk 4919).
func (s *TaskPaneSweeper) paneUnlisted(ctx context.Context, a *App, j Job, task string, end paneSweepEnd, swept SweptPane, reason string) paneSweepClose {
	if reason != "pane_unlisted" {
		return paneSweepUnproven(reason)
	}
	if s.Exclusive != nil {
		defer s.Exclusive()()
	}
	tryCtx, cancel := context.WithCancel(ctx)
	cancel()
	current, unlock, refusal := a.lockUnchangedEnd(tryCtx, j)
	if refusal != "" {
		return paneSweepKept(refusal)
	}
	defer unlock()
	if !s.closeStillEnded(ctx, j, current, task, end, true) || (paneSweepWaitsOnPR(current) && !paneSweepWaitsOnPR(j)) {
		return paneSweepKept("job_changed")
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	if proof := paneOwnershipProof(current, agents); proof != "pane_unlisted" {
		return paneSweepKept("job_changed")
	}
	return s.paneUnlistedHeld(ctx, a, current, task, swept, reason)
}

// finishGonePane finishes a reap whose pane is on record as gone
// (recordPaneSweepPaneGone). It asks nothing of the pane id and closes nothing.
func (s *TaskPaneSweeper) finishGonePane(ctx context.Context, a *App, j Job, task string, end paneSweepEnd, swept SweptPane) paneSweepClose {
	if s.Exclusive != nil {
		defer s.Exclusive()()
	}
	tryCtx, cancel := context.WithCancel(ctx)
	cancel()
	current, unlock, refusal := a.lockUnchangedEnd(tryCtx, j)
	if refusal != "" {
		return paneSweepKept(refusal)
	}
	defer unlock()
	if !s.closeStillEnded(ctx, j, current, task, end, true) {
		return paneSweepKept("job_changed")
	}
	s.reapSweptPaneHeld(ctx, a, current, current, task, end, jobSession{}, false, a.Now())
	return paneSweepClose{swept: swept}
}

func (s *TaskPaneSweeper) paneUnlistedHeld(ctx context.Context, a *App, j Job, task string, swept SweptPane, reason string) paneSweepClose {
	if reason != "pane_unlisted" {
		return paneSweepUnproven(reason)
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return paneSweepUnproven(reason)
	}
	for _, p := range panes {
		if p.Pane == j.Pane {
			return paneSweepUnproven(reason)
		}
	}
	if !a.sameJobOwnerEpoch(j) {
		return paneSweepKept("job_changed")
	}
	var end paneSweepEnd
	if paneSweepReplaced(j) {
		end = paneSweepJobEnd(j, "")
		// A leftover shell's close whose reap is still owed stays quiet.
		if intent, ok := paneSweepEndIntent(j); ok {
			end.leftoverShell, end.endRecorded = intent.leftoverShell, intent.endRecorded
		}
	} else {
		var hasIntent bool
		end, hasIntent = paneSweepEndIntent(j)
		// A takeover's close was issued: its end, and the worktree it keeps,
		// stand until a read shows the task no longer names another job.
		if hasIntent && end.reason == paneSweepTaskRebound {
			holder, kept := s.paneSweepTakeoverHolder(ctx, a, j, task)
			if kept != "" {
				return paneSweepKept(kept)
			}
			end.boundTo, hasIntent = holder, holder != ""
		}
		// Likewise a silent close's, until its task ends or the job is no
		// longer one the rule judges.
		if hasIntent && end.reason == paneSweepSilentReason && !paneSweepSilentSubject(j) {
			hasIntent = false
		} else if hasIntent && end.reason == paneSweepSilentReason {
			read := s.readTask(ctx, task)
			if read.err != nil {
				return paneSweepKept("task_read_failed")
			}
			_, ended := paneSweepTaskEnd(read.status)
			hasIntent = !ended && !read.status.Ended()
			// The node may have stopped between the intent and the hold.
			if hasIntent {
				if err := a.holdSilentWorktree(j, task); err != nil {
					a.warn("worktree of silent job %s cannot be marked to keep; not reaped: %v", j.ID, err)
					return paneSweepKept("worktree_hold_failed")
				}
			}
		}
		if !hasIntent {
			end = paneSweepJobEnd(j, "")
			if task != "" {
				if read := s.readTask(ctx, task); read.err == nil {
					if taskEnd, eligible := paneSweepTaskEnd(read.status); eligible {
						end = taskEnd
					}
				}
			}
		}
	}
	if paneSweepLossNeedsFinal(j) || end.reason == paneSweepSilentReason {
		if reason := a.paneSweepMovedLoss(ctx, j, panes); reason != "" {
			return paneSweepUnproven(reason)
		}
	}
	s.reapSweptPaneHeld(ctx, a, j, j, task, end, jobSession{}, false, a.Now())
	swept.Reason = SweepPaneGone
	return paneSweepClose{swept: swept}
}

// paneStillListed reports that herdr's pane list was read and names pane.
func (a *App) paneStillListed(ctx context.Context, pane string) bool {
	panes, err := a.panes(ctx)
	return err == nil && slices.ContainsFunc(panes, func(p Pane) bool { return p.Pane == pane })
}

// paneSweepMovedLoss checks whether another pane still carries the agent
// before treating the disappearance of its recorded pane ID as a loss.
func (a *App) paneSweepMovedLoss(ctx context.Context, j Job, panes []Pane) string {
	agents, err := a.agents(ctx)
	if err != nil {
		return "herdr_unreadable"
	}
	session := paneRecordedSession(j)
	otherSessions := make(map[string]bool)
	for _, agent := range agents {
		reported := agent.SessionID()
		if agent.Pane == j.Pane || (session != "" && reported == session) {
			return "pane_moved"
		}
		if session != "" && reported != "" {
			otherSessions[agent.Pane] = true
		} else if j.Label != "" && agent.Name == j.Label {
			return "pane_moved"
		}
	}
	for _, pane := range panes {
		if j.Label != "" && (pane.Label == j.Label || pane.Name == j.Label) && !otherSessions[pane.Pane] {
			return "pane_moved"
		}
	}
	return ""
}

// paneSweepLossNeedsFinal judges the job's own end independently of the
// task-derived cleanup reason. A final loss already recorded for the grant
// satisfies the sweep, including a retry before job.reaped.
func paneSweepLossNeedsFinal(j Job) bool {
	return paneSweepOwnLoss(j) && !paneSweepFinalLossRecorded(j, "")
}

// paneSweepOwnLoss checks the latest end, which can change during screen capture.
func paneSweepOwnLoss(j Job) bool {
	return j.Ended == "job.lost" && !j.Reassigned && paneSweepJobEnd(j, "").reason == "job_lost"
}

// reapSweptPaneHeld is reapSweptPane run by a caller that already holds the
// job's end lock and checked that no hub close owns the end.
func (s *TaskPaneSweeper) reapSweptPaneHeld(ctx context.Context, a *App, latest, j Job, task string, end paneSweepEnd, session jobSession, haveSession bool, now time.Time) {
	key := paneSweepKey(j)
	delete(s.idleSince, key)
	delete(s.continuedIdle, key)
	delete(s.endedSince, key)
	ctx = withJobEpoch(ctx, j)
	if haveSession {
		// The pane is already closed; persist its last live usage and skills
		// even when the pending failure snapshot cannot be saved yet.
		_ = a.writeJobSession(ctx, latest, session)
	}
	successor := paneSweepReplacedBy(latest)
	if successor == "" {
		if err := a.recordPaneSweepEndIntent(ctx, latest, end); err != nil {
			a.warn("pane sweep end intent not recorded: %v", err)
		}
		if !s.closedFailure(ctx, a, latest, task) {
			// The pane is gone, but the ledger and its nonterminal job record
			// stay eligible for retry until the failure obligation is final or
			// durable.
			return
		}
	}
	needsFinal := successor == "" && !end.endRecorded && paneSweepLossNeedsFinal(latest)
	jobState := end.state
	if needsFinal {
		jobState = "lost"
	}
	var endReason []string
	switch end.reason {
	case paneSweepTaskRebound:
		endReason = []string{end.reason}
	case paneSweepSilentReason:
		// A job already lost or escalated keeps its own end.
		switch {
		case latest.Terminal:
			endReason = []string{firstNonempty(paneSweepLostReason(latest), "job_lost")}
		case failedEndOf(latest) == "escalated":
			jobState, endReason = "escalated", []string{"escalated"}
		default:
			endReason = []string{end.reason}
		}
	}
	markErr := a.markSweptJob(ctx, latest, jobState, endReason...)
	// No later pass writes a reaped job's record, and one left spawned holds
	// the task's role: a taken-over or silent job, or a leftover shell's close
	// finished for a reopened task, stays until hk has its end.
	if (paneSweepIdleRowOnly(end) || end.awaitHK) && markErr != nil && !errors.Is(markErr, errJobReassigned) && !IsJobOwnerMismatch(markErr) {
		return
	}
	var lossSettledElsewhere bool
	if needsFinal {
		var err error
		lossSettledElsewhere, err = a.settlePaneSweepFinalLoss(ctx, latest, markErr)
		if err != nil {
			a.warn("pane sweep final loss not recorded: %v", err)
			return
		}
	}
	if end.reason == paneSweepSilentReason {
		if err := a.recordPaneSweepSilentLoss(ctx, latest); err != nil {
			a.warn("pane sweep silent loss not recorded: %v", err)
			return
		}
	}
	// Before the quota and the lane are let go: a lost close that cannot be
	// judged stays unreaped, and the next pass judges it again.
	if end.reason == "job_lost" && !end.leftoverShell && successor == "" && !lossSettledElsewhere && !IsJobReassigned(markErr) {
		if err := a.recordPaneSweepPaneGone(ctx, latest); err != nil {
			a.warn("pane of job %s not recorded as gone: %v", latest.ID, err)
		}
		if err := s.announceLostClose(ctx, a, latest, task, end); err != nil {
			a.warn("lost close of job %s not judged; not reaped: %v", latest.ID, err)
			return
		}
	}
	if err := a.releaseQuota(ctx, j); err != nil {
		a.warn("quota retained: %v", err)
	}
	if owner, foreign := a.laneOwnedElsewhere(j); foreign {
		a.warn("lane %s retained: it belongs to machine %s and this host is %s", j.HubLane, j.Machine, owner)
	} else if err := a.removeLane(ctx, j); err != nil {
		a.warn("lane retained: %v", err)
	}
	// Before the reap is on record: a node stopped in between finishes the
	// reap later and sends the same event id again.
	if end.reason == paneSweepSilentReason && successor == "" {
		s.announceSilentClose(ctx, a, latest, task, end)
	}
	reaped := map[string]any{"pane_id": j.Pane, "reason": end.reason}
	if end.leftoverShell {
		reaped["leftover_shell"] = true
	}
	if err := a.event(ctx, j.ID, "job.reaped", reaped); err != nil {
		a.warn("job.reaped not recorded: %v", err)
	} else {
		// hk 3704: the end is on record, so the dir may go at job end.
		// expireEndedJobDirs makes the attempt on this pass and later ones.
		s.queueEndedJobDir(j.ID, a.Now())
	}
	if successor != "" {
		// The successor owns the worktree, the PR and the task: none of them
		// is removed or written to here, and the owner hears once.
		s.info("task worktree kept", "job", latest.ID, "reason", "replaced")
		if !end.leftoverShell {
			a.announceReplacedClose(ctx, latest, successor)
		}
		return
	}
	if end.reason == paneSweepTaskRebound {
		// The work is the other job's: the worktree stays, as a replaced
		// job's does, and the owner hears once.
		s.info("task worktree kept", "job", latest.ID, "reason", end.reason)
		a.announceTakenOverClose(ctx, latest, end.boundTo)
		return
	}
	if end.reason == paneSweepSilentReason {
		s.info("task worktree kept", "job", latest.ID, "reason", end.reason)
		return
	}
	if end.keepWorktree {
		return
	}
	// A successor that ended releases the hand-over refs its branch contains,
	// before its worktree goes (sweep_handover_ref.go, hk 5870).
	s.releaseHandoverRefs(ctx, a, str(latest.Receipt, "cwd"), end)
	s.sweepWorktree(ctx, a, latest, end)
}

// lostCloseStanding answers, after the close of a lost job's pane, whether its
// owner is told to start a successor: a non-empty standing says yes and is what
// the notice says about the task, "" says no, and an error says it could not be
// found out. The task is read first: it alone may fail and the notice still go,
// so every later fact outranks it. A hand-over can be recorded in hk even when
// the local ledger has no successor. The ledger is read last, and its "no" wins
// over a shared job that could not be read.
func (s *TaskPaneSweeper) lostCloseStanding(ctx context.Context, a *App, j Job, task string) (string, error) {
	if task == "" || !paneSweepTaskRole(j) || !paneSweepOwnLoss(j) {
		return "", nil
	}
	read := s.readTask(ctx, task)
	standing := "task state could not be read"
	if read.err == nil {
		if _, ended := paneSweepTaskEnd(read.status); ended || read.status.Ended() {
			return "", nil
		}
		switch read.status.JobID {
		case j.ID:
			standing = "task is still open under job " + j.ID
		case "":
			standing = "task is still open with no job named"
		default:
			return "", nil
		}
	}
	// A record that does not exist is no error: the owner may be told.
	rec, _, sharedErr := a.ExistingJob(ctx, j.ID)
	var owner JobOwner
	if sharedErr == nil {
		if endReasonNamesSuccessor(rec) || str(rec, "state") == "completed" {
			return "", nil
		}
		owner, _, sharedErr = JobOwnerFromRecord(rec)
	}
	if owner != (JobOwner{}) {
		node := a.JobOwnerNode
		if node == "" {
			node, _ = a.nodeID()
		}
		if owner.Node != node || owner.Epoch != j.OwnerEpoch {
			return "", nil
		}
	}
	// A revocation, a successor or a completion can arrive without the job end
	// lock during either read.
	current, err := a.job(j.ID)
	if err != nil {
		return "", fmt.Errorf("ledger: %w", err)
	}
	if !paneSweepOwnLoss(current) || paneSweepReplacedBy(current) != "" || !a.sameJobOwnerEpoch(j) {
		return "", nil
	}
	if sharedErr != nil {
		return "", fmt.Errorf("shared job: %w", sharedErr)
	}
	return standing, nil
}

// announceLostClose sends the lost-close notice when lostCloseStanding says the
// owner is told. Its error is that "could not be found out"; a failed send is
// only a warning.
func (s *TaskPaneSweeper) announceLostClose(ctx context.Context, a *App, j Job, task string, end paneSweepEnd) error {
	standing, err := s.lostCloseStanding(ctx, a, j, task)
	if err != nil || standing == "" {
		return err
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	cwd := str(j.Receipt, "cwd")
	work := "worktree (kept): " + cmp.Or(cwd, "none recorded")
	if sweepJobCheckout(j, cwd) {
		patch := filepath.Join(a.Jobs, j.ID, AbandonedWorktreeFile)
		work = fmt.Sprintf("last working directory: %s; if removed, uncommitted changes are saved in %s", cwd, patch)
	}
	text := fmt.Sprintf("[panewire] closed the pane of lost job %s, task %s, on %s: %s; no successor was started; %s; start a successor from the pushed branch with --parent-job %s; last screen: %s; %s",
		j.ID, task, host, cmp.Or(end.lossReason, "no reason recorded"), standing, j.ID,
		cmp.Or(end.screenAt, "not recorded"), work)
	eventID := fmt.Sprintf("lost-close-%s-%d", j.ID, j.OwnerEpoch)
	r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", cmp.Or(j.Owner, stalePaneFallbackLane), "--type", "blocked",
		"--event-id", eventID, "--inbox-root", filepath.Dir(a.Jobs), "--text", text)
	if err := check(r, "lost close notice"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
		a.warn("lost close notice not sent for job %s: %v", j.ID, err)
	}
	return nil
}

var errPaneSweepLedgerUnreadable = errors.New("pane sweep ownership ledger unreadable")

// endReasonNamesSuccessor reports that the job record says another job took
// this one over.
func endReasonNamesSuccessor(rec map[string]any) bool {
	for _, field := range strings.Fields(str(rec, "end_reason")) {
		key, successor, _ := strings.Cut(field, "=")
		if successor != "" && (key == "replaced_by" || key == "handed_over_to") {
			return true
		}
	}
	return false
}

// settlePaneSweepFinalLoss confirms the shared job record before asking the
// hub to settle it. The hub uses finality to release the task role. A confirmed
// successor or completion rules out a lost-close notice even if a later read fails.
func (a *App) settlePaneSweepFinalLoss(ctx context.Context, j Job, markErr error) (settledElsewhere bool, err error) {
	if errors.Is(markErr, errJobReassigned) {
		return false, nil
	}
	if errors.Is(markErr, errPaneSweepLedgerUnreadable) {
		return false, markErr
	}
	store, err := a.jobStore()
	if err != nil {
		return false, err
	}
	rec, err := store.Get(ctx, j.ID)
	if errors.Is(err, errJobNotFound) {
		return false, a.recordPaneSweepFinalLoss(ctx, j)
	}
	if err != nil {
		return false, err
	}
	state := str(rec, "state")
	if jobRecordClaimable(state) {
		if markErr != nil {
			return false, markErr
		}
		return false, errors.New("handoffkeep job loss is not confirmed")
	}
	if endReasonNamesSuccessor(rec) {
		return true, nil
	}
	if state == "completed" {
		// Row 2b (design-lane decision): completed without done evidence keeps main's no-final behaviour because a final can contradict a completion.
		return true, nil
	}
	if state != "lost" && state != "escalated" {
		return false, nil
	}
	return false, a.recordPaneSweepFinalLoss(ctx, j)
}

// recordPaneSweepFinalLoss publishes the loss through the node's ledger
// relay. The events lock orders it against a successor note or owner grant.
// The event itself is the retry marker if the node stops before job.reaped.
func (a *App) recordPaneSweepFinalLoss(ctx context.Context, j Job) error {
	recorded := errors.New("pane sweep final loss already recorded")
	payload := map[string]any{
		"reason": paneSweepFinalLossReason, "final": true, "pane_id": j.Pane,
		"owner_lane": j.Owner, "owner_epoch": j.OwnerEpoch, "agent_label": j.Label,
	}
	_, err := a.ledger().AppendEventIf(ctx, j.ID, "job.lost", payload, nil, func() error {
		events, err := a.events(j.ID)
		if err != nil {
			return err
		}
		if !a.sameJobOwnerEpoch(j) || paneSweepReplacedBy(Job{Events: events}) != "" {
			return errors.New("job ownership or successor changed during pane sweep")
		}
		if paneSweepFinalLossRecorded(Job{Events: events, OwnerEpoch: j.OwnerEpoch}, "") {
			return recorded
		}
		current, err := foldJob(j.ID, events)
		if err != nil {
			return err
		}
		current.OwnerEpoch = j.OwnerEpoch
		if !paneSweepLossNeedsFinal(current) || current.Pane != j.Pane || current.Label != j.Label ||
			viewLedger(current.Events).Attempt != viewLedger(j.Events).Attempt {
			return errors.New("job no longer ends in the loss being swept")
		}
		return nil
	})
	if errors.Is(err, recorded) {
		return nil
	}
	return err
}

// announceReplacedClose tells the job's owner lane, with one info line keyed
// by the job (so a repeat is one event), that the sweep closed a replaced
// job's pane. A job with no owner lane gets a warning only.
func (a *App) announceReplacedClose(ctx context.Context, j Job, successor string) {
	if j.Owner == "" {
		a.warn("replaced job %s closed without an owner lane to tell", j.ID)
		return
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	text := fmt.Sprintf("[panewire] closed %s (replaced by %s) on %s", j.ID, successor, host)
	r := a.call(ctx, "panewire", ownerInfoEmitArgs(j.Owner, "replaced-close-"+j.ID, filepath.Dir(a.Jobs), text, j.ID, "replaced_close")...)
	if err := check(r, "replaced close notice"); err != nil {
		a.warn("replaced close notice not sent for job %s: %v", j.ID, err)
	}
}

// completedAuthorCloseBasis says what the sweep checked before it closed a
// completed author's pane, for the owner's notice: the open-PR match ran over
// the task's changes and found none (end.prChecked), or it did not run. The
// sweep never checks a --keep job's PRs, and a job with no worktree or no task
// has nothing to check (hk 7510).
func completedAuthorCloseBasis(j Job, end paneSweepEnd) string {
	switch {
	case end.noPR:
		return fmt.Sprintf("no PR recorded, completed %dh ago", int(end.noPRAge/time.Hour))
	case end.prChecked:
		return "no open PR matched its worktree"
	case end.taskRebound:
		return "task bound to another job"
	case j.Keep:
		return "--keep day deadline, open PRs not checked"
	}
	return "no worktree or task, open PRs not checked"
}

// announceCompletedAuthorClose tells the job's owner lane, with one info line
// keyed by the job and its pane (so a repeat is one event), that the sweep
// closed a completed author's pane while its task is live, and where its last
// screen was saved (screenAt, from savePaneScreen). It is sent after `herdr pane close` succeeded, never before: a
// close the proof or herdr refuses leaves the pane open, and the owner must
// not hear it closed. A job with no owner lane gets a warning only.
func (a *App) announceCompletedAuthorClose(ctx context.Context, j Job, task string, end paneSweepEnd, screenAt []string) {
	if j.Owner == "" {
		a.warn("completed author %s closed without an owner lane to tell", j.ID)
		return
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	subject := j.ID
	if task != "" {
		subject += " (task " + task + ")"
	}
	text := fmt.Sprintf("[panewire] closed pane %s of completed author %s on %s: reason=%s, %s; last screen: %s",
		j.Pane, subject, host, end.reason, completedAuthorCloseBasis(j, end), strings.Join(screenAt, " and "))
	eventID := "completed-author-close-" + j.ID + "-" + strings.ReplaceAll(j.Pane, ":", "-")
	r := a.call(ctx, "panewire", ownerInfoEmitArgs(j.Owner, eventID, filepath.Dir(a.Jobs), text, j.ID, "completed_author_close")...)
	if err := check(r, "completed author close notice"); err != nil {
		a.warn("completed author close notice not sent for job %s: %v", j.ID, err)
	}
}

// savePaneScreen keeps the pane's last screen before the close. A screen hk
// stores whole is there alone, but for a completed author's, whose job dir
// keeps a copy too (hk 7498); a screen hk stores only as a cut tail, or
// refuses for its bytes, keeps its whole copy in <job dir>/pane-screen.txt,
// mode 0600, through an os.Root on the job directory, which the job dir's TTL
// removes with the dir. Only a failed pane read, a refused screen's failed
// local write, or an upload hk may still answer is an error: the pane is kept
// and counted screen_save_failed. An hk refusal is permanent for these bytes —
// hk's secret guard names secret_like_content — so it costs one warning and
// the close goes on; the local file is the screen (hk 4904). It returns where
// the screen was saved, for the owner's notice.
func (a *App) savePaneScreen(ctx context.Context, j Job, task string) ([]string, error) {
	r := a.call(ctx, "herdr", "pane", "read", j.Pane)
	if err := check(r, "pane screen"); err != nil {
		return nil, err
	}
	return a.storePaneScreen(ctx, j, task, []byte(r.Out))
}

func (a *App) storePaneScreen(ctx context.Context, j Job, task string, screen []byte) ([]string, error) {
	local := "job dir " + filepath.Join(a.Jobs, j.ID, PaneScreenFile)
	if paneSweepReplaced(j) {
		// The task is the successor's, and a replaced close leaves hk's task
		// alone: the screen stays in the job's directory.
		if err := a.writeLocalPaneScreen(j.ID, screen); err != nil {
			return nil, err
		}
		return []string{local}, nil
	}
	_, err := UploadPaneScreen(ctx, j.ID, task, screen)
	switch {
	case err == nil && len(screen) <= PaneScreenDocMaxBytes:
		at := []string{"hk doc " + PaneScreenDocKey(j.ID)}
		if paneSweepAwaitsPR(j) {
			// A completed author's pane is the one its owner may come back
			// to (hk 7498): its job dir keeps a copy beside hk's whole one.
			// hk holds the screen, so a failed local write does not keep
			// the pane.
			if err := a.writeLocalPaneScreen(j.ID, screen); err != nil {
				a.warn("pane screen of completed author %s kept in hk only: %v", j.ID, err)
			} else {
				at = append(at, local)
			}
		}
		return at, nil
	case err != nil && !paneScreenRefused(err):
		a.warn("pane screen upload failed for job %s; pane kept: %v", j.ID, err)
		return nil, err
	case err != nil:
		a.warn("pane screen refused by hk for job %s; the local copy is the screen: %v", j.ID, err)
	}
	// hk refused the bytes, or stored only a cut tail: the local copy is the
	// whole screen.
	if werr := a.writeLocalPaneScreen(j.ID, screen); werr != nil {
		return nil, werr
	}
	if err != nil {
		return []string{local}, nil
	}
	return []string{"hk doc " + PaneScreenDocKey(j.ID) + " (cut tail)", local}, nil
}

// writeLocalPaneScreen writes the screen to <job dir>/pane-screen.txt, mode
// 0600, through an os.Root on the job directory.
func (a *App) writeLocalPaneScreen(job string, screen []byte) error {
	root, err := os.OpenRoot(filepath.Join(a.Jobs, job))
	if err != nil {
		return err
	}
	defer root.Close()
	return durable.ReplaceFileAtomicallyInRoot(root, PaneScreenFile, screen, 0600)
}

func jobRecordClaimable(state string) bool {
	return state == "claimed" || state == "spawned"
}

// markSweptJob writes the end state to the hk record of a job that never
// reported done: completed for a completed task, lost for a canceled one.
// A record that is already completed, escalated or lost, that hk does not
// hold, or whose job the hub reassigned (checked just before
// the write) is left alone; a failed read or write is a warning plus
// job.record_failed, and the sweep goes on.
func (a *App) markSweptJob(ctx context.Context, j Job, endState string, endReason ...string) error {
	ctx = withJobEpoch(ctx, j)
	store, err := a.jobStore()
	if err != nil {
		a.jobRecordFailed(ctx, j.ID, endState, err)
		return err
	}
	rec, err := store.Get(ctx, j.ID)
	if errors.Is(err, errJobNotFound) {
		return nil
	}
	if err != nil {
		a.jobRecordFailed(ctx, j.ID, endState, err)
		return err
	}
	if !jobRecordClaimable(str(rec, "state")) {
		return nil
	}
	reassigned, err := a.checkHubReassignment(j)
	if err != nil {
		return fmt.Errorf("%w: %w", errPaneSweepLedgerUnreadable, err)
	}
	if reassigned {
		a.warn("job %s swept: the hub reassigned the job; its hk record is left to the new owner", j.ID)
		return errJobReassigned
	}
	fields := map[string]any{"state": endState, "at": a.Now().UTC()}
	if len(endReason) > 0 {
		fields["end_reason"] = endReason[0]
	}
	err = a.putJobRecord(ctx, j.ID, fields)
	if err != nil {
		a.jobRecordFailed(ctx, j.ID, endState, err)
	}
	return err
}

// capturePaneScreen reads the pane's last screen from herdr.
func (a *App) capturePaneScreen(ctx context.Context, j Job) ([]byte, error) {
	r := a.call(ctx, "herdr", "pane", "read", j.Pane)
	if err := check(r, "pane screen"); err != nil {
		return nil, err
	}
	return []byte(r.Out), nil
}

// paneSweepMetricFile is the node_exporter textfile one pass leaves: the
// count of ended-job panes still open on this node, by keep reason. The host
// label comes from Alloy's instance label, not the file.
const paneSweepMetricFile = "panewire_panes.prom"

// paneSweepTextfileDirEnv names the directory Alloy's textfile collector
// scrapes (deploy/alloy/README.md). On Linux Alloy runs as its own user, which
// cannot read the node's 0600 state-dir copy, so a node daemon whose
// environment sets this publishes the same body there at mode 0644.
const paneSweepTextfileDirEnv = "FLEET_TEXTFILE_DIR"

// paneSweepStaleStatus reports that the row herdr lists for the job's pane
// shows not working, the alarm's own status rule (idle or done). It decides
// nothing else: the count's identity test is closeOwnershipProof, the close's
// predicate, so a row the close would take — a recorded session proves the
// pane, whatever its name or tab says — counts whenever its status is the
// alarm's (hk 4919). paneSweepMatches is not the count's test: the close does
// not consult it past the deadline, and using it here would hide a pane whose
// close failed after the row's tab or name drifted.
func paneSweepStaleStatus(j Job, agents []Agent) bool {
	for _, ag := range agents {
		if ag.Pane == j.Pane {
			return slices.Contains(paneSweepIdleStatus, ag.Status)
		}
	}
	return false
}

// stalePanes counts the panes this node still holds for jobs whose own record
// ended at least paneSweepStaleAge ago: the pass's own candidates — so a job
// the sweep never closes is never counted, and the count can reach zero — that
// this pass did not close or keep for a reason that is not a failure
// (excludedJobs: an open PR the author is still working, a live task, another
// agent's row, a pane the close saw reassigned), whose close deadline has
// passed, whose row herdr shows not working, and whose pane the close's
// ownership proof accepts. The job's own end is paneSweepClosed, the pass's end
// predicate: a terminal job that does not close it (a loss with no quota
// hand-over, a job.joined) is judged by its live task and may be kept
// legitimately, which must not latch the alarm. The deadline is the pass's own
// (ownerAge, or a kept pane's day): a hub may order a longer age than the
// alarm's day, and a pane the sweep is still correctly waiting on is not one it
// failed to collect (hk 4919). Ownership is decided by closeOwnershipProof, the
// one predicate closePane uses for the close, so a pane the close refuses is
// never counted; the status rule is the alarm's own (idle/done). It is the
// number the hub alarms on (hk 4904, hk 4919): a host collecting finished
// panes.
func (s *TaskPaneSweeper) stalePanes(a *App, candidates []Job, agents []Agent, now time.Time, ownerAge time.Duration, excludedJobs map[string]bool, swept []SweptPane) int {
	// Only a successful removal or a pane already counted applies across jobs.
	seen := make(map[string]bool)
	for _, pane := range swept {
		seen[pane.Pane] = true
	}
	count := 0
	for _, j := range candidates {
		if !paneSweepClosed(j) || j.At.IsZero() || now.Sub(j.At) < paneSweepStaleAge || excludedJobs[paneSweepKey(j)] || seen[j.Pane] {
			continue
		}
		deadline := ownerAge
		if j.Keep {
			deadline = paneSweepKeepAge
		}
		if now.Sub(s.paneSweepEndAt(j, now)) < deadline {
			continue
		}
		if paneSweepStaleStatus(j, agents) && s.closeOwnershipProof(a, j, agents, now, false) == "" {
			seen[j.Pane] = true
			count++
		}
	}
	return count
}

// reportStalePanes records the pass's stale-pane count for its log line and
// hands it to the node, which publishes it on the heartbeat.
func (s *TaskPaneSweeper) reportStalePanes(open int) {
	s.staleOpen = open
	if s.EndedOpen != nil {
		s.EndedOpen(open)
	}
}

// reportEndedPanes writes the pass's kept-pane counts to the node_exporter
// textfile under the node state dir and logs them. A pass that judged no
// candidate still writes, so a stale reason clears. When the node sets
// FLEET_TEXTFILE_DIR the same body is published there too; the two writes are
// independent, so one failing still leaves the other.
func (s *TaskPaneSweeper) reportEndedPanes(a *App, counts map[string]int) {
	var b strings.Builder
	b.WriteString("# HELP panewire_ended_job_panes_open Panes of ended jobs still open on this node, by keep reason.\n")
	b.WriteString("# TYPE panewire_ended_job_panes_open gauge\n")
	total := 0
	for _, reason := range slices.Sorted(maps.Keys(counts)) {
		fmt.Fprintf(&b, "panewire_ended_job_panes_open{reason=%q} %d\n", reason, counts[reason])
		total += counts[reason]
	}
	s.info("ended job panes open", "open", total, "stale", s.staleOpen, "reasons", fmt.Sprint(counts))
	body := []byte(b.String())
	if stateDir := a.stateDir(); stateDir != "" {
		dir := filepath.Join(stateDir, "metrics")
		if err := os.MkdirAll(dir, 0700); err != nil {
			a.warn("pane metric not written: %v", err)
		} else if err := durable.ReplaceFileAtomically(filepath.Join(dir, paneSweepMetricFile), ".panewire_panes-*.tmp", body, 0600); err != nil {
			a.warn("pane metric not written: %v", err)
		}
	}
	s.publishPaneMetricTextfile(a, body)
}

// publishPaneMetricTextfile publishes the pass's body into FLEET_TEXTFILE_DIR,
// where Alloy's textfile collector reads it as its own user. The state-dir copy
// stays the node's own record. The directory must already exist: a typo warns
// instead of being created. A failed publication warns once per reason and
// never fails the pass.
func (s *TaskPaneSweeper) publishPaneMetricTextfile(a *App, body []byte) {
	dir := strings.TrimSpace(os.Getenv(paneSweepTextfileDirEnv))
	if dir == "" {
		return
	}
	if err := durable.ReplaceFileAtomically(filepath.Join(dir, paneSweepMetricFile), ".panewire_panes-*.tmp", body, 0644); err != nil {
		s.warnTextfileOnce(a, err)
	}
}

// warnTextfileOnce logs a textfile publication failure unless that reason was
// already logged by this sweeper, which lives for the daemon's run. The key is
// the cause, not the message: a missing directory's error names a fresh
// temporary file every pass.
func (s *TaskPaneSweeper) warnTextfileOnce(a *App, err error) {
	reason := "write_failed"
	switch {
	case errors.Is(err, fs.ErrNotExist):
		reason = "dir_missing"
	case errors.Is(err, fs.ErrPermission):
		reason = "dir_unwritable"
	}
	if s.textfileWarned == nil {
		s.textfileWarned = map[string]bool{}
	}
	if s.textfileWarned[reason] {
		return
	}
	s.textfileWarned[reason] = true
	a.warn("pane metric not written to %s (%s): %v", paneSweepTextfileDirEnv, reason, err)
}
