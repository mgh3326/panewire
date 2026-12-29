package fleet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"time"
)

// An implementer whose task a new job took over without a job.replaced has no
// end record: it is live, or its job.lost does not close a pane, and its task's
// refs.job_id names the other job. The sweep closes its pane once every
// condition in docs/pane-sweep.md ("Task taken over") holds. The other job owns
// the work, so no quota stop holds the pane and the worktree is left as a
// replaced job's is.

// paneSweepTaskRebound is the reason such a job ends with.
const paneSweepTaskRebound = "task_rebound"

// paneSweepTakenOverAge is how long the ledger and the pane's deliveries must
// have been quiet.
const paneSweepTakenOverAge = time.Hour

// paneSweepTakenOverSubject reports a job the rule may judge.
func paneSweepTakenOverSubject(j Job) bool {
	return !j.Keep && !paneSweepReplaced(j) && paneSweepTaskRole(j) && (!j.Terminal || paneSweepNonClosingLoss(j))
}

// paneSweepTakenOver judges a subject against its task as read on this pass.
// holder is the job that took the task, "" when the rule does not apply; kept
// is why the job's chain could not be judged.
func (s *TaskPaneSweeper) paneSweepTakenOver(ctx context.Context, a *App, j Job, status TaskStatus, agents []Agent, now time.Time) (holder, kept string) {
	bound := status.JobID
	if !paneSweepTakenOverSubject(j) || bound == "" || bound == j.ID || !s.paneSweepTakenOverLeft(ctx, a, j, agents, now) {
		return "", ""
	}
	switch ancestor, err := s.boundToAncestor(ctx, a, j, bound); {
	case err != nil:
		return "", "pr_state_unknown"
	case ancestor:
		return "", ""
	}
	return bound, ""
}

// paneSweepTakenOverLeft reports that the job's pane is left: its row is idle
// or done, it asks no open question, and neither the ledger nor the node's
// delivery journals show activity in the last paneSweepTakenOverAge. A journal
// that cannot be read, or none, proves nothing.
func (s *TaskPaneSweeper) paneSweepTakenOverLeft(ctx context.Context, a *App, j Job, agents []Agent, now time.Time) bool {
	idle := slices.ContainsFunc(agents, func(ag Agent) bool {
		return paneSweepMatches(j, ag) && slices.Contains(paneSweepIdleStatus, ag.Status)
	})
	recent := slices.ContainsFunc(j.Events, func(ev Event) bool {
		return ev.Kind != StalePaneToldKind && now.Sub(ev.when) < paneSweepTakenOverAge
	})
	if !idle || recent || s.PaneDelivered == nil || !paneSweepNoOpenQuestion(a, j, now) {
		return false
	}
	at, ok, err := s.PaneDelivered(ctx, j.Pane)
	return err == nil && (!ok || now.Sub(at) >= paneSweepTakenOverAge)
}

func paneSweepTakenOverEnd(taskState, holder string) paneSweepEnd {
	return paneSweepEnd{
		state: "lost", reason: paneSweepTaskRebound, taskState: taskState,
		byJob: true, taskRebound: true, boundTo: holder,
	}
}

// paneSweepTakenOverFence checks the rule again right before the close. The
// binding and the chain are read first, since they may ask hk; then, with the
// job's events lock held as paneSweepNoPRFence holds it, the job, the row, the
// question and the activity. The caller closes the pane and then calls release.
// A non-empty reason keeps the pane, and then nothing is held.
func (s *TaskPaneSweeper) paneSweepTakenOverFence(ctx, lockCtx context.Context, a *App, j Job, task string, end paneSweepEnd, agents []Agent) (release func(), reason string) {
	readCtx, cancel := context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
	defer cancel()
	read := s.readTask(readCtx, task)
	if read.err != nil {
		return nil, "task_read_failed"
	}
	if _, ended := paneSweepTaskEnd(read.status); ended || read.status.JobID != end.boundTo {
		return nil, "job_changed"
	}
	if ancestor, err := s.boundToAncestor(readCtx, a, j, end.boundTo); err != nil {
		return nil, "pr_state_unknown"
	} else if ancestor {
		return nil, "job_changed"
	}
	unlock, err := a.ledger().LockEvents(lockCtx, j.ID)
	if err != nil {
		return nil, "job_changed"
	}
	latest, err := a.job(j.ID)
	switch {
	case err != nil:
		reason = "job_unreadable"
	case !s.closeStillEnded(ctx, j, latest, task, end, false) ||
		!s.paneSweepTakenOverLeft(readCtx, a, latest, agents, a.Now()):
		reason = "job_changed"
	default:
		return sync.OnceFunc(unlock), ""
	}
	unlock()
	return nil, reason
}

// announceTakenOverClose tells the job's owner lane, in the form of the
// replaced close's line, which job holds the task.
func (a *App) announceTakenOverClose(ctx context.Context, j Job, holder string) {
	if j.Owner == "" {
		a.warn("job %s closed as taken over without an owner lane to tell", j.ID)
		return
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	text := fmt.Sprintf("[panewire] closed %s (task taken over by %s) on %s", j.ID, holder, host)
	r := a.call(ctx, "panewire", ownerInfoEmitArgs(j.Owner, "rebound-close-"+j.ID, filepath.Dir(a.Jobs), text, j.ID, "rebound_close")...)
	if err := check(r, "taken-over close notice"); err != nil {
		a.warn("taken-over close notice not sent for job %s: %v", j.ID, err)
	}
}
