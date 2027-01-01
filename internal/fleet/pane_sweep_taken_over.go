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
	// An ended task keeps the rules for ended tasks, also one in a state the
	// sweep writes no end for (TaskStatus.Ended).
	if status.Ended() || !paneSweepTakenOverSubject(j) || bound == "" || bound == j.ID || !s.paneSweepTakenOverLeft(ctx, a, j, agents, now) {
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

// paneSweepTakeoverHolder reads the job's task again and names the job that
// holds it now, one that is neither j nor its ancestor: "" with no kept reason
// means no takeover holds. An unread task, one the job's chain does not name,
// or a chain that does not resolve keeps the job.
func (s *TaskPaneSweeper) paneSweepTakeoverHolder(ctx context.Context, a *App, j Job, task string) (holder, kept string) {
	if task == "" {
		return "", "task_read_failed"
	}
	ctx, cancel := context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
	defer cancel()
	read := s.readTask(ctx, task)
	if read.err != nil {
		return "", "task_read_failed"
	}
	bound := read.status.JobID
	if bound == "" || bound == j.ID {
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
		// The node's own notes and the sweep's intent say nothing of the job's use. A
		// withdrawn intent does count, so a refused close waits before it is
		// tried again.
		own := NodeNoteKind(ev.Kind) || ev.Kind == paneSweepEndIntentKind && !payloadBool(ev.Payload, "cancelled")
		return !own && now.Sub(ev.when) < paneSweepTakenOverAge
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
// binding and the chain are read first, since they may ask hk, and the agent
// rows after them, so a pane that went to work during those reads is seen. The
// end intent is recorded next: a node stopped after the close finishes the reap
// from it (finishTakenOver), and a refusal from here on withdraws it. Then, with the pane held against a new delivery
// and the job's events lock held as paneSweepNoPRFence holds it, the job, the
// row, the question and the activity are judged. The caller closes the pane and
// then calls release. It returns the job as read under the lock. A non-empty
// reason keeps the pane, and then nothing is held.
func (s *TaskPaneSweeper) paneSweepTakenOverFence(ctx, lockCtx context.Context, a *App, j Job, task string, end paneSweepEnd, continued bool) (latest Job, release func(), reason string) {
	readCtx, cancel := context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
	defer cancel()
	read := s.readTask(readCtx, task)
	if read.err != nil {
		return Job{}, nil, "task_read_failed"
	}
	if _, ended := paneSweepTaskEnd(read.status); ended || read.status.Ended() || read.status.JobID != end.boundTo {
		return Job{}, nil, "job_changed"
	}
	if ancestor, err := s.boundToAncestor(readCtx, a, j, end.boundTo); err != nil {
		return Job{}, nil, "pr_state_unknown"
	} else if ancestor {
		return Job{}, nil, "job_changed"
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return Job{}, nil, "herdr_unreadable"
	}
	return s.paneSweepIntentFence(ctx, lockCtx, a, j, end, func(latest Job) string {
		if !s.closeStillEnded(ctx, j, latest, task, end, false) ||
			s.closeOwnershipProof(a, latest, agents, a.Now(), continued) != "" ||
			!s.paneSweepTakenOverLeft(readCtx, a, latest, agents, a.Now()) {
			return "job_changed"
		}
		return ""
	})
}

// paneSweepIntentFence records the end intent, so a node stopped after the
// close finishes the reap from it, holds the pane against a new delivery, takes
// the job's events lock and reads the job again for judge. The caller closes
// the pane and then calls release. A non-empty reason from judge, or a step that
// failed, keeps the pane: the intent is withdrawn and nothing is held.
func (s *TaskPaneSweeper) paneSweepIntentFence(ctx, lockCtx context.Context, a *App, j Job, end paneSweepEnd, judge func(latest Job) string) (latest Job, release func(), reason string) {
	seen, err := a.job(j.ID)
	if err != nil {
		return Job{}, nil, "job_unreadable"
	}
	if err := a.recordPaneSweepEndIntent(ctx, seen, end); err != nil {
		a.warn("pane sweep end intent not recorded: %v", err)
		return Job{}, nil, "job_changed"
	}
	freePane := func() {}
	if s.PaneHold != nil {
		free, ok := s.PaneHold(j.Pane)
		if !ok {
			a.cancelPaneSweepEndIntent(ctx, seen)
			return Job{}, nil, "job_changed"
		}
		freePane = free
	}
	unlock, err := a.ledger().LockEvents(lockCtx, j.ID)
	if err != nil {
		freePane()
		a.cancelPaneSweepEndIntent(ctx, seen)
		return Job{}, nil, "job_changed"
	}
	release = sync.OnceFunc(func() { unlock(); freePane() })
	if latest, err = a.job(j.ID); err != nil {
		reason = "job_unreadable"
	} else if reason = judge(latest); reason == "" {
		return latest, release, ""
	}
	release()
	a.cancelPaneSweepEndIntent(ctx, seen)
	return Job{}, nil, reason
}

// finishTakenOver reaps a taken-over job whose pane is gone, from the intent
// recorded before its close (paneSweepEndIntent names the current attempt and
// owner grant only). The pane must be gone from both listings, and the task,
// read under the end lock right before the reap, must still name another job.
// A record that cannot be written leaves the job for the next pass.
func (s *TaskPaneSweeper) finishTakenOver(ctx context.Context, a *App, j Job, task string, end paneSweepEnd) paneSweepClose {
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
	if !s.closeStillEnded(ctx, j, current, task, end, false) {
		return paneSweepKept("job_changed")
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	if paneOwnershipProof(current, agents) != "pane_unlisted" {
		return paneSweepKept("job_changed")
	}
	panes, err := a.panes(ctx)
	if err != nil {
		return paneSweepKept("herdr_unreadable")
	}
	if slices.ContainsFunc(panes, func(p Pane) bool { return p.Pane == current.Pane }) {
		return paneSweepUnproven("pane_unlisted")
	}
	if reason := a.paneSweepMovedLoss(ctx, current, panes); reason != "" {
		return paneSweepUnproven(reason)
	}
	holder, kept := s.paneSweepTakeoverHolder(ctx, a, current, task)
	if kept != "" {
		return paneSweepKept(kept)
	}
	if holder == "" {
		return paneSweepKept("job_changed")
	}
	end.boundTo = holder
	if !a.sameJobOwnerEpoch(current) {
		return paneSweepKept("job_changed")
	}
	s.reapSweptPaneHeld(ctx, a, current, current, task, end, jobSession{}, false, a.Now())
	if after, err := a.job(j.ID); err != nil || !after.Reaped {
		return paneSweepKept("reap_unfinished")
	}
	return paneSweepClose{swept: SweptPane{Job: j.ID, Pane: j.Pane, Role: paneSweepRole(j), Reason: SweepPaneGone}}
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
