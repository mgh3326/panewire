package fleet

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// An implementer that stopped without `panewire done`, or whose job.lost closes
// no pane, keeps its pane while its open task names it. The sweep closes it 48
// hours after its last activity once every condition in docs/pane-sweep.md
// ("Silent jobs") holds (operator decision 661). The hk task is left as it is,
// and the worktree is kept while the task is open
// (silent_worktree_hold.go).

// paneSweepSilentReason is the reason such a job ends with.
const paneSweepSilentReason = "silent"

const (
	// paneSweepSilentAge is how long a job must have had no activity.
	paneSweepSilentAge = 48 * time.Hour
	// paneSweepSilentWarning is how old the owner's stale-pane notice for that
	// activity must be, so a host that slept never closes an unwarned pane.
	paneSweepSilentWarning = stalePaneAge
)

// paneSweepSilence is what a silent close was judged on.
type paneSweepSilence struct {
	activity time.Time // the job's newest activity
	lastKind string    // the kind of its newest ledger event
}

// paneSweepSilentSubject reports a job the rule may judge: the same jobs a
// takeover may, until they are reaped.
func paneSweepSilentSubject(j Job) bool {
	return !j.Reaped && paneSweepTakenOverSubject(j)
}

// paneSweepSilentTask reports that the job's task is open, is not in review
// and names the job.
func paneSweepSilentTask(j Job, status TaskStatus) bool {
	_, ended := paneSweepTaskEnd(status)
	return !ended && !status.Ended() && status.State != "reviewing" && status.JobID == j.ID
}

// paneSweepSilentPR is why a PR keeps the job: "" when its ledger holds no
// join and the task's change list was read and holds no open change.
func (s *TaskPaneSweeper) paneSweepSilentPR(ctx context.Context, j Job, task string, prs map[string]paneSweepPRRead) string {
	if paneSweepJoined(j) {
		return "task_bound"
	}
	read, known := prs[task]
	if !known {
		read = s.readPRs(ctx, task)
		prs[task] = read
	}
	switch {
	case read.err != nil:
		return "pr_state_unknown"
	case paneSweepHasOpenPR(read.changes):
		return "open_pr"
	}
	return ""
}

// paneSweepQuotaReset is the latest reset any quota stop the job announced
// named, zero when it announced none. A later loss or a re-prompt does not
// take the announcement back.
func paneSweepQuotaReset(events []Event) time.Time {
	var latest time.Time
	for _, ev := range events {
		if ev.Kind != "job.lost" || str(ev.Payload, "reason") != "quota_stop" || payloadBool(ev.Payload, "final") {
			continue
		}
		if reset, err := time.Parse(time.RFC3339, str(ev.Payload, "reset_at")); err == nil && reset.After(latest) {
			latest = reset
		}
	}
	return latest
}

// stalePaneCloseKey is the field of a stale-pane record that holds the close
// time its notice named. A record without it warned of no close: an older
// release's, or one sent while the rule did not cover the job.
const stalePaneCloseKey = "close_at"

// paneSweepWarning is the close warning that covers activity: the newest
// activity such a notice named at or after it, and when it was recorded. A
// delivery journal that pruned its newest row leaves the notice's later time
// as the activity, as the stale step reads it (stalePaneToldAt).
func paneSweepWarning(events []Event, activity time.Time) (covered, told time.Time, ok bool) {
	for _, ev := range events {
		if ev.Kind != StalePaneToldKind || str(ev.Payload, stalePaneCloseKey) == "" {
			continue
		}
		at, err := time.Parse(time.RFC3339Nano, str(ev.Payload, "activity_at"))
		if err != nil || at.Unix() < activity.Unix() || ok && !at.After(covered) {
			continue
		}
		covered, told, ok = at, ev.when, true
	}
	if covered.Before(activity) {
		covered = activity
	}
	return covered, told, ok
}

// paneSweepSilentDue judges the job's times: no activity for 48 hours, a
// notice for that activity at least a day old, and no announced quota stop
// whose reset is ahead or less than 48 hours past. A delivery journal that
// cannot be read, or none, proves nothing.
func (s *TaskPaneSweeper) paneSweepSilentDue(ctx context.Context, j Job, now time.Time) (paneSweepSilence, bool) {
	if s.PaneDelivered == nil {
		return paneSweepSilence{}, false
	}
	last, kind := paneLedgerActivity(j.Events)
	// A delivery only moves the activity later, so a job the ledger alone
	// rules out is not looked up in the delivery journals.
	if _, _, warned := paneSweepWarning(j.Events, last); !warned || now.Sub(last) < paneSweepSilentAge {
		return paneSweepSilence{}, false
	}
	at, delivered, err := s.PaneDelivered(ctx, j.Pane)
	if err != nil {
		return paneSweepSilence{}, false
	}
	if delivered && at.After(last) {
		last = at
	}
	activity, told, warned := paneSweepWarning(j.Events, last)
	if !warned || now.Sub(activity) < paneSweepSilentAge || now.Sub(told) < paneSweepSilentWarning {
		return paneSweepSilence{}, false
	}
	if reset := paneSweepQuotaReset(j.Events); !reset.IsZero() && now.Sub(reset) < paneSweepSilentAge {
		return paneSweepSilence{}, false
	}
	return paneSweepSilence{activity: activity.UTC(), lastKind: kind}, true
}

// paneSweepSilentOwnAgent reports that the row under the job's pane is still its
// own agent, so a silent close herdr never answered did not land. It takes two
// rows the ownership proof refuses: with a recorded session, a row of the
// recorded harness kind with the job's name, the same non-empty tab and a
// non-empty conversation id, in any status; with no recorded session, the
// job's name and tab in any status. It only withdraws that close; it allows
// none.
func paneSweepSilentOwnAgent(j Job, agents []Agent) bool {
	ag, _ := paneAgentRow(agents, j.Pane)
	switch paneOwnershipProof(j, agents) {
	case "":
		return true
	case "session_mismatch":
		harness, _ := j.Receipt["harness_session"].(map[string]any)
		return ag.Kind != "" && ag.Kind == str(harness, "kind") &&
			ag.Name == j.Label && j.Tab != "" && ag.Tab == j.Tab &&
			strings.TrimSpace(agentSessionID(ag)) != ""
	case "session_unrecorded":
		return ag.Name == j.Label && (j.Tab == "" || ag.Tab == j.Tab)
	}
	return false
}

// paneSweepSilentPaneLeft reports that the job's pane is idle or done and the
// ordinary close's ownership proof holds. An open question does not hold it.
func (s *TaskPaneSweeper) paneSweepSilentPaneLeft(a *App, j Job, agents []Agent, now time.Time, continued bool) bool {
	return s.idle(j, agents) && s.closeOwnershipProof(a, j, agents, now, continued) == ""
}

func paneSweepSilentEnd(taskState string, silence paneSweepSilence) paneSweepEnd {
	return paneSweepEnd{
		state: "lost", reason: paneSweepSilentReason, taskState: taskState, byJob: true,
		// The task is open, so the work stays; a job already lost keeps its end.
		keepWorktree: true, endRecorded: true,
		silentActivity: silence.activity, silentKind: silence.lastKind,
	}
}

// paneSweepSilentFence checks the job's times and its pane again right before
// the close, under the locks the takeover's fence holds, and records that the
// worktree is to be kept. The caller closes the pane and then calls release. A
// non-empty reason keeps the pane, and then nothing is held.
func (s *TaskPaneSweeper) paneSweepSilentFence(ctx, lockCtx context.Context, a *App, j Job, task string, end paneSweepEnd, continued bool) (latest Job, release func(), reason string) {
	readCtx, cancel := context.WithTimeout(ctx, paneSweepNoPRCloseTimeout)
	defer cancel()
	read := s.readTask(readCtx, task)
	if read.err != nil {
		return Job{}, nil, "task_read_failed"
	}
	if !paneSweepSilentTask(j, read.status) {
		return Job{}, nil, "job_changed"
	}
	agents, err := a.agents(ctx)
	if err != nil {
		return Job{}, nil, "herdr_unreadable"
	}
	return s.paneSweepIntentFence(ctx, lockCtx, a, j, end, func(latest Job) string {
		now := a.Now()
		silence, due := s.paneSweepSilentDue(readCtx, latest, now)
		if !due || !silence.activity.Equal(end.silentActivity) || paneSweepJoined(latest) ||
			!s.closeStillEnded(ctx, j, latest, task, end, false) || !s.paneSweepSilentPaneLeft(a, latest, agents, now, continued) {
			return "job_changed"
		}
		if err := a.holdSilentWorktree(latest, task); err != nil {
			a.warn("worktree of silent job %s cannot be marked to keep; pane kept: %v", latest.ID, err)
			return "worktree_hold_failed"
		}
		return ""
	})
}

// recordPaneSweepSilentLoss ends a live job as lost with the reason silent. The
// record names the owner lane, epoch and agent label, without which the node
// does not relay it; a job hk holds completed or another job took over is not
// announced, as for a failed spawn. A job that has an end by now keeps it, and
// a standing escalation is one.
func (a *App) recordPaneSweepSilentLoss(ctx context.Context, j Job) error {
	if j.Terminal {
		return nil
	}
	store, err := a.jobStore()
	if err != nil {
		return err
	}
	rec, err := store.Get(ctx, j.ID)
	if err != nil && !errors.Is(err, errJobNotFound) {
		return err
	}
	payload := map[string]any{
		"reason": paneSweepSilentReason, "final": true, "pane_id": j.Pane,
		"owner_epoch": j.OwnerEpoch, "agent_label": j.Label,
	}
	if str(rec, "state") != "completed" && !endReasonNamesSuccessor(rec) {
		payload["owner_lane"] = j.Owner
	}
	ended := errors.New("job already has an end")
	_, err = a.ledger().AppendEventIf(ctx, j.ID, "job.lost", payload, nil, func() error {
		events, err := a.events(j.ID)
		if err != nil {
			return err
		}
		if view := viewLedger(events); view.Ended != "" || view.Revoked || failedEndOf(Job{Events: events}) == "escalated" {
			return ended
		}
		if !a.sameJobOwnerEpoch(j) || viewLedger(events).Attempt != viewLedger(j.Events).Attempt || paneSweepReplacedBy(Job{Events: events}) != "" {
			return errors.New("job ownership, attempt or successor changed during pane sweep")
		}
		return nil
	})
	if errors.Is(err, ended) {
		return nil
	}
	return err
}

// announceSilentClose tells the job's owner lane, operator-desk when it names
// none, what was closed and where its work is. The event id names the activity,
// so a repeat is one event.
func (s *TaskPaneSweeper) announceSilentClose(ctx context.Context, a *App, j Job, task string, end paneSweepEnd) {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	earlier := ""
	if reason := paneSweepLostReason(j); reason != "" {
		earlier = ", earlier job.lost: " + reason
	}
	harness, _ := j.Receipt["harness_session"].(map[string]any)
	standing := "state could not be read"
	if read := s.readTask(ctx, task); read.err == nil {
		switch _, ended := paneSweepTaskEnd(read.status); {
		case ended || read.status.Ended():
			standing = "has ended"
		case read.status.JobID != "" && read.status.JobID != j.ID:
			standing = "now names job " + read.status.JobID
		default:
			standing = "is still open with no job working on it"
		}
	}
	text := fmt.Sprintf("[panewire] closed the pane of silent job %s, task %s, on %s: %d hours of silence, last event %s%s; last screen: %s; worktree (kept): %s; harness %s, session %s; the task %s",
		j.ID, task, host, int(a.Now().Sub(end.silentActivity)/time.Hour), end.silentKind, earlier,
		cmp.Or(end.screenAt, "not recorded"), cmp.Or(str(j.Receipt, "cwd"), "none recorded"),
		cmp.Or(str(harness, "kind"), "not recorded"), cmp.Or(paneRecordedSession(j), "not recorded"), standing)
	eventID := fmt.Sprintf("silent-close-%s-%d", j.ID, end.silentActivity.Unix())
	r := a.call(ctx, "panewire", "emit", "--kind", "lane.event", "--lane", cmp.Or(j.Owner, stalePaneFallbackLane), "--type", "findings",
		"--event-id", eventID, "--inbox-root", filepath.Dir(a.Jobs), "--text", text)
	if err := check(r, "silent close notice"); err != nil && !strings.Contains(r.Err, "duplicate event_id") {
		a.warn("silent close notice not sent for job %s: %v", j.ID, err)
	}
}

// silentCloseWarning is what a stale-pane notice adds for a job the rule will
// close: when, and what restarts the time. unread says hk could not answer
// whether the rule applies, so the sentence states its conditions. The sentence
// is "" for every other job.
func (s *TaskPaneSweeper) silentCloseWarning(ctx context.Context, a *App, id string, activity, now time.Time) (sentence string, closeAt time.Time, unread bool) {
	j, err := a.job(id)
	if err != nil || !paneSweepCandidate(j) || !paneSweepSilentSubject(j) {
		return "", time.Time{}, false
	}
	if _, failed := failedSpawnOf(j); failed {
		return "", time.Time{}, false
	}
	listed, unread := s.paneSweepSilentListed(ctx, a, j)
	if !listed && !unread {
		return "", time.Time{}, false
	}
	// The latest of the three waits paneSweepSilentDue applies.
	closeAt = activity.Add(paneSweepSilentAge)
	if warned := now.Add(paneSweepSilentWarning); warned.After(closeAt) {
		closeAt = warned
	}
	if reset := paneSweepQuotaReset(j.Events); !reset.IsZero() && reset.Add(paneSweepSilentAge).After(closeAt) {
		closeAt = reset.Add(paneSweepSilentAge)
	}
	subject := "The sweep closes this pane"
	if unread {
		subject = "hk could not be read; if its task is open, not reviewing, names this job and has no open PR, the sweep closes this pane"
	}
	closeAt = closeAt.UTC()
	return fmt.Sprintf(". %s at %s; a prompt to the pane restarts the time", subject, closeAt.Format(time.RFC3339)), closeAt, unread
}

// paneSweepSilentListed answers conditions 1 to 3 for a subject. unread says
// that its task or change list could not be read.
func (s *TaskPaneSweeper) paneSweepSilentListed(ctx context.Context, a *App, j Job) (listed, unread bool) {
	if paneSweepJoined(j) {
		return false, false
	}
	task := j.Task
	if task == "" {
		var err error
		if task, err = s.inheritedTask(ctx, a, j, map[string]paneSweepInherited{}); err != nil {
			return false, true
		}
	}
	if task == "" {
		return false, false
	}
	read := s.readTask(ctx, task)
	if read.err != nil {
		return false, true
	}
	if !paneSweepSilentTask(j, read.status) {
		return false, false
	}
	switch s.paneSweepSilentPR(ctx, j, task, map[string]paneSweepPRRead{}) {
	case "":
		return true, false
	case "pr_state_unknown":
		return false, true
	}
	return false, false
}
