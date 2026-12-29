package fleet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"path"
	"slices"
	"strings"
	"sync"
	"time"
)

// A completed implementer that never had a PR, such as a capture or a study,
// has nothing to wait for: its task binding alone kept its pane for as long as
// nobody closed the task (hk 10036). The sweep closes it paneSweepNoPRAge after
// its newest completion, once every condition in docs/pane-sweep.md
// ("Completed authors without a PR") is proved on the same pass. The hk task is
// left as it is.

// paneSweepNoPRKeep reports why a completed author that its live task names
// keeps its pane: "task_bound" when a condition does not hold,
// "pr_state_unknown" when hk's change list or the worktree's origin could not
// be read, and "" when all hold and the close goes ahead. endAt is the job's
// end as the pass dates it, and now the pass's time. The local conditions come first, so a job they
// keep costs neither the change read nor git.
func (s *TaskPaneSweeper) paneSweepNoPRKeep(ctx context.Context, a *App, j Job, task string, status TaskStatus, endAt, now time.Time, agents []Agent, prs map[string]paneSweepPRRead) string {
	if !paneSweepNoPRAged(endAt, now) || !paneSweepReportPublished(j) || paneSweepJoined(j) ||
		!paneSweepNoPRPaneFree(a, j, agents, now) || status.State == "reviewing" {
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
	case len(read.changes) > 0:
		// A PR in any state: the author's rules are the PR's.
		return "task_bound"
	}
	// hk can miss a PR link, so origin is asked too.
	switch match, ok := paneSweepPullRefMatch(ctx, a, str(j.Receipt, "cwd")); {
	case !ok:
		return "pr_state_unknown"
	case match:
		return "task_bound"
	}
	return ""
}

// paneSweepNoPRCloseTimeout bounds `herdr pane close` while the job's events
// lock is held, under the five seconds `panewire emit` waits for that lock.
const paneSweepNoPRCloseTimeout = 4 * time.Second

// paneSweepNoPRFence takes the job's events lock, the one every ledger writer
// takes, then reads the job again and proves what can change after the
// decision: the age of the newest completion, a join, a working pane and an
// open question. The caller closes the pane and then calls release, so no
// join or re-prompt is written between this read and the close. It must release
// before it writes the ledger. lockCtx is already canceled: the lock is tried
// once, since the sweep never waits while it holds the node command lock. A
// non-empty reason keeps the pane, and then nothing is held.
func (s *TaskPaneSweeper) paneSweepNoPRFence(ctx, lockCtx context.Context, a *App, j Job, task string, end paneSweepEnd, agents []Agent) (release func(), reason string) {
	unlock, err := a.ledger().LockEvents(lockCtx, j.ID)
	if err != nil {
		return nil, "job_changed"
	}
	latest, err := a.job(j.ID)
	switch now := a.Now(); {
	case err != nil:
		reason = "job_unreadable"
	case !s.closeStillEnded(ctx, j, latest, task, end, false):
		reason = "job_changed"
	case !paneSweepNoPRAged(s.paneSweepEndAt(latest, now), now) || paneSweepJoined(latest) ||
		!paneSweepNoPRPaneFree(a, latest, agents, now):
		reason = "task_bound"
	default:
		return sync.OnceFunc(unlock), ""
	}
	unlock()
	return nil, reason
}

func paneSweepNoPRAged(endAt, now time.Time) bool { return now.Sub(endAt) >= paneSweepNoPRAge }

// paneSweepReportPublished reports that hk holds the report of the job's newest
// completion: its job.report_published receipt is in the ledger.
func paneSweepReportPublished(j Job) bool {
	sha := ""
	for _, ev := range ledgerOrder(j.Events) {
		if ev.Kind == "job.completed" {
			sha = paneSweepCompletionDigest(j.ID, ev)
		}
	}
	return sha != "" && publishedDocument(j.Events, sha) != ""
}

// paneSweepCompletionDigest is the sha256 of the report one job.completed
// record of job names, "" when it names none. `done` writes two: its own, with
// a payload, and then the copy `panewire emit` files for the relay, which has
// no payload and names a published report by its hk key (reportDocumentKey).
func paneSweepCompletionDigest(job string, ev Event) string {
	if ev.Payload != nil {
		return str(ev.Payload, "report_sha256")
	}
	sha := strings.TrimSuffix(path.Base(ev.ReportPath), ".md")
	if raw, err := hex.DecodeString(sha); err != nil || len(raw) != sha256.Size || ev.ReportPath != reportDocumentKey(job, sha) {
		return ""
	}
	return sha
}

// paneSweepJoined reports any job.joined record, with or without a PR number.
func paneSweepJoined(j Job) bool {
	return slices.ContainsFunc(j.Events, func(ev Event) bool { return ev.Kind == "job.joined" })
}

// paneSweepNoPRPaneFree reports that the pane's row is not working and the job
// asks no question still unanswered.
func paneSweepNoPRPaneFree(a *App, j Job, agents []Agent, now time.Time) bool {
	return paneSweepReadyToClose(j, agents) && paneSweepNoOpenQuestion(a, j, now)
}

// paneSweepPullRefMatch reports whether a PR ref (refs/pull/<n>/head) on the
// worktree's origin names the worktree's HEAD or its branch tip on origin. One
// ls-remote reads both. ok is false when there is no worktree or a git read
// failed, so the answer is unknown.
func paneSweepPullRefMatch(ctx context.Context, a *App, cwd string) (match, ok bool) {
	if cwd == "" {
		return false, false
	}
	head := a.call(ctx, "git", "-C", cwd, "rev-parse", "HEAD")
	current := a.call(ctx, "git", "-C", cwd, "branch", "--show-current")
	commits := []string{strings.TrimSpace(head.Out)}
	if head.Code != 0 || commits[0] == "" || current.Code != 0 {
		return false, false
	}
	args := []string{"-C", cwd, "ls-remote", "origin", "refs/pull/*/head"}
	branch := ""
	if name := strings.TrimSpace(current.Out); name != "" {
		branch = "refs/heads/" + name
		args = append(args, branch)
	}
	refs := a.call(ctx, "git", args...)
	if refs.Code != 0 {
		return false, false
	}
	pulls := map[string]bool{}
	for _, line := range strings.Split(refs.Out, "\n") {
		sha, ref, _ := strings.Cut(strings.TrimSpace(line), "\t")
		switch {
		case ref == "":
		case ref == branch:
			commits = append(commits, sha)
		case strings.HasPrefix(ref, "refs/pull/") && strings.HasSuffix(ref, "/head"):
			pulls[sha] = true
		}
	}
	return slices.ContainsFunc(commits, func(commit string) bool { return pulls[commit] }), true
}
