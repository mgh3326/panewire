package panewire

import (
	"context"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/cmdoutput"
)

// stallPushedOrderLimit is how long after an order's first delivery a completed
// job's pane is left unexamined when its author already handled that order: it
// pushed since the order, or the order is a blocked-head notice for a commit the
// author has moved past. The examination then runs as it always did
// (docs/config.md, completed jobs).
const stallPushedOrderLimit = 4 * time.Hour

// stallPushedOrderGitTimeout bounds all local git reads of one handled-order
// check together, in wall-clock time.
const stallPushedOrderGitTimeout = 5 * time.Second

// stallReasonPushedSinceOrder and stallReasonBlockedNoticeOlderHead are the
// reasons of the one INFO line a handled-order skip writes.
const (
	stallReasonPushedSinceOrder       = "pushed_since_order"
	stallReasonBlockedNoticeOlderHead = "blocked_notice_for_older_head"
)

// stallGitRead runs one read-only git command in dir and returns its stdout.
// core.fsmonitor is off so a repository's fsmonitor hook never runs, and the
// repository-location variables are dropped so -C names the only repository read.
func stallGitRead(ctx context.Context, dir string, args ...string) ([]byte, error) {
	full := append([]string{"-C", dir, "-c", "core.fsmonitor=false"}, args...)
	cmd := exec.CommandContext(ctx, "git", full...)
	cmd.Env = withoutGitLocationEnv(os.Environ())
	out, _, err := cmdoutput.Run(cmd)
	return out, err
}

// gitReader is the manager's local git reader, stallGitRead unless a test set one.
func (m *stallSafetyManager) gitReader() func(context.Context, string, ...string) ([]byte, error) {
	if m.gitRead == nil {
		return stallGitRead
	}
	return m.gitRead
}

// handledOrderReason names why a completed job's pane waits on an order its
// author already handled, or returns "" when the pane is examined as before. The
// pushed check and the blocked-notice check share one wall-clock budget of local
// git reads, so a slow repository delays neither past it.
func (m *stallSafetyManager) handledOrderReason(ctx context.Context, job HubActiveJob, agent HerdrAgentState, orderAt time.Time) string {
	timeout := m.pushedGitTimeout
	if timeout <= 0 {
		timeout = stallPushedOrderGitTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if m.pushedSinceOrder(ctx, agent.CWD, orderAt) {
		return stallReasonPushedSinceOrder
	}
	if m.blockedNoticeForOlderHead(ctx, job, agent, orderAt) {
		return stallReasonBlockedNoticeOlderHead
	}
	return ""
}

// pushedSinceOrder reports whether the author on the pane pushed since the order
// was first delivered at orderAt: in the worktree at dir, HEAD equals the
// branch's upstream tracking ref and HEAD's committer time, at whole seconds, is
// not before orderAt. It reads local state only. Any failed or slow read, and an
// empty dir, answer false, so the pane is examined as before.
func (m *stallSafetyManager) pushedSinceOrder(ctx context.Context, dir string, orderAt time.Time) bool {
	head, ok := m.pushedHead(ctx, dir)
	if !ok {
		return false
	}
	committed, ok := m.commitTime(ctx, dir, head)
	return ok && !committed.Before(orderAt.Truncate(time.Second))
}

// pushedHead returns HEAD of the worktree at dir when it equals the branch's
// upstream tracking ref. ok is false for an empty dir, a failed read, no upstream
// and a HEAD that is not pushed.
func (m *stallSafetyManager) pushedHead(ctx context.Context, dir string) (head string, ok bool) {
	if dir == "" {
		return "", false
	}
	gitRead := m.gitReader()
	headOut, err := gitRead(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return "", false
	}
	// The comparison and the commit time both name this one commit: a HEAD
	// that moves between the reads must not be dated as if it were compared.
	head = strings.TrimSpace(string(headOut))
	upstream, err := gitRead(ctx, dir, "rev-parse", "--verify", "--quiet", "@{upstream}")
	if err != nil || strings.TrimSpace(string(upstream)) != head {
		return "", false
	}
	return head, true
}

// commitTime is the committer time of rev in dir, at whole seconds.
func (m *stallSafetyManager) commitTime(ctx context.Context, dir, rev string) (time.Time, bool) {
	stamp, err := m.gitReader()(ctx, dir, "log", "-1", "--format=%ct", rev)
	if err != nil {
		return time.Time{}, false
	}
	committed, err := strconv.ParseInt(strings.TrimSpace(string(stamp)), 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(committed, 0), true
}

// logOrderSkip writes the INFO line of a handled-order skip once per order and
// reason: a job keeps the order time it last logged, so a newer order logs again.
func (m *stallSafetyManager) logOrderSkip(job, pane string, orderAt time.Time, reason string) {
	m.confirmMu.Lock()
	if m.pushedLogged == nil {
		m.pushedLogged = map[string]time.Time{}
	}
	if logged, ok := m.pushedLogged[job]; ok && logged.Equal(orderAt) {
		m.confirmMu.Unlock()
		return
	}
	m.pushedLogged[job] = orderAt
	m.confirmMu.Unlock()
	m.logger.Info("stall safety kept pane waiting on an order its author already handled", "job", job, "pane", pane, "reason", reason)
}
