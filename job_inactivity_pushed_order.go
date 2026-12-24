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
// job's pane is left unexamined when its author pushed since that order. The
// examination then runs as it always did (docs/config.md, completed jobs).
const stallPushedOrderLimit = 4 * time.Hour

// stallPushedOrderGitTimeout bounds all local git reads of one pushed check
// together, in wall-clock time.
const stallPushedOrderGitTimeout = 5 * time.Second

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

// pushedSinceOrder reports whether the author on the pane pushed since the order
// was first delivered at orderAt: in the worktree at dir, HEAD equals the
// branch's upstream tracking ref and HEAD's committer time, at whole seconds, is
// not before orderAt. It reads local state only. Any failed or slow read, and an
// empty dir, answer false, so the pane is examined as before.
func (m *stallSafetyManager) pushedSinceOrder(ctx context.Context, dir string, orderAt time.Time) bool {
	if dir == "" {
		return false
	}
	gitRead, timeout := m.gitRead, m.pushedGitTimeout
	if gitRead == nil {
		gitRead = stallGitRead
	}
	if timeout <= 0 {
		timeout = stallPushedOrderGitTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	headOut, err := gitRead(ctx, dir, "rev-parse", "HEAD")
	if err != nil {
		return false
	}
	// The comparison and the commit time both name this one commit: a HEAD
	// that moves between the reads must not be dated as if it were compared.
	head := strings.TrimSpace(string(headOut))
	upstream, err := gitRead(ctx, dir, "rev-parse", "--verify", "--quiet", "@{upstream}")
	if err != nil || strings.TrimSpace(string(upstream)) != head {
		return false
	}
	stamp, err := gitRead(ctx, dir, "log", "-1", "--format=%ct", head)
	if err != nil {
		return false
	}
	committed, err := strconv.ParseInt(strings.TrimSpace(string(stamp)), 10, 64)
	if err != nil {
		return false
	}
	return !time.Unix(committed, 0).Before(orderAt.Truncate(time.Second))
}

// logPushedOrderSkip writes the pushed-order INFO line once per order: a job
// keeps the order time it last logged, so a newer order logs again.
func (m *stallSafetyManager) logPushedOrderSkip(job, pane string, orderAt time.Time) {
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
	m.logger.Info("stall safety kept pane waiting on a pushed order", "job", job, "pane", pane, "reason", "pushed_since_order")
}
