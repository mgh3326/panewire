package panewire

import (
	"context"
	"path/filepath"

	"github.com/mgh3326/panewire/internal/fleet"
)

// worktree.remove `untouched_s` (docs/node-commands.md): a detached worktree of
// any name may go when it is old and nothing uses it.

const (
	nodeWorktreeUntouchedMinS = 86400
	nodeWorktreeUntouchedMaxS = 31536000
)

// nodeWorktreeUntouchedRefusal replaces the mwr- name rule. It answers the
// first guard the worktree at path fails, in this order, or "": a direct child
// of the work root, a touched_at at least untouchedS old, no process using it.
func (client *HubClient) nodeWorktreeUntouchedRefusal(ctx context.Context, git relayCommandRunner, workRoot, path string, untouchedS int64) string {
	if !nodeSamePath(filepath.Dir(fleet.ResolvedPath(path)), workRoot) {
		return nodeRemoveOutsideWorkRoot
	}
	touched, ok := nodeEvidenceTouchedAt(ctx, git, path)
	if !ok {
		return nodeRemoveTouchedUnknown
	}
	if client.nowUTC().Unix()-touched < untouchedS {
		return nodeRemoveTooRecent
	}
	return client.nodeWorktreeProcessRefusal(ctx, path)
}

// nodeWorktreeProcessRefusal scans for a process that uses the worktree. A scan
// that did not finish cannot rule one out.
func (client *HubClient) nodeWorktreeProcessRefusal(ctx context.Context, path string) string {
	inUse, scanError := nodeWorktreeProcessEvidence(ctx, path, client.nodeWorktreeProcessScan)
	switch {
	case inUse:
		return nodeRemoveProcessInUse
	case scanError != "":
		return nodeRemoveProcessScanIncomplete
	}
	return ""
}

// nodeGitWithoutOptionalLocks keeps a git read, status above all, from
// rewriting the index. Its mtime is part of touched_at, so a call that is
// refused must not make the worktree newer.
func nodeGitWithoutOptionalLocks(run relayCommandRunner) relayCommandRunner {
	return func(ctx context.Context, args ...string) ([]byte, error) {
		return run(ctx, append([]string{"--no-optional-locks"}, args...)...)
	}
}
