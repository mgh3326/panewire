package panewire

import (
	"context"
	"path/filepath"
	"strings"
)

// nodeWorktreePinKey names the open checkout descriptor held for the
// snapshot recheck. Only that descriptor of this process is exempt during
// the final scan. Every other descriptor and the node's cwd still count.
type nodeWorktreePinKey struct{}

// nodeWorktreeProcessScanner returns whether a process was seen using the
// worktree and whether the scan could otherwise rule out use.
type nodeWorktreeProcessScanner func(context.Context, string) (inUse, complete bool)

func nodeWorktreeProcessEvidence(ctx context.Context, path string, scan nodeWorktreeProcessScanner) (bool, string) {
	if ctx.Err() != nil {
		return false, nodeEvidenceTimeout
	}
	canonical, err := filepath.EvalSymlinks(path)
	if err != nil {
		return false, nodeEvidenceProcessScanIncomplete
	}
	if scan == nil {
		scan = nodeScanWorktreeProcesses
	}
	inUse, complete := scan(ctx, canonical)
	switch {
	case ctx.Err() != nil:
		return false, nodeEvidenceTimeout
	case inUse:
		return true, ""
	case !complete:
		return false, nodeEvidenceProcessScanIncomplete
	default:
		return false, ""
	}
}

func nodeProcessPathInWorktree(path, tree string) bool {
	return path == tree || strings.HasPrefix(path, strings.TrimSuffix(tree, "/")+"/")
}
