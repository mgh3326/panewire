package fleet

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
)

// The job dir gate's last condition (hk 11784, operator decision 662,
// docs/job-dir-ttl.md "The delete gate"): a finished job's dir that holds a
// git work copy or a work file is kept, whatever hk confirms of it.
// jobDirShapeOfIgnoringEvents finds both as it walks the dir.

// jobDirWorkExtensions are the name endings of a work file, a model or a
// patch, in lower case.
var jobDirWorkExtensions = []string{".fbx", ".blend", ".glb", ".zip", ".patch", ".diff"}

func jobDirWorkFile(name string) bool {
	return slices.Contains(jobDirWorkExtensions, strings.ToLower(filepath.Ext(name)))
}

// A clean worktree leaves only comments and empty lines (saveAbandonedWorktree).
// Keep the file on any doubt, including a replacement since the walk statted it.
func headerOnlyWorktreePatch(path string, walked os.FileInfo) bool {
	const limit = 4096
	if walked.Size() > limit {
		return false
	}
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK, 0)
	if err != nil {
		return false
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() || !os.SameFile(walked, info) || info.Size() != walked.Size() {
		return false
	}
	body, err := io.ReadAll(io.LimitReader(f, limit+1))
	if err != nil || int64(len(body)) != info.Size() || !bytes.HasPrefix(body, []byte("# panewire abandoned worktree ")) {
		return false
	}
	for line := range bytes.SplitSeq(body, []byte("\n")) {
		if len(line) != 0 && line[0] != '#' {
			return false
		}
	}
	return true
}

// jobDirWorkReasons are why the condition keeps the dir of job id with shape
// s, in the order the gate names them. In a mwr- job's dir a top-level
// abandoned-worktree.patch does not count: a tool writes it and can rebuild it.
func jobDirWorkReasons(id string, s jobDirShape) []string {
	var reasons []string
	if s.workCopy {
		reasons = append(reasons, "work-copy")
	}
	if s.hasWorkFiles(id) {
		reasons = append(reasons, "work-files")
	}
	return reasons
}

func (s jobDirShape) hasWorkFiles(id string) bool {
	return slices.ContainsFunc(s.workFiles, func(rel string) bool {
		return rel != AbandonedWorktreeFile || !strings.HasPrefix(id, "mwr-")
	})
}
