package fleet

import (
	"path/filepath"
	"slices"
	"strings"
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

// jobDirWorkReasons are why the condition keeps the dir of job id with shape
// s, in the order the gate names them. In a mwr- job's dir a top-level
// abandoned-worktree.patch does not count: a tool writes it and can rebuild it.
func jobDirWorkReasons(id string, s jobDirShape) []string {
	var reasons []string
	if s.workCopy {
		reasons = append(reasons, "work-copy")
	}
	if slices.ContainsFunc(s.workFiles, func(rel string) bool {
		return rel != "abandoned-worktree.patch" || !strings.HasPrefix(id, "mwr-")
	}) {
		reasons = append(reasons, "work-files")
	}
	return reasons
}
