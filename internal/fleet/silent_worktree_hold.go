package fleet

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/mgh3326/panewire/internal/durable"
)

// The worktree of a job the sweep closed as silent is kept while its task is
// open (docs/pane-sweep.md, "Silent jobs"), and so is one of a job whose
// leftover shell's close is finished after its task opened again ("Leftover
// shells"). Without a record of that, a
// job-owned checkout is removed whatever its task says (sweepJobCheckout). The
// record lies beside the jobs root, not in the job directory, which is deleted
// at job end while the checkout stays; every removal the node's passes make
// asks it (worktreePlan).

// silentWorktreeDir is the directory under the jobs inbox root that holds one
// directory per held worktree, with one record per holding job.
const silentWorktreeDir = "silent-worktrees"

type silentWorktree struct {
	Job  string `json:"job"`
	Task string `json:"task"`
	CWD  string `json:"cwd"`
}

func silentWorktreeHoldDir(a *App, cwd string) string {
	sum := sha256.Sum256([]byte(ResolvedPath(cwd)))
	return filepath.Join(filepath.Dir(a.Jobs), silentWorktreeDir, hex.EncodeToString(sum[:]))
}

// holdSilentWorktree records that task holds j's worktree. A job with no
// worktree has nothing to hold.
func (a *App) holdSilentWorktree(j Job, task string) error {
	cwd := str(j.Receipt, "cwd")
	if cwd == "" {
		return nil
	}
	body, err := json.Marshal(silentWorktree{Job: j.ID, Task: task, CWD: cwd})
	if err != nil {
		return err
	}
	dir := silentWorktreeHoldDir(a, cwd)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	// The pane closes on the strength of this record, so its new parents are
	// synced too.
	durable.SyncDirectoryBestEffort(filepath.Dir(dir))
	durable.SyncDirectoryBestEffort(filepath.Dir(filepath.Dir(dir)))
	return durable.ReplaceFileAtomically(filepath.Join(dir, j.ID+".json"), ".hold-*.tmp", body, 0600)
}

// releaseSilentWorktree drops j's record again: the close it was written for
// did not happen, or its recovery was refused.
func (a *App) releaseSilentWorktree(j Job) {
	cwd := str(j.Receipt, "cwd")
	if cwd == "" {
		return
	}
	if err := os.Remove(filepath.Join(silentWorktreeHoldDir(a, cwd), j.ID+".json")); err != nil && !errors.Is(err, fs.ErrNotExist) {
		a.warn("worktree hold of job %s not removed: %v", j.ID, err)
	}
}

// silentWorktreeHeld reports that an open task of a holding job holds
// cwd. A record or a task that cannot be read holds it.
func (s *TaskPaneSweeper) silentWorktreeHeld(ctx context.Context, a *App, cwd string) bool {
	dir := silentWorktreeHoldDir(a, cwd)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return false
	}
	if err != nil {
		return true
	}
	for _, entry := range entries {
		if !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		body, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		var held silentWorktree
		if err != nil || json.Unmarshal(body, &held) != nil {
			return true
		}
		read := s.readTask(ctx, held.Task)
		if read.err != nil {
			return true
		}
		if _, ended := paneSweepTaskEnd(read.status); !ended && !read.status.Ended() {
			return true
		}
	}
	return false
}
