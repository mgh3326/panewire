package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The node's checkout sweep reads the task that holds a silently closed job's
// worktree with the node's own reader (hk 11700, docs/pane-sweep.md "Silent
// jobs"): the checkout stays while that task is open and goes once it ends.
func TestCheckoutSweepKeepsASilentJobsWorktree_hk11700(t *testing.T) {
	h := newOrphanHost(t)
	dir := h.worktree("job-silent-checkout")
	h.spawned("request-silent", "job-silent", dir, "w5:p-silent")
	h.hk.records["job-silent"] = map[string]any{"state": "lost"}
	sum := sha256.Sum256([]byte(dir))
	hold := filepath.Join(h.root, "silent-worktrees", hex.EncodeToString(sum[:]))
	if err := os.MkdirAll(hold, 0o700); err != nil {
		t.Fatal(err)
	}
	h.write(filepath.Join(hold, "job-silent.json"), `{"job":"job-silent","task":"42","cwd":"`+dir+`"}`, 0o600)
	state := "developing"
	h.client.nodeTaskState = func(context.Context, string) (fleet.TaskStatus, error) {
		return fleet.TaskStatus{State: state}, nil
	}
	if got := h.rows()["job-silent-checkout"]; got != "kept task_open_kept" {
		t.Fatalf("open task: %q", got)
	}
	state = "done"
	if got := h.rows()["job-silent-checkout"]; got != "removed " {
		t.Fatalf("ended task: %q", got)
	}
}
