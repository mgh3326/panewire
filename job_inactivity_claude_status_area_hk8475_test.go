package panewire

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// hk 8475: a Claude pane on its usage-limit screen (the continue footer under
// the composer, then the statusline) takes the quota-stop path through the
// detect closure that stall safety builds (job_inactivity.go, m.detect), not
// the blocked-stall path.
func TestStallSafetyClaudeStatusAreaTakesQuotaStop(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join("internal", "quotastop", "testdata", "claude_usage_status_board_approval.txt"))
	if err != nil {
		t.Fatal(err)
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "claude"}
	stop, quota := m.detect(context.Background(), "job-active", agent, string(data), "herdr explanation unavailable", rig.now)
	if !quota {
		t.Fatalf("claude usage screen took the blocked-stall path: stop=%+v", stop)
	}
	if stop.Pool != "claude" || !stop.AutoContinue {
		t.Fatalf("quota stop = %+v, want a claude AutoContinue stop", stop)
	}
}
