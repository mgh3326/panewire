package panewire

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The notice resolves a linked PR through hk's change records when refs.pr is
// absent.
func TestQuotaStopPostReadyResolvesLinkedPR_hk9397(t *testing.T) {
	const pullURL = "https://github.com/mgh3326/panewire/pull/1110"
	task := postReadyTaskJSONParts("reviewing", "", 2, `"job_id":"job-post-ready"`)
	rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
	changesCalls := 0
	changesTask := ""
	rig.q.hk.changes = func(_ context.Context, taskID string) ([]fleet.PRChange, error) {
		changesCalls++
		changesTask = taskID
		return []fleet.PRChange{{Number: 1110, State: "open", Repo: "mgh3326/panewire"}}, nil
	}
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	if changesCalls != 1 || changesTask != "42" {
		t.Fatalf("change reads=%d task=%q, want 1 and 42", changesCalls, changesTask)
	}
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	if !strings.Contains(blocked[0].Text, "pr="+pullURL) {
		t.Fatalf("blocked event text %q does not name pr=%s", blocked[0].Text, pullURL)
	}
}
