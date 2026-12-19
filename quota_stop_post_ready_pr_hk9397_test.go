package panewire

import (
	"context"
	"errors"
	"path/filepath"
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

// A transient change-record lookup failure keeps the wake retryable rather
// than finalizing a permanent pr=unknown notice.
func TestQuotaStopPostReadyChangeLookupRetries_hk9397(t *testing.T) {
	const pullURL = "https://github.com/mgh3326/panewire/pull/1110"
	task := postReadyTaskJSONParts("reviewing", "", 2, `"job_id":"job-post-ready"`)
	rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
	calls := 0
	rig.q.hk.changes = func(context.Context, string) ([]fleet.PRChange, error) {
		calls++
		if calls == 1 {
			return nil, errors.New("temporary hk changes failure")
		}
		return []fleet.PRChange{{Number: 1110, State: "open", Repo: "mgh3326/panewire"}}, nil
	}
	request := rig.settle("done")
	observeAt := rig.now
	rig.manager.ApplyRoute(context.Background(), hubIdleWakeRouteEvent{Type: "idle-wake.route", EventID: request.EventID, Pane: request.Pane, Eligible: false, Reason: idleWakeReasonAmbiguous})
	if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("first change failure finalized: calls=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	rig.manager.Tick(context.Background(), observeAt.Add(2*time.Second))
	if calls != 1 || rig.decisionRows(t) != 0 || len(rig.blockedEvents()) != 0 {
		t.Fatalf("failed change lookup retried before backoff: calls=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	rig.manager.Tick(context.Background(), observeAt.Add(time.Minute+2*time.Second))
	if calls != 2 || rig.decisionRows(t) != 1 || len(rig.blockedEvents()) != 1 {
		t.Fatalf("change retry did not finalize: calls=%d decisions=%d blocked=%d", calls, rig.decisionRows(t), len(rig.blockedEvents()))
	}
	if !strings.Contains(rig.blockedEvents()[0].Text, "pr="+pullURL) {
		t.Fatalf("blocked event text %q does not name pr=%s", rig.blockedEvents()[0].Text, pullURL)
	}
}

// With several open task changes, the link is resolved to the job's joined PR
// rather than the first open change.
func TestQuotaStopPostReadySelectsJobLinkedPR_hk9397(t *testing.T) {
	const pullURL = "https://github.com/mgh3326/panewire/pull/1110"
	task := postReadyTaskJSONParts("reviewing", "", 2, `"job_id":"job-post-ready"`)
	rig := newPostReadyQuotaRig(t, true, task, postReadyClaudeLimitScreen)
	events := filepath.Join(rig.manager.inboxRoot, "jobs", "job-post-ready", "events")
	joinedAt := rig.now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)
	writeRigEvent(t, events, "00004-job.joined.json", `{"kind":"job.joined","type":"job.joined","created_at":"`+joinedAt+`","pr":"`+pullURL+`","head":"abc"}`)
	rig.q.hk.changes = func(context.Context, string) ([]fleet.PRChange, error) {
		return []fleet.PRChange{
			{Number: 999, State: "open", Repo: "other/repo"},
			{Number: 1110, State: "open", Repo: "mgh3326/panewire"},
		}, nil
	}
	request := rig.settle("done")
	rig.routeSuppressed(request, rig.now.Add(time.Second))
	blocked := rig.blockedEvents()
	if len(blocked) != 1 {
		t.Fatalf("blocked events = %d, want 1: %+v", len(blocked), rig.owner)
	}
	if !strings.Contains(blocked[0].Text, "pr="+pullURL) || strings.Contains(blocked[0].Text, "pull/999") {
		t.Fatalf("blocked event text %q did not select the job's linked PR %s", blocked[0].Text, pullURL)
	}
}
