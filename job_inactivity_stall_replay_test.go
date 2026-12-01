package panewire

import (
	"context"
	"testing"
	"time"
)

func TestStallReadyReplayDoesNotCountAsNewOrder(t *testing.T) {
	for _, tc := range []struct {
		name       string
		notifyType string
	}{
		{name: "athk7406", notifyType: "ready"},
		{name: "fwhk7714", notifyType: "findings"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			rig.observe("idle", 1, rig.now)
			m := newStallReplayManager(t, rig)
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
			ctx := context.Background()
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
				t.Fatal(err)
			}
			eventText := "READY"
			if tc.notifyType == "findings" {
				eventText = "Findings reply posted"
			}
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: tc.notifyType, OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-finished", Text: eventText, Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
				t.Fatal(err)
			}
			firstDelivery := rig.now
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "same-event", firstDelivery); err != nil {
				t.Fatal(err)
			}
			// Simulate hub restart replaying the same event after the worker's
			// READY/findings. The per-event row retains firstDelivery.
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "same-event", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(31*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if len(rig.owner) != 0 {
				t.Fatalf("replayed order raised a stall: %+v", rig.owner)
			}
		})
	}
}

func TestStallReadyWithNewOrderStillRaisesStall(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7426, agent.PaneID, "new-order", rig.now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{rig.now.Add(31 * time.Minute), rig.now.Add(32 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
			t.Fatal(err)
		}
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 1 {
		t.Fatalf("new order after READY raised %d design stalls, want 1: %+v", len(design), rig.owner)
	}
}

func newStallReplayManager(t *testing.T, rig *roleStopRig) *stallSafetyManager {
	t.Helper()
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) { return "idle screen\nlast screen lines", nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	m.hkJob = func(context.Context, string) (map[string]any, error) { return nil, errStallSafetyHKUnset }
	m.hkTask = func(context.Context, string) ([]byte, error) { return nil, errStallSafetyHKUnset }
	return m
}
