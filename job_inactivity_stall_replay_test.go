package panewire

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestStallReadyReplayDoesNotCountAsNewOrder(t *testing.T) {
	for _, tc := range []struct {
		name     string
		findings bool
	}{
		{name: "athk7406"},
		{name: "fwhk7714", findings: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			rig.observe("idle", 1, rig.now)
			m := newStallReplayManager(t, rig)
			detectCalls := 0
			if tc.findings {
				m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
					detectCalls++
					return quotastop.Stop{Pool: "test"}, true
				}
			}
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
			ctx := context.Background()
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
				t.Fatal(err)
			}
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
				t.Fatal(err)
			}
			firstDelivery := rig.now
			completedAt := rig.now.Add(2 * time.Minute)
			if tc.findings {
				firstDelivery = rig.now.Add(2 * time.Minute)
				if err := rig.store.RecordRelayDelivered(ctx, "owner", 7424, agent.PaneID, "same-event", firstDelivery); err != nil {
					t.Fatal(err)
				}
				if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "findings", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-findings", Text: "Findings reply posted", Epoch: 1, CreatedAt: rig.now.Add(3 * time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
					t.Fatal(err)
				}
				completedAt = rig.now.Add(4 * time.Minute)
			} else if err := rig.store.RecordRelayDelivered(ctx, "owner", 7424, agent.PaneID, "same-event", firstDelivery); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, completedAt)
			// Restart replay occurs after completion, but the row retains its
			// original first delivery, which predates the latest worker event.
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7424, agent.PaneID, "same-event", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(31*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if len(rig.owner) != 0 || len(rig.announce) != 0 || detectCalls != 0 {
				t.Fatalf("replayed order reached stall/quota handling: events=%+v announced=%+v detect_calls=%d", rig.owner, rig.announce, detectCalls)
			}
		})
	}
}

func TestStallCompletedJobNewOrderUsesDeliveryTime(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"state": "completed", "task_id": float64(42)}, nil
	}
	m.hkTask = func(context.Context, string) ([]byte, error) {
		return []byte(`{"id":42,"state":"reviewing","refs":{"job_id":"job-active"}}`), nil
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
	// A READY-only scan closes the old idle episode. A later order starts the
	// new interval at first delivery even when the pane stays idle throughout.
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(5*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(41*time.Minute)); err != nil {
		t.Fatal(err)
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 1 {
		t.Fatalf("completed job with a new order raised %d design stalls, want 1: %+v", len(design), rig.owner)
	}
}

func TestStallCompletedTurnReturnsDeliveryAfterOlderDone(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	m := newStallReplayManager(t, rig)
	job, ok, _ := rig.q.jobForPane(ctx, "workspace:pane-1")
	if !ok {
		t.Fatal("fixture job not found")
	}
	doneAt := rig.now.Add(time.Minute)
	deliveryAt := rig.now.Add(2 * time.Minute)
	writeStallCompletedRecord(t, rig, doneAt)
	pane := "workspace:pane-1"
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7428, pane, "revived-order", deliveryAt); err != nil {
		t.Fatal(err)
	}

	found, newOrder, orderAt, err := m.completedTurnOrder(ctx, job, pane)
	if err != nil {
		t.Fatal(err)
	}
	if found || newOrder || !orderAt.Equal(deliveryAt) {
		t.Fatalf("completion found=%t new order=%t orderAt=%v, want no completion and delivery at %v", found, newOrder, orderAt, deliveryAt)
	}
}

func TestStallESCStillSuppressesAfterReadyAndOrder(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{Pool: "test"}, true
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7426, agent.PaneID, "order", rig.now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-esc", Text: "ESC choose the branch", Epoch: 1, CreatedAt: rig.now.Add(3 * time.Minute).UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	if err := rig.store.RecordRelayDelivered(ctx, "owner", 7426, agent.PaneID, "order", rig.now.Add(10*time.Minute)); err != nil {
		t.Fatal(err)
	}
	writeStallCompletedRecord(t, rig, rig.now.Add(4*time.Minute))
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(41*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if len(rig.announce) != 0 || len(rig.owner) != 0 {
		t.Fatalf("ESC did not suppress quota handling: announced=%+v events=%+v", rig.announce, rig.owner)
	}
}

func TestStallLegacyWholeSecondEmitUsesPublicationTime(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	path, err := writeLaneEmitRecord(root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: "pane", EventID: "legacy-ready", Text: "READY", Epoch: 1, CreatedAt: base.Format(time.RFC3339)})
	if err != nil {
		t.Fatal(err)
	}
	publication := base.Add(900 * time.Millisecond)
	if err := os.Chtimes(path, publication, publication); err != nil {
		t.Fatal(err)
	}
	store := NewMemoryStore(t)
	first := base.Add(500 * time.Millisecond)
	if err := store.RecordRelayDelivered(ctx, "owner", 7427, "pane", "event", first); err != nil {
		t.Fatal(err)
	}
	if err := store.RecordRelayDelivered(ctx, "owner", 7427, "pane", "event", base.Add(950*time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	completion, found, err := laneOwnerCompletionAt(root, "pane", "owner")
	if err != nil || !found || !completion.Equal(publication) {
		t.Fatalf("completion=%v found=%t err=%v, want publication time %v", completion, found, err, publication)
	}
	delivered, found, err := store.RelayFirstDeliveredLastAt(ctx, "pane")
	if err != nil || !found || !delivered.Equal(first) {
		t.Fatalf("first delivery=%v found=%t err=%v, want %v", delivered, found, err, first)
	}
	if delivered.After(completion) {
		t.Fatalf("replayed row at %v reopened READY published at %v", delivered, completion)
	}
}

func TestStallCompletionAcceptsMarkersRegardlessOfNotifyType(t *testing.T) {
	for _, tc := range []struct {
		name       string
		notifyType string
		text       string
		complete   bool
	}{
		{name: "empty READY", text: "READY review", complete: true},
		{name: "info DONE", notifyType: "info", text: "DONE complete", complete: true},
		{name: "findings reply", notifyType: "findings", text: "review posted", complete: true},
		{name: "ordinary info", notifyType: "info", text: "progress update"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			_, err := writeLaneEmitRecord(root, emitRecord{
				Type: "lane.event", NotifyType: tc.notifyType, OwnerLane: "owner",
				PaneID: "pane", EventID: "worker-event", Text: tc.text, Epoch: 1,
				CreatedAt: time.Date(2026, 11, 30, 12, 0, 0, 1, time.UTC).Format(time.RFC3339Nano),
			})
			if err != nil {
				t.Fatal(err)
			}
			_, found, err := laneOwnerCompletionAt(root, "pane", "owner")
			if err != nil || found != tc.complete {
				t.Fatalf("completion found=%t err=%v, want %t", found, err, tc.complete)
			}
		})
	}
}

func writeStallCompletedRecord(t *testing.T, rig *roleStopRig, at time.Time) {
	t.Helper()
	path := filepath.Join(rig.q.root, "jobs", "job-active", "events", "99999-job.completed.json")
	body := fmt.Sprintf(`{"kind":"job.completed","type":"job.completed","job_id":"job-active","epoch":1,"seq":99999,"created_at":%q,"payload":{"owner_lane":"owner"}}`, at.UTC().Format(time.RFC3339Nano))
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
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
