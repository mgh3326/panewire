package panewire

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestStallCompactionDoesNotReexamineWithoutNewSignal(t *testing.T) {
	for _, tc := range []struct {
		name       string
		delivery   bool
		quotaOnRun int
	}{
		{name: "harness activity", quotaOnRun: -1},
		{name: "new order", delivery: true, quotaOnRun: -1},
		{name: "quota stop", quotaOnRun: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
			stallSafetyWatcherJournal(t, rig)
			ctx := context.Background()
			rig.observe("idle", 1, rig.now)
			m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
			m.read = func(context.Context, string) (string, error) { return "idle screen", nil }
			m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
			rig.q.read = m.read
			detects := 0
			m.detect = func(_ context.Context, _ string, _ HerdrAgentState, _, _ string, now time.Time) (quotastop.Stop, bool) {
				detects++
				if detects == tc.quotaOnRun {
					return quotastop.Stop{Pool: "codex", Reset: now.Add(2 * time.Hour)}, true
				}
				return quotastop.Stop{}, false
			}
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
			scan := func(at time.Time) {
				t.Helper()
				if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
					t.Fatal(err)
				}
			}
			scan(rig.now)
			scan(rig.now.Add(31 * time.Minute))

			rig.observe("working", 2, rig.now.Add(32*time.Minute))
			agent.Status = "working"
			scan(rig.now.Add(32 * time.Minute))
			if tc.delivery {
				ms := rig.now.Add(33 * time.Minute).UnixMilli()
				if _, err := rig.store.InsertDelivery(ctx, Delivery{DeliveryID: "new-order", RequestedAtMS: ms, CompletedAtMS: ms, ResolvedPaneID: agent.PaneID, SubmissionResult: "submitted"}, ""); err != nil {
					t.Fatal(err)
				}
			}
			rig.observe("idle", 3, rig.now.Add(34*time.Minute))
			agent.Status = "idle"
			scan(rig.now.Add(34 * time.Minute))
			scan(rig.now.Add(65 * time.Minute))

			var examinations int
			if err := rig.store.db.QueryRow(`SELECT COUNT(*) FROM stall_safety_examinations WHERE details<>''`).Scan(&examinations); err != nil {
				t.Fatal(err)
			}
			if tc.quotaOnRun == 2 {
				if examinations != 2 {
					t.Fatalf("quota examination count=%d, want 2", examinations)
				}
				decision, _ := rig.decision(t)
				if decision == "" {
					t.Fatal("quota stop was not acted on in the second idle episode")
				}
				return
			}
			want := 1
			if tc.delivery {
				want = 2
			}
			if examinations != want {
				t.Fatalf("examination count=%d, want %d", examinations, want)
			}
			design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if len(design) != want {
				t.Fatalf("design notices=%+v, want %d blocked events", design, want)
			}
			for _, event := range design {
				if event.NotifyType != "blocked" {
					t.Fatalf("design notice=%+v, want blocked", event)
				}
			}
		})
	}
}
