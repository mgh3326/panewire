package panewire

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestPostReadyInfoCompletedTurnOrder(t *testing.T) {
	base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	readyAt := base.Add(time.Minute)
	deliveryAt := base.Add(2 * time.Minute)
	infoAt := base.Add(3 * time.Minute)
	pane, owner := "workspace:pane-1", "owner"
	job := HubActiveJob{JobID: "job-active", OwnerLane: owner}
	ctx := context.Background()

	for _, tc := range []struct {
		name          string
		completeAt    time.Time
		completeFound bool
		delivered     time.Time
		infoAt        time.Time
		infoFound     bool
		ownerEvents   bool
		wantFound     bool
		wantNewOrder  bool
	}{
		{
			name:          "case 1: info after the last delivery completes the round",
			completeAt:    readyAt,
			completeFound: true,
			delivered:     deliveryAt,
			infoAt:        infoAt,
			infoFound:     true,
			wantFound:     true,
			wantNewOrder:  false,
		},
		{
			name:          "case 2: no info leaves a new order",
			completeAt:    readyAt,
			completeFound: true,
			delivered:     deliveryAt,
			wantFound:     true,
			wantNewOrder:  true,
		},
		{
			name:         "case 3: info does not complete a pre-READY turn",
			delivered:    deliveryAt,
			infoAt:       infoAt,
			infoFound:    true,
			wantFound:    false,
			wantNewOrder: false,
		},
		{
			name:          "case 4: stall net notices are not worker info",
			completeAt:    readyAt,
			completeFound: true,
			delivered:     deliveryAt,
			ownerEvents:   true,
			wantFound:     true,
			wantNewOrder:  true,
		},
		{
			name:          "case 5: info older than a later delivery is case 2",
			completeAt:    readyAt,
			completeFound: true,
			delivered:     base.Add(4 * time.Minute),
			infoAt:        infoAt,
			infoFound:     true,
			wantFound:     true,
			wantNewOrder:  true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := &stallSafetyManager{}
			m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
				if !tc.completeFound {
					return time.Time{}, false, nil
				}
				return tc.completeAt, true, nil
			}
			m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) {
				return time.Time{}, false
			}
			m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
				return tc.delivered, nil
			}
			switch {
			case tc.ownerEvents:
				root := t.TempDir()
				for i, eventID := range []string{"stall:prior", "stall-info:prior"} {
					// A nonzero fraction keeps laneOwnerEventAt from replacing
					// the test clock with the file's live ModTime.
					at := infoAt.Add(time.Duration(i)*time.Second + time.Millisecond)
					if _, err := writeLaneEmitRecord(root, emitRecord{
						Type: "lane.event", NotifyType: "info", OwnerLane: owner, PaneID: pane,
						EventID: eventID, Text: "stall notice", Epoch: 1,
						CreatedAt: at.UTC().Format(time.RFC3339Nano),
					}); err != nil {
						t.Fatal(err)
					}
				}
				m.lastInfo = func(_ context.Context, pane, owner string) (time.Time, bool, error) {
					return laneOwnerInfoAt(root, pane, owner)
				}
			case tc.infoFound:
				m.lastInfo = func(context.Context, string, string) (time.Time, bool, error) {
					return tc.infoAt, true, nil
				}
			default:
				m.lastInfo = func(context.Context, string, string) (time.Time, bool, error) {
					return time.Time{}, false, nil
				}
			}

			found, newOrder, _, err := m.completedTurnOrder(ctx, job, pane)
			if err != nil {
				t.Fatal(err)
			}
			if found != tc.wantFound || newOrder != tc.wantNewOrder {
				t.Fatalf("completedTurnOrder found=%t newOrder=%t, want found=%t newOrder=%t", found, newOrder, tc.wantFound, tc.wantNewOrder)
			}
		})
	}
}

// An error reading the info is no info: the stall stays a stall.
func TestPostReadyInfoSeamErrorIsNoInfo(t *testing.T) {
	base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	ctx := context.Background()
	m := &stallSafetyManager{}
	m.lastComplete = func(context.Context, string, string) (time.Time, bool, error) {
		return base.Add(time.Minute), true, nil
	}
	m.lastDone = func(context.Context, HubActiveJob) (time.Time, bool) {
		return time.Time{}, false
	}
	m.lastDelivery = func(context.Context, HubActiveJob, string, bool) (time.Time, error) {
		return base.Add(2 * time.Minute), nil
	}
	m.lastInfo = func(context.Context, string, string) (time.Time, bool, error) {
		return time.Time{}, false, errors.New("info read failed")
	}

	found, newOrder, _, err := m.completedTurnOrder(ctx, HubActiveJob{JobID: "job-active", OwnerLane: "owner"}, "workspace:pane-1")
	if err != nil {
		t.Fatal(err)
	}
	if !found || !newOrder {
		t.Fatalf("completedTurnOrder found=%t newOrder=%t with info read error, want found=true newOrder=true", found, newOrder)
	}
}

// A completed job whose findings delivery arrived after READY is not examined
// once the worker answers its owner with an info after that delivery. Without
// the info the same idle pane is examined and the design lane gets the stall.
func TestPostReadyInfoScanExamination(t *testing.T) {
	for _, tc := range []struct {
		name string
		info bool
	}{
		{name: "without info"},
		{name: "with info", info: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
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
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{
				Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID,
				EventID: "worker-ready", Text: "READY", Epoch: 1,
				CreatedAt: rig.now.Add(time.Minute + time.Millisecond).UTC().Format(time.RFC3339Nano),
			}); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(5*time.Minute)); err != nil {
				t.Fatal(err)
			}
			// The findings round is delivered to the pane after READY.
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 9453, agent.PaneID, "findings-delivery", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if tc.info {
				if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{
					Type: "lane.event", NotifyType: "info", OwnerLane: "owner", PaneID: agent.PaneID,
					EventID: "worker-followup-info", Text: "filed follow-up hk 9445", Epoch: 1,
					CreatedAt: rig.now.Add(11*time.Minute + time.Millisecond).UTC().Format(time.RFC3339Nano),
				}); err != nil {
					t.Fatal(err)
				}
			}
			// Idle past the 30-minute limit since the findings delivery.
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(41*time.Minute)); err != nil {
				t.Fatal(err)
			}
			var examinations int
			if err := rig.store.db.QueryRow(`SELECT COUNT(*) FROM stall_safety_examinations WHERE details<>''`).Scan(&examinations); err != nil {
				t.Fatal(err)
			}
			design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if tc.info {
				if examinations != 0 || len(design) != 0 {
					t.Fatalf("post-READY info recorded examinations=%d design=%+v, want no examination and no stall", examinations, rig.owner)
				}
				return
			}
			if examinations != 1 || len(design) != 1 {
				t.Fatalf("without info recorded examinations=%d design=%d, want one examination and one design stall", examinations, len(design))
			}
		})
	}
}
