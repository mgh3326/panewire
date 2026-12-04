package panewire

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestStallCompletedJobNewOrderChecksTaskState(t *testing.T) {
	for _, tc := range []struct {
		name      string
		task      string
		taskErr   error
		wantStall bool
	}{
		{
			name: "merged task",
			task: `{"id":42,"state":"merged","refs":{"job_id":"job-active"}}`,
		},
		{
			name:      "reviewing task",
			task:      `{"id":42,"state":"reviewing","refs":{"job_id":"job-active"}}`,
			wantStall: true,
		},
		{
			name:      "unreadable task",
			taskErr:   errors.New("hk unavailable"),
			wantStall: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			rig.observe("idle", 1, rig.now)
			m := newStallReplayManager(t, rig)
			notes := 0
			m.record = func(context.Context, string, string, string) error {
				notes++
				return nil
			}
			m.hkJob = func(context.Context, string) (map[string]any, error) {
				return map[string]any{"state": "completed", "task_id": float64(42)}, nil
			}
			m.hkTask = func(context.Context, string) ([]byte, error) {
				if tc.taskErr != nil {
					return nil, tc.taskErr
				}
				return []byte(tc.task), nil
			}
			reads := 0
			m.read = func(context.Context, string) (string, error) {
				reads++
				return "idle screen\nlast screen lines", nil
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
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7425, agent.PaneID, "new-order", rig.now.Add(10*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(41*time.Minute)); err != nil {
				t.Fatal(err)
			}
			design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if got := len(design) > 0; got != tc.wantStall {
				t.Fatalf("blocked event present=%t, want %t: %+v", got, tc.wantStall, rig.owner)
			}
			wantReads := 0
			if tc.wantStall {
				wantReads = 1
			}
			if reads != wantReads {
				t.Fatalf("screen reads=%d, want %d", reads, wantReads)
			}
			wantEvents, wantNotes := 0, 0
			if tc.wantStall {
				wantEvents, wantNotes = 2, 1
			}
			if len(rig.owner) != wantEvents || notes != wantNotes {
				t.Fatalf("events=%+v examination notes=%d, want %d events and %d notes", rig.owner, notes, wantEvents, wantNotes)
			}
		})
	}
}
