package panewire

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// stallDoneRig is one job pane idle since a first examination at rig.now. The
// hub view is pinned to the job as still active. Left alone, a job.completed
// record ends the hub's run and the scan takes its completed-job path, which
// already orders the done by its hub time; the pin tests the active view, where
// only the job's own done record can show the completion (hk 7923).
func stallDoneRig(t *testing.T) (*roleStopRig, *stallSafetyManager, HerdrAgentState) {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	m := newStallReplayManager(t, rig)
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	ctx := context.Background()
	job, ok, _ := m.lookup(ctx, agent.PaneID)
	if !ok {
		t.Fatal("job-active is not the pane's active job")
	}
	m.lookup = func(context.Context, string) (HubActiveJob, bool, error) { return job, true, nil }
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now); err != nil {
		t.Fatal(err)
	}
	return rig, m, agent
}

// writeStallDoneFile writes a job-active completion record whose bytes are
// body and whose publication time is mtime.
func writeStallDoneFile(t *testing.T, rig *roleStopRig, body string, mtime time.Time) {
	t.Helper()
	path := filepath.Join(rig.q.root, "jobs", "job-active", "events", "99999-job.completed.json")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

// A panewire done is a completion for the stall net once it is newer than the
// last delivery, exactly as a READY lane event at that time would be. Its READY
// emit can be refused after done has recorded the completion (hk 7923).
func TestStallDoneOrdersAgainstLastDelivery(t *testing.T) {
	for _, tc := range []struct {
		name        string
		completion  string
		completedAt time.Duration
		deliveredAt time.Duration
		stall       bool
	}{
		{name: "done after delivery is a completion", completion: "done", completedAt: 2 * time.Minute, deliveredAt: time.Minute},
		{name: "READY after delivery is a completion", completion: "ready", completedAt: 2 * time.Minute, deliveredAt: time.Minute},
		{name: "done without created_at keeps publication time", completion: "publication", completedAt: 2 * time.Minute, deliveredAt: time.Minute},
		{name: "older done is a prior round", completion: "done", completedAt: time.Minute, deliveredAt: 2 * time.Minute, stall: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig, m, agent := stallDoneRig(t)
			ctx := context.Background()
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7923, agent.PaneID, "order", rig.now.Add(tc.deliveredAt)); err != nil {
				t.Fatal(err)
			}
			at := rig.now.Add(tc.completedAt)
			switch tc.completion {
			case "done":
				writeStallCompletedRecord(t, rig, at)
			case "publication":
				writeStallDoneFile(t, rig, `{"kind":"job.completed","job_id":"job-active","epoch":1,"seq":99999}`, at)
			case "ready":
				if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-ready", Text: "READY", Epoch: 1, CreatedAt: at.UTC().Format(time.RFC3339Nano)}); err != nil {
					t.Fatal(err)
				}
			}
			// The pane has been idle past the 30m limit since the first examination.
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(31*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if tc.stall {
				if design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner"); len(design) != 1 {
					t.Fatalf("older done raised %d design stalls, want 1 as with no completion: %+v", len(design), rig.owner)
				}
			} else if len(rig.owner) != 0 {
				t.Fatalf("completed pane raised a stall event: %+v", rig.owner)
			}
		})
	}
}

// A whole-second done timestamp counts as at or after a delivery inside the
// same second. A millisecond-precise done keeps the strict order.
func TestDoneSecondOrdersAgainstDelivery(t *testing.T) {
	for _, tc := range []struct {
		name           string
		doneOffset     time.Duration
		deliveryOffset time.Duration
		stall          bool
	}{
		{
			name:           "whole-second done in delivery second is a completion",
			deliveryOffset: 400 * time.Millisecond,
		},
		{
			name:           "whole-second done before delivery second is older",
			deliveryOffset: time.Second + 100*time.Millisecond,
			stall:          true,
		},
		{
			name:           "millisecond done before delivery is older",
			doneOffset:     300 * time.Millisecond,
			deliveryOffset: 400 * time.Millisecond,
			stall:          true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig, m, agent := stallDoneRig(t)
			ctx := context.Background()
			// base is the whole-second timestamp panewire done records.
			base := rig.now.Add(2 * time.Minute)
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 9558, agent.PaneID, "order", base.Add(tc.deliveryOffset)); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, base.Add(tc.doneOffset))
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(31*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if tc.stall {
				if design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner"); len(design) != 1 {
					t.Fatalf("older done raised %d design stalls, want 1 as with no completion: %+v", len(design), rig.owner)
				}
			} else if len(rig.owner) != 0 {
				t.Fatalf("completed pane raised a stall event: %+v", rig.owner)
			}
		})
	}
}

// A done that qualifies against the delivery completes the turn even when the
// hub already indexed the same job.completed record as the job's completion,
// or an earlier READY in that second precedes the delivery. The case uses the
// real completed-job lookup, not a pinned active job view.
func TestDoneSecondOverridesExistingCompletion(t *testing.T) {
	for _, tc := range []struct {
		name        string
		readyBefore bool
	}{
		{name: "hub completed job uses the same done timestamp"},
		{name: "earlier READY precedes the delivery", readyBefore: true},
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
			base := rig.now.Add(2 * time.Minute)
			if tc.readyBefore {
				if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{
					Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: agent.PaneID,
					EventID: "worker-ready", Text: "READY", Epoch: 1,
					CreatedAt: base.Add(200 * time.Millisecond).UTC().Format(time.RFC3339Nano),
				}); err != nil {
					t.Fatal(err)
				}
			}
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 9558, agent.PaneID, "order", base.Add(400*time.Millisecond)); err != nil {
				t.Fatal(err)
			}
			writeStallCompletedRecord(t, rig, base)
			if _, active, _ := m.lookup(ctx, agent.PaneID); active {
				t.Fatal("completed job is still the active lookup")
			}
			completed, found, err := m.completedJob(ctx, agent.PaneID)
			if err != nil || !found {
				t.Fatalf("completedJobsByPane found=%t err=%v, want the indexed job", found, err)
			}
			if completed.LastEventKind != "job.completed" || completed.LastEventAt == "" {
				t.Fatalf("completed job kind=%q lastEventAt=%q, want indexed completion", completed.LastEventKind, completed.LastEventAt)
			}
			foundTurn, newOrder, _, err := m.completedTurnOrder(ctx, completed, agent.PaneID)
			if err != nil {
				t.Fatal(err)
			}
			if !foundTurn || newOrder {
				t.Fatalf("completed-job turn found=%t newOrder=%t, want found=true newOrder=false", foundTurn, newOrder)
			}
			if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(31*time.Minute)); err != nil {
				t.Fatal(err)
			}
			if len(rig.owner) != 0 {
				t.Fatalf("qualifying completed-job done raised a stall event: %+v", rig.owner)
			}
		})
	}
}

// An unreadable or missing done record is no completion at the completion
// check. For the truncated body the job ledger read fails too, so the delivery
// time is unknown; TestStallDoneReaderSkipsUnreadableRecords pins the reader.
func TestStallDoneUnreadableRecordIsNoCompletion(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{name: "missing"},
		// The body is newer than the delivery by its publication time.
		{name: "truncated", body: `{"kind":"job.completed","job_id":"job-active"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig, m, agent := stallDoneRig(t)
			ctx := context.Background()
			if err := rig.store.RecordRelayDelivered(ctx, "owner", 7923, agent.PaneID, "order", rig.now.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			if tc.body != "" {
				writeStallDoneFile(t, rig, tc.body, rig.now.Add(2*time.Minute))
			}
			job, ok, _ := m.lookup(ctx, agent.PaneID)
			if !ok {
				t.Fatal("pinned job lookup lost the job")
			}
			found, newOrder, _, err := m.completedTurnOrder(ctx, job, agent.PaneID)
			if err != nil || found || newOrder {
				t.Fatalf("completion found=%t newOrder=%t err=%v, want no completion", found, newOrder, err)
			}
		})
	}
}

// jobDoneAt reads the job's completion records directly, so it is tested
// without the job ledger, which fails on any unreadable event in the job dir.
// An unreadable record never stands for a completion, however new its mtime.
func TestStallDoneReaderSkipsUnreadableRecords(t *testing.T) {
	base := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		records map[string]struct {
			body  string
			mtime time.Time
		}
		want   time.Time
		wantOK bool
	}{
		{
			name: "only an unreadable record",
			records: map[string]struct {
				body  string
				mtime time.Time
			}{
				"00001-job.completed.json": {body: `{"kind":"job.completed","job_id":"job-active"`, mtime: base.Add(time.Hour)},
			},
		},
		{
			name: "newest readable record stands",
			records: map[string]struct {
				body  string
				mtime time.Time
			}{
				"00001-job.completed.json": {body: `{"kind":"job.completed","created_at":"` + base.Format(time.RFC3339Nano) + `"}`, mtime: base},
				"00002-job.completed.json": {body: `{"kind":"job.completed","job_id":"job-active"`, mtime: base.Add(time.Hour)},
				"00003-job.completed.json": {body: `{"kind":"job.completed","created_at":"not-a-time"}`, mtime: base.Add(2 * time.Hour)},
			},
			want:   base,
			wantOK: true,
		},
		{
			name: "record without created_at uses publication time",
			records: map[string]struct {
				body  string
				mtime time.Time
			}{
				"00001-job.completed.json": {body: `{"kind":"job.completed","job_id":"job-active"}`, mtime: base.Add(3 * time.Hour)},
			},
			want:   base.Add(3 * time.Hour),
			wantOK: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			events := filepath.Join(root, "job-active", "events")
			if err := os.MkdirAll(events, 0700); err != nil {
				t.Fatal(err)
			}
			for name, record := range tc.records {
				path := filepath.Join(events, name)
				if err := os.WriteFile(path, []byte(record.body), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Chtimes(path, record.mtime, record.mtime); err != nil {
					t.Fatal(err)
				}
			}
			at, ok := jobDoneAt(root, "job-active")
			if ok != tc.wantOK || !at.Equal(tc.want) {
				t.Fatalf("jobDoneAt=%v ok=%t, want %v ok=%t", at, ok, tc.want, tc.wantOK)
			}
		})
	}
}
