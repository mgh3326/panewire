package panewire

// hk 10932: a relayed info is not a new order for the stall net. Every case
// runs the real scan over the node store's delivery records.

import (
	"context"
	"testing"
	"time"
)

type relayInfoStallFixture struct {
	*pushedOrderFixture
}

// newRelayInfoStallFixture is a worker on an idle pane with no relay delivery
// yet. With completed, it sent READY at +1m and its job completed at +2m.
func newRelayInfoStallFixture(t *testing.T, completed bool) relayInfoStallFixture {
	t.Helper()
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	rig.observe("idle", 1, rig.now)
	f := &pushedOrderFixture{t: t, rig: rig}
	f.m = newStallReplayManager(t, rig)
	f.m.record = func(context.Context, string, string, string) error { return nil }
	f.m.hkJob = func(context.Context, string) (map[string]any, error) {
		return map[string]any{"state": "completed", "task_id": nil}, nil
	}
	f.agent = HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	f.scan(rig.now)
	out := relayInfoStallFixture{f}
	if completed {
		out.laneEvent("ready", "READY", time.Minute)
		writeStallCompletedRecord(t, rig, rig.now.Add(2*time.Minute))
	}
	return out
}

func (f relayInfoStallFixture) laneEvent(notifyType, text string, at time.Duration) {
	f.t.Helper()
	if _, err := writeLaneEmitRecord(f.rig.q.root, emitRecord{Type: "lane.event", NotifyType: notifyType, OwnerLane: "owner", PaneID: f.agent.PaneID, EventID: "worker-" + notifyType, Text: text, Epoch: 1, CreatedAt: f.rig.now.Add(at).UTC().Format(time.RFC3339Nano)}); err != nil {
		f.t.Fatal(err)
	}
}

func (f relayInfoStallFixture) relayed(id int64, notifyType string, at time.Duration) {
	f.t.Helper()
	if err := f.rig.store.RecordRelayDeliveredText(context.Background(), "owner", id, f.agent.PaneID, "relayed "+notifyType, notifyType, f.rig.now.Add(at)); err != nil {
		f.t.Fatal(err)
	}
}

// examinedSince is when the one examination's idle episode began, as an offset
// from the rig's start.
func (f relayInfoStallFixture) examinedSince() time.Duration {
	f.t.Helper()
	var since int64
	if err := f.rig.store.db.QueryRow(`SELECT since_ms FROM stall_safety_examinations`).Scan(&since); err != nil {
		f.t.Fatal(err)
	}
	return time.UnixMilli(since).Sub(f.rig.now).Round(time.Second)
}

func TestStallRelayedInfoIsNotANewOrder(t *testing.T) {
	type relayed struct {
		notifyType string
		at         time.Duration
	}
	for _, tc := range []struct {
		name      string
		in        []relayed
		wantSince time.Duration // 0: no stall
	}{
		{name: "info", in: []relayed{{"info", 10 * time.Minute}}},
		{name: "unanswered findings then info", in: []relayed{{"findings", 10 * time.Minute}, {"info", 25 * time.Minute}}, wantSince: 10 * time.Minute},
		{name: "new order", in: []relayed{{"order", 10 * time.Minute}}, wantSince: 10 * time.Minute},
		{name: "unknown type", in: []relayed{{"some-new-type", 10 * time.Minute}}, wantSince: 10 * time.Minute},
		{name: "no type", in: []relayed{{"", 10 * time.Minute}}, wantSince: 10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRelayInfoStallFixture(t, true)
			for i, d := range tc.in {
				f.relayed(int64(10932+i), d.notifyType, d.at)
			}
			// 31 minutes after the order at +10m, 16 after the later info.
			f.scan(f.rig.now.Add(41 * time.Minute))
			if tc.wantSince == 0 {
				for _, at := range []time.Duration{2 * time.Hour, 5 * time.Hour} {
					f.scan(f.rig.now.Add(at))
				}
				if f.examinations() != 0 || f.blockedNotices() != 0 {
					t.Fatalf("info raised a stall: examinations=%d blocked=%d", f.examinations(), f.blockedNotices())
				}
				return
			}
			if f.examinations() != 1 || f.blockedNotices() != 1 {
				t.Fatalf("examinations=%d blocked=%d, want 1 and 1", f.examinations(), f.blockedNotices())
			}
			if got := f.examinedSince(); got != tc.wantSince {
				t.Fatalf("examined since %v, want %v", got, tc.wantSince)
			}
		})
	}
}

// TestStallAskAnsweredByRelayedInfo: an info can be the answer to an ask, so an
// active job that then sits idle is examined; without the answer it waits.
func TestStallAskAnsweredByRelayedInfo(t *testing.T) {
	for _, tc := range []struct {
		name        string
		answered    bool
		wantBlocked int
	}{
		{name: "unanswered ask"},
		{name: "answered with an info", answered: true, wantBlocked: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRelayInfoStallFixture(t, false)
			f.laneEvent("decision", "question: which option", time.Minute)
			if tc.answered {
				f.relayed(10932, "info", 5*time.Minute)
			}
			f.scan(f.rig.now.Add(6 * time.Minute))
			f.scan(f.rig.now.Add(40 * time.Minute))
			if got := f.blockedNotices(); got != tc.wantBlocked {
				t.Fatalf("blocked notices = %d, want %d (examinations=%d)", got, tc.wantBlocked, f.examinations())
			}
		})
	}
}
