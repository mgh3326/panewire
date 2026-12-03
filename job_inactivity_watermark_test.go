package panewire

import (
	"context"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestStallWatermarkCoversSignalsObservedByExamination(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	if _, err := rig.store.InsertDelivery(ctx, Delivery{DeliveryID: "covered-order", RequestedAtMS: rig.now.Add(10 * time.Minute).UnixMilli(), CompletedAtMS: rig.now.Add(10 * time.Minute).UnixMilli(), ResolvedPaneID: "workspace:pane-1", SubmissionResult: "submitted"}, ""); err != nil {
		t.Fatal(err)
	}
	m, agent := stallWatermarkRig(t, rig)
	stallWatermarkScan(t, m, agent, rig.now)
	stallWatermarkScan(t, m, agent, rig.now.Add(31*time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "working", 2, rig.now.Add(32*time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "idle", 3, rig.now.Add(34*time.Minute))
	stallWatermarkScan(t, m, agent, rig.now.Add(65*time.Minute))
	if got := stallWatermarkExaminations(t, rig); got != 1 {
		t.Fatalf("examinations=%d, want the delivery covered by the first examination to stay consumed", got)
	}
}

func TestStallWatermarkIgnoresPaneStateCancelledExamination(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	m, agent := stallWatermarkRig(t, rig)
	actCalls := 0
	m.act = func(context.Context, stallSafetyExamination, stallSafetyDetails, string, time.Time) (string, error) {
		actCalls++
		if actCalls == 1 {
			return "pane state changed", nil
		}
		return "blocked event recorded for panewire-design", nil
	}
	stallWatermarkScan(t, m, agent, rig.now)
	stallWatermarkScan(t, m, agent, rig.now.Add(31*time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "working", 2, rig.now.Add(32*time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "idle", 3, rig.now.Add(34*time.Minute))
	stallWatermarkScan(t, m, agent, rig.now.Add(65*time.Minute))
	if got := stallWatermarkExaminations(t, rig); got != 2 {
		t.Fatalf("examinations=%d, want cancelled evidence to allow a fresh examination", got)
	}
}

func TestStallWatermarkReopensOnWorkerInfoWithoutTreatingItAsAsk(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	m, agent := stallWatermarkRig(t, rig)
	stallWatermarkScan(t, m, agent, rig.now)
	stallWatermarkScan(t, m, agent, rig.now.Add(31*time.Minute))
	infoAt := rig.now.Add(32*time.Minute + time.Second)
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "info", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "worker-progress", Text: "progress", Epoch: 1, CreatedAt: infoAt.UTC().Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	stallWatermarkTransition(t, rig, m, &agent, "working", 2, rig.now.Add(33*time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "idle", 3, rig.now.Add(34*time.Minute))
	stallWatermarkScan(t, m, agent, rig.now.Add(65*time.Minute))
	if got := stallWatermarkExaminations(t, rig); got != 2 {
		t.Fatalf("examinations=%d, want worker info to reopen examination", got)
	}
	design, info, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 2 || len(info) != 2 {
		t.Fatalf("worker info was misclassified as an owner ask: events=%+v", rig.owner)
	}
	asked, err := m.askedOwner(context.Background(), HubActiveJob{OwnerLane: "owner"}, agent.PaneID)
	if err != nil || asked {
		t.Fatalf("info event asked owner: asked=%t err=%v", asked, err)
	}
}

func stallWatermarkRig(t *testing.T, rig *roleStopRig) (*stallSafetyManager, HerdrAgentState) {
	t.Helper()
	rig.observe("idle", 1, rig.now)
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) { return "idle screen", nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	rig.q.read = m.read
	m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{}, false
	}
	return m, HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
}

func stallWatermarkScan(t *testing.T, m *stallSafetyManager, agent HerdrAgentState, at time.Time) {
	t.Helper()
	if err := m.scan(context.Background(), []HerdrAgentState{agent}, at); err != nil {
		t.Fatal(err)
	}
}

func stallWatermarkTransition(t *testing.T, rig *roleStopRig, m *stallSafetyManager, agent *HerdrAgentState, status string, seq int64, at time.Time) {
	t.Helper()
	rig.observe(status, seq, at)
	agent.Status = status
	stallWatermarkScan(t, m, *agent, at)
}

func stallWatermarkExaminations(t *testing.T, rig *roleStopRig) int {
	t.Helper()
	var count int
	if err := rig.store.db.QueryRow(`SELECT COUNT(*) FROM stall_safety_examinations WHERE details<>''`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}
