package panewire

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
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

func TestStallWatermarkReopensOnProgressAndReportEvents(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		notify string
		at     time.Duration
	}{{"progress", time.Minute}, {"report", 2 * time.Minute}} {
		if _, err := writeLaneEmitRecord(root, emitRecord{Type: "lane.event", NotifyType: tc.notify, OwnerLane: "owner", PaneID: "pane", EventID: "worker-" + tc.notify, Text: "worker update", Epoch: 1, CreatedAt: base.Add(tc.at).Format(time.RFC3339Nano)}); err != nil {
			t.Fatal(err)
		}
	}
	got, found, err := laneOwnerWorkerActivityAt(root, "pane", "owner")
	if err != nil || !found || !got.Equal(base.Add(2*time.Minute)) {
		t.Fatalf("worker activity=%v found=%t err=%v", got, found, err)
	}
	if asked, found, err := laneOwnerAskAt(root, "pane", "owner"); err != nil || found || asked.After(base) {
		t.Fatalf("progress/report counted as asks: at=%v found=%t err=%v", asked, found, err)
	}
}

func TestStallExaminationIdentityAllowsReusedEpisodeStart(t *testing.T) {
	store := NewMemoryStore(t)
	defer store.Close()
	state, err := newStallSafetyState(store)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	since := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	for _, screen := range []string{"cancelled attempt", "reopened episode"} {
		saved, err := state.recordExamination(ctx, "job", "pane", "attempt", since.UnixMilli(), since.Add(time.Minute), screen, "idle", "details")
		if err != nil || !saved {
			t.Fatalf("record %q: saved=%t err=%v", screen, saved, err)
		}
	}
	var count int
	if err := store.db.QueryRowContext(ctx, `SELECT COUNT(*) FROM stall_safety_examinations WHERE job=? AND pane=? AND attempt=? AND since_ms=?`, "job", "pane", "attempt", since.UnixMilli()).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 {
		t.Fatalf("rows=%d, want two rows with separate outbox identities", count)
	}
}

func TestStallWatermarkReopenedOrderGetsNewEpisodeIdentity(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	orderAt := rig.now.Add(-31 * time.Minute)
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "turn-ready", Text: "READY", Epoch: 1, CreatedAt: rig.now.Add(-time.Hour).Add(time.Nanosecond).Format(time.RFC3339Nano)}); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.store.InsertDelivery(ctx, Delivery{DeliveryID: "reopened-order", RequestedAtMS: orderAt.UnixMilli(), CompletedAtMS: orderAt.UnixMilli(), ResolvedPaneID: "workspace:pane-1", SubmissionResult: "submitted"}, ""); err != nil {
		t.Fatal(err)
	}
	m, agent := stallWatermarkRig(t, rig)
	job, ok, _ := m.lookup(ctx, agent.PaneID)
	if !ok {
		t.Fatal("job lookup failed")
	}
	completion, newOrder, gotOrderAt, err := m.completedTurnOrder(ctx, job, agent.PaneID)
	if err != nil || !completion || !newOrder || !gotOrderAt.Equal(orderAt) {
		completeAt, completeFound, _ := m.lastComplete(ctx, agent.PaneID, job.OwnerLane)
		t.Fatalf("turn order completion=%t new=%t at=%v completionAt=%v completeFound=%t err=%v", completion, newOrder, gotOrderAt, completeAt, completeFound, err)
	}
	actualAct := m.act
	actCalls := 0
	detectCalls := 0
	m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		detectCalls++
		return quotastop.Stop{}, false
	}
	m.act = func(ctx context.Context, r stallSafetyExamination, details stallSafetyDetails, key string, now time.Time) (string, error) {
		actCalls++
		if actCalls == 1 {
			return "pane state changed", nil
		}
		return actualAct(ctx, r, details, key, now)
	}
	stallWatermarkScan(t, m, agent, rig.now)
	if detectCalls != 1 || actCalls != 1 {
		t.Fatalf("first examination: detects=%d acts=%d", detectCalls, actCalls)
	}
	stallWatermarkTransition(t, rig, m, &agent, "working", 2, rig.now.Add(time.Minute))
	stallWatermarkTransition(t, rig, m, &agent, "idle", 3, rig.now.Add(2*time.Minute))
	var count int
	if err := rig.store.db.QueryRow(`SELECT COUNT(*) FROM stall_safety_examinations WHERE job='job-active' AND pane=? AND since_ms=?`, agent.PaneID, orderAt.UnixMilli()).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 2 || actCalls != 2 {
		t.Fatalf("reopened examination rows=%d act calls=%d; want two independent episodes", count, actCalls)
	}
}

func TestStallExaminationMigrationBackfillsPendingObservation(t *testing.T) {
	store := NewMemoryStore(t)
	defer store.Close()
	_, err := store.db.Exec(`CREATE TABLE stall_safety_examinations (job TEXT NOT NULL, pane TEXT NOT NULL, attempt TEXT NOT NULL, since_ms INTEGER NOT NULL, screen TEXT NOT NULL, explanation TEXT NOT NULL, details TEXT NOT NULL DEFAULT '', hk_done INTEGER NOT NULL DEFAULT 0, action_done INTEGER NOT NULL DEFAULT 0, action_result TEXT NOT NULL DEFAULT '', PRIMARY KEY(job,pane,attempt,since_ms))`)
	if err != nil {
		t.Fatal(err)
	}
	observed := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	details := `{"observed":"` + observed.Format(time.RFC3339Nano) + `"}`
	if _, err := store.db.Exec(`INSERT INTO stall_safety_examinations(job,pane,attempt,since_ms,screen,explanation,details) VALUES(?,?,?,?,?,?,?)`, "job", "pane", "attempt", observed.UnixMilli(), "screen", "idle", details); err != nil {
		t.Fatal(err)
	}
	state, err := newStallSafetyState(store)
	if err != nil {
		t.Fatal(err)
	}
	var watermark int64
	var raised int
	if err := store.db.QueryRow(`SELECT observed_ns,raised FROM stall_safety_examinations WHERE job='job'`).Scan(&watermark, &raised); err != nil {
		t.Fatal(err)
	}
	if watermark != observed.UnixNano() || raised != 0 {
		t.Fatalf("migrated observation=%d raised=%d, want %d and pending", watermark, raised, observed.UnixNano())
	}
	if _, err := store.db.Exec(`UPDATE stall_safety_examinations SET raised=1 WHERE job='job'`); err != nil {
		t.Fatal(err)
	}
	got, found, err := state.lastExaminationWatermark(context.Background(), "job", "pane", "attempt")
	if err != nil || !found || !got.Equal(observed) {
		t.Fatalf("pending migrated watermark=%v found=%t err=%v", got, found, err)
	}
}

func TestStallNoticeMarksRaisedBeforeOwnerInfoDelivery(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	m, agent := stallWatermarkRig(t, rig)
	actualAct := m.act
	m.act = func(context.Context, stallSafetyExamination, stallSafetyDetails, string, time.Time) (string, error) {
		return "", errors.New("leave action pending for retry")
	}
	stallWatermarkScan(t, m, agent, rig.now)
	stallWatermarkScan(t, m, agent, rig.now.Add(31*time.Minute))
	var since int64
	var attempt string
	if err := rig.store.db.QueryRow(`SELECT since_ms,attempt FROM stall_safety_examinations`).Scan(&since, &attempt); err != nil {
		t.Fatal(err)
	}
	identity := since
	var currentID int64
	if err := rig.store.db.QueryRow(`SELECT id FROM stall_safety_examinations`).Scan(&currentID); err == nil {
		identity = currentID
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%s\x00%s\x00%s\x00%d", "job-active", agent.PaneID, attempt, identity)))
	key := hex.EncodeToString(sum[:])
	_, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "info", OwnerLane: "owner", PaneID: agent.PaneID, EventID: "stall-info:" + key, Text: "conflicting owner notice", Epoch: 1, CreatedAt: rig.now.Add(31 * time.Minute).Format(time.RFC3339Nano)})
	if err != nil {
		t.Fatal(err)
	}
	m.act = actualAct
	stallWatermarkScan(t, m, agent, rig.now.Add(32*time.Minute))
	var raised int
	if err := rig.store.db.QueryRow(`SELECT raised FROM stall_safety_examinations WHERE job='job-active' AND pane=? AND attempt=? AND since_ms=?`, agent.PaneID, attempt, since).Scan(&raised); err != nil {
		t.Fatal(err)
	}
	if raised != 1 {
		t.Fatalf("raised=%d after durable design notice and owner delivery failure", raised)
	}
	design, _, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 1 || design[0].EventID != "stall:"+key {
		t.Fatalf("durable design events=%+v", design)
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
