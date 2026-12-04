package panewire

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// runStallDesignScan drives the unrecognised-stall path of an idle job on pane
// workspace:pane-1 (owner "owner") through the same three scans as
// TestStallSafetyActiveJobExamination, and returns the hk examination notes.
// configure may adjust the manager before the scans run.
func runStallDesignScan(t *testing.T, rig *roleStopRig, configure func(*stallSafetyManager)) []string {
	t.Helper()
	ctx := context.Background()
	rig.observe("idle", 1, rig.now)
	var notes []string
	rig.q.hk.note = func(_ context.Context, key, job, body string) error {
		notes = append(notes, key+" "+job+" "+body)
		return nil
	}
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) {
		return strings.Repeat("x", 3000) + "\nlast screen lines\x1b[0m", nil
	}
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	if configure != nil {
		configure(m)
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	for _, at := range []time.Time{rig.now, rig.now.Add(31 * time.Minute), rig.now.Add(32 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
			t.Fatal(err)
		}
	}
	return notes
}

// stallNoticesByLane splits the events a stall enqueued: the design lane's
// notices, the owner's notices, and whether the owner received a blocked event.
func stallNoticesByLane(events []hubScannedRelayEvent, design, owner string) (designNotices, ownerNotices []hubScannedRelayEvent, blockedToOwner bool) {
	for _, e := range events {
		switch e.HubActiveJob.OwnerLane {
		case design:
			designNotices = append(designNotices, e)
		case owner:
			ownerNotices = append(ownerNotices, e)
			if e.NotifyType == "blocked" {
				blockedToOwner = true
			}
		}
	}
	return designNotices, ownerNotices, blockedToOwner
}

// stallNoticeKey is the examination key a notice names: the hash after
// "stall-examination/" in a design notice, or after "(examination " in an
// owner info line.
func stallNoticeKey(t *testing.T, text string) string {
	t.Helper()
	for _, marker := range []string{"stall-examination/", "(examination "} {
		if i := strings.Index(text, marker); i >= 0 {
			rest := text[i+len(marker):]
			if j := strings.IndexAny(rest, ":) "); j >= 0 {
				return rest[:j]
			}
			return rest
		}
	}
	t.Fatalf("notice names no examination key: %q", text)
	return ""
}

func TestStallDesignLaneRouting(t *testing.T) {
	t.Run("owner gets one info line, design lane the blocked event", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
		stallSafetyWatcherJournal(t, rig)
		runStallDesignScan(t, rig, nil)
		design, info, blockedToOwner := stallNoticesByLane(rig.owner, "panewire-design", "owner")
		if len(rig.owner) != 2 || len(design) != 1 || len(info) != 1 || blockedToOwner {
			t.Fatalf("events=%+v", rig.owner)
		}
		if design[0].NotifyType != "blocked" || design[0].PaneID != "workspace:pane-1" || !validLaneEventText(design[0].Text) {
			t.Fatalf("design event=%+v", design[0])
		}
		for _, want := range []string{"[stall] job job-active pane workspace:pane-1 owner owner idle 31 min examination stall-examination/", "last screen lines"} {
			if !strings.Contains(design[0].Text, want) {
				t.Fatalf("design text %q lacks %q", design[0].Text, want)
			}
		}
		if info[0].NotifyType != "info" || !strings.HasPrefix(info[0].Text, "[stall] job-active pane workspace:pane-1: idle 31 min, not recognised; panewire-design has it (examination ") {
			t.Fatalf("owner info=%+v", info[0])
		}
		if dk, ik := stallNoticeKey(t, design[0].Text), stallNoticeKey(t, info[0].Text); dk == "" || dk != ik {
			t.Fatalf("design key %q, owner key %q", dk, ik)
		}
	})

	t.Run("design lane as owner gets exactly one event", func(t *testing.T) {
		rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
		stallSafetyWatcherJournal(t, rig)
		runStallDesignScan(t, rig, func(m *stallSafetyManager) { m.designLane = "owner" })
		if len(rig.owner) != 1 || rig.owner[0].HubActiveJob.OwnerLane != "owner" || rig.owner[0].NotifyType != "blocked" || !strings.Contains(rig.owner[0].Text, "owner owner idle") {
			t.Fatalf("events=%+v", rig.owner)
		}
	})
}

func TestStallWorkerWaitingOnOwnLane(t *testing.T) {
	for _, tc := range []struct {
		name    string
		askAgo  time.Duration
		stalled bool
	}{
		// The worker asked its owner after its last delivery (the spawn an hour
		// ago): it is waiting, so nothing is sent.
		{name: "ask after last delivery", askAgo: 20 * time.Minute, stalled: false},
		// The ask predates the spawn, so it is not waiting on anything now.
		{name: "ask before last delivery", askAgo: 2 * time.Hour, stalled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "blocked", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-ask", Text: "need a decision", Epoch: 1, CreatedAt: rig.now.Add(-tc.askAgo).UTC().Format(time.RFC3339)}); err != nil {
				t.Fatal(err)
			}
			notes := runStallDesignScan(t, rig, nil)
			if tc.stalled {
				if design, info, _ := stallNoticesByLane(rig.owner, "panewire-design", "owner"); len(design) != 1 || len(info) != 1 {
					t.Fatalf("stalled worker events=%+v", rig.owner)
				}
				return
			}
			if len(rig.owner) != 0 {
				t.Fatalf("waiting worker got events: %+v", rig.owner)
			}
			// The examination stays pending (not done) while the worker waits, so
			// the hk record says so and the retry is what routes it later.
			if len(notes) == 0 || !strings.Contains(notes[len(notes)-1], "pending; delivery will be retried") {
				t.Fatalf("waiting examination not pending: %v", notes)
			}
		})
	}
}

func TestLaneOwnerAskAt(t *testing.T) {
	root := t.TempDir()
	base := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	at := func(d time.Duration) string { return base.Add(d).Format(time.RFC3339) }
	records := []emitRecord{
		{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: "p1", EventID: "emit-old", CreatedAt: at(0)},
		{Type: "lane.event", NotifyType: "info", OwnerLane: "owner", PaneID: "p1", EventID: "emit-info", CreatedAt: at(time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "owner", PaneID: "p2", EventID: "emit-other-pane", CreatedAt: at(2 * time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "elsewhere", PaneID: "p1", EventID: "emit-other-lane", CreatedAt: at(2 * time.Minute)},
		{Type: "lane.event", NotifyType: "blocked", OwnerLane: "owner", PaneID: "p1", EventID: "stall:abc", CreatedAt: at(3 * time.Minute)},
		{Type: "lane.event", NotifyType: "findings", OwnerLane: "owner", PaneID: "p1", EventID: "emit-no-time", CreatedAt: "not a time"},
		{Type: "lane.event", NotifyType: "ready", OwnerLane: "owner", PaneID: "p1", EventID: "emit-ready", CreatedAt: at(4 * time.Minute)},
	}
	for _, r := range records {
		r.Epoch = 1
		if _, err := writeLaneEmitRecord(root, r); err != nil {
			t.Fatal(err)
		}
	}
	got, ok, err := laneOwnerAskAt(root, "p1", "owner")
	if err != nil || !ok || !got.Equal(base.Add(4*time.Minute)) {
		t.Fatalf("newest ask=%v ok=%t err=%v", got, ok, err)
	}
	if _, ok, err := laneOwnerAskAt(root, "p3", "owner"); err != nil || ok {
		t.Fatalf("unknown pane: ok=%t err=%v", ok, err)
	}
	if _, ok, err := laneOwnerAskAt(t.TempDir(), "p1", "owner"); err != nil || ok {
		t.Fatalf("no events-lane dir: ok=%t err=%v", ok, err)
	}
}

func TestStallDesignTextIsBounded(t *testing.T) {
	key := strings.Repeat("a", 64)
	text := stallDesignText("job-x", "w:p", "owner", 45, key, strings.Repeat("screen ", 2000)+"tail")
	if !validLaneEventText(text) || len(text) > laneEventTextLimit || !strings.HasSuffix(text, "tail") {
		t.Fatalf("len=%d", len(text))
	}
	if !strings.HasPrefix(text, "[stall] job job-x pane w:p owner owner idle 45 min examination stall-examination/"+key+": ") {
		t.Fatalf("prefix lost: %.200q", text)
	}
}

// TestStallWorkerAnsweredAfterAsk: the owner answered the worker's question and
// the worker then stalled in a state the net does not recognise. The answer is
// the pane's last delivery, so the old question no longer means the worker is
// waiting: the stall still goes to the design lane. An ESC-prefixed question
// keeps the attempt signalled until the watcher records the answer as
// job.decision_resumed, so that case answers through the job ledger; a plain
// decision emit answers through a proven prompt submission (panewire prompt).
func TestStallWorkerAnsweredAfterAsk(t *testing.T) {
	for _, tc := range []struct {
		name    string
		askText string
		answer  func(t *testing.T, rig *roleStopRig, at time.Time)
	}{
		{name: "answer delivered by panewire prompt", askText: "which branch should I use?", answer: func(t *testing.T, rig *roleStopRig, at time.Time) {
			ms := at.UnixMilli()
			if _, err := rig.store.InsertDelivery(context.Background(), Delivery{DeliveryID: "answer-1", RequestedAtMS: ms, CompletedAtMS: ms, ResolvedPaneID: "workspace:pane-1", SubmissionResult: "submitted"}, ""); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "ESC answered, job.decision_resumed recorded", askText: "ESC: which branch?", answer: func(t *testing.T, rig *roleStopRig, at time.Time) {
			body := `{"kind":"job.decision_resumed","type":"job.decision_resumed","created_at":"` + at.UTC().Format(time.RFC3339) + `","job_id":"job-active"}`
			if err := os.WriteFile(filepath.Join(rig.q.root, "jobs", "job-active", "events", "00003-job.decision_resumed.json"), []byte(body), 0600); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			asked := rig.now.Add(-40 * time.Minute)
			path, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-question", Text: tc.askText, Epoch: 1, CreatedAt: asked.UTC().Format(time.RFC3339)})
			if err != nil {
				t.Fatal(err)
			}
			// The watcher orders events by file time, so the question's file is
			// stamped when it was asked, not when the test wrote it.
			if err := os.Chtimes(path, asked, asked); err != nil {
				t.Fatal(err)
			}
			tc.answer(t, rig, rig.now.Add(-20*time.Minute))
			runStallDesignScan(t, rig, nil)
			design, info, blockedToOwner := stallNoticesByLane(rig.owner, "panewire-design", "owner")
			if len(design) != 1 || len(info) != 1 || blockedToOwner {
				t.Fatalf("answered worker's stall was not reported to the design lane: events=%+v", rig.owner)
			}
		})
	}
}

// TestProvenDeliveryLastAt: only a proven submission to the pane counts; an
// unproven or composer-residue submission is not an answer the worker received.
func TestProvenDeliveryLastAt(t *testing.T) {
	store := NewMemoryStore(t)
	ctx := context.Background()
	base := time.Date(2026, 11, 29, 9, 0, 0, 0, time.UTC)
	for id, result := range map[string]string{"proven": "submitted", "unproven": "unproven", "residue": "composer_residue"} {
		ms := base.Add(time.Duration(len(id)) * time.Minute).UnixMilli()
		if _, err := store.InsertDelivery(ctx, Delivery{DeliveryID: id, RequestedAtMS: ms, CompletedAtMS: ms, ResolvedPaneID: "p1", SubmissionResult: result}, ""); err != nil {
			t.Fatal(err)
		}
	}
	got, ok, err := store.ProvenDeliveryLastAt(ctx, "p1")
	if err != nil || !ok || !got.Equal(time.UnixMilli(base.Add(6*time.Minute).UnixMilli())) {
		// "proven" is 6 characters; the later unproven rows must not win.
		t.Fatalf("last proven=%v ok=%t err=%v", got, ok, err)
	}
	if _, ok, err := store.ProvenDeliveryLastAt(ctx, "p2"); err != nil || ok {
		t.Fatalf("other pane: ok=%t err=%v", ok, err)
	}
}

// TestStallWaitingReexaminedAfterDelivery: the worker asked, the examination
// waited, then the owner's delivery came in and the pane stayed idle. The same
// episode must still reach the design lane on the retry, not stay silent.
func TestStallWaitingReexaminedAfterDelivery(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-question", Text: "which branch should I use?", Epoch: 1, CreatedAt: rig.now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)}); err != nil {
		t.Fatal(err)
	}
	rig.observe("idle", 1, rig.now)
	rig.q.hk.note = func(context.Context, string, string, string) error { return nil }
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) { return "idle screen\nlast screen lines", nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	for _, at := range []time.Time{rig.now, rig.now.Add(31 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
			t.Fatal(err)
		}
	}
	if len(rig.owner) != 0 {
		t.Fatalf("waiting worker got events: %+v", rig.owner)
	}
	// The owner answers with panewire prompt between the two passes.
	ms := rig.now.Add(31 * time.Minute).UnixMilli()
	if _, err := rig.store.InsertDelivery(ctx, Delivery{DeliveryID: "answer-2", RequestedAtMS: ms, CompletedAtMS: ms, ResolvedPaneID: "workspace:pane-1", SubmissionResult: "submitted"}, ""); err != nil {
		t.Fatal(err)
	}
	if err := m.scan(ctx, []HerdrAgentState{agent}, rig.now.Add(32*time.Minute)); err != nil {
		t.Fatal(err)
	}
	design, info, blockedToOwner := stallNoticesByLane(rig.owner, "panewire-design", "owner")
	if len(design) != 1 || len(info) != 1 || blockedToOwner {
		t.Fatalf("stall not re-examined after the delivery: events=%+v", rig.owner)
	}
}

// TestStallWaitingDoesNotHoldQuotaStop: a quota stop after the worker asked
// still reaches quota-stop policy, as it does without the ask.
func TestStallWaitingDoesNotHoldQuotaStop(t *testing.T) {
	installFakeHerdr(t, t.TempDir(), "#!/bin/sh\nprintf '%s\\n' '{\"agent\":\"codex\"}'\n")
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "blocked", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-ask", Text: "need input", Epoch: 1, CreatedAt: rig.now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)}); err != nil {
		t.Fatal(err)
	}
	rig.observe("idle", 1, rig.now)
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	data, err := os.ReadFile("testdata/quota-stop/codex.txt")
	if err != nil {
		t.Fatal(err)
	}
	m.read = func(context.Context, string) (string, error) { return string(data), nil }
	rig.q.read = m.read
	m.detect = func(context.Context, string, HerdrAgentState, string, string, time.Time) (quotastop.Stop, bool) {
		return quotastop.Stop{Pool: "codex", Reset: rig.now.Add(35 * time.Minute)}, true
	}
	agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	for _, at := range []time.Time{rig.now, rig.now.Add(31 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{agent}, at); err != nil {
			t.Fatal(err)
		}
	}
	if decision, reason := rig.decision(t); decision != "wait" {
		t.Fatalf("quota stop after an ask did not reach policy: decision=%q reason=%q", decision, reason)
	}
}

func TestStallCommandcodeCreditUsesQuotaStopPathHK8423(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":3,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	const screen = "Error: Retry failed after 1 attempts: Provider requested 1800000ms wait, exceeds retry.maxDelayMs (300000ms).\n" +
		"Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue\n" +
		"using the service. (type=rate_limit_error param=insufficient_quota)\n◔ DeepSeek V4.1 Flash\n"
	var detected quotastop.Stop
	notes := runStallDesignScan(t, rig, func(m *stallSafetyManager) {
		m.read = func(context.Context, string) (string, error) { return screen, nil }
		m.detect = func(_ context.Context, _ string, _ HerdrAgentState, pane, _ string, now time.Time) (quotastop.Stop, bool) {
			stop, _, ok := quotastop.Detect(pane, "omp", "", quotastop.DevinSessionEvidence{}, now, time.UTC)
			detected = stop
			return stop, ok
		}
	})
	if detected.Pool != "commandcode" || detected.CreditExhaustedAt.IsZero() {
		t.Fatalf("stall detector stop = %+v, want Command Code credit exhaustion", detected)
	}
	if len(notes) != 1 || !strings.Contains(notes[0], "quota stop submitted to policy") {
		t.Fatalf("stall notes = %v, want one quota-stop policy record", notes)
	}
	var pool, decision string
	if err := rig.store.db.QueryRow(`SELECT pool,decision FROM quota_stop_decisions WHERE decision<>'' ORDER BY created LIMIT 1`).Scan(&pool, &decision); err != nil || pool != "commandcode" || decision != "handover" {
		t.Fatalf("quota decision = pool %q decision %q err %v, want commandcode handover", pool, decision, err)
	}
	rig.manager.Tick(context.Background(), rig.now.Add(33*time.Minute))
	if len(rig.announce) != 1 || rig.announce[0].Pool != "commandcode" {
		t.Fatalf("quota handovers = %+v, want one Command Code handover", rig.announce)
	}
	for _, event := range rig.owner {
		if event.OwnerLane == "panewire-design" && event.NotifyType == "blocked" {
			t.Fatalf("quota stop was sent to stall design lane: %+v", event)
		}
	}
}

// TestStallWaitingClosesWhenWorkerResumes: a worker that asked, waited, and then
// went back to work must close its pending examination on the next pass. A
// pending row that keeps retrying after the worker resumed is the churn the
// gate's position prevents.
func TestStallWaitingClosesWhenWorkerResumes(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
	stallSafetyWatcherJournal(t, rig)
	ctx := context.Background()
	if _, err := writeLaneEmitRecord(rig.q.root, emitRecord{Type: "lane.event", NotifyType: "decision", OwnerLane: "owner", PaneID: "workspace:pane-1", EventID: "emit-question", Text: "which branch should I use?", Epoch: 1, CreatedAt: rig.now.Add(-20 * time.Minute).UTC().Format(time.RFC3339)}); err != nil {
		t.Fatal(err)
	}
	rig.observe("idle", 1, rig.now)
	rig.q.hk.note = func(context.Context, string, string, string) error { return nil }
	m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
	m.read = func(context.Context, string) (string, error) { return "idle screen\nlast screen lines", nil }
	m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
	idle := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: "codex"}
	for _, at := range []time.Time{rig.now, rig.now.Add(31 * time.Minute)} {
		if err := m.scan(ctx, []HerdrAgentState{idle}, at); err != nil {
			t.Fatal(err)
		}
	}
	var done int
	var result string
	query := func() {
		if err := rig.store.db.QueryRowContext(ctx, `SELECT action_done,action_result FROM stall_safety_examinations`).Scan(&done, &result); err != nil {
			t.Fatal(err)
		}
	}
	query()
	if done != 0 {
		t.Fatalf("waiting examination should stay pending: action_done=%d result=%q", done, result)
	}
	// The worker resumes work: its pane is observed working, which ends the episode.
	rig.observe("working", 2, rig.now.Add(32*time.Minute))
	working := idle
	working.Status = "working"
	if err := m.scan(ctx, []HerdrAgentState{working}, rig.now.Add(32*time.Minute)); err != nil {
		t.Fatal(err)
	}
	query()
	if done != 1 || len(rig.owner) != 0 {
		t.Fatalf("resumed worker's examination did not close: action_done=%d result=%q events=%+v", done, result, rig.owner)
	}
}
