package panewire

import (
	"encoding/json"
	"io"
	"log/slog"
	"path/filepath"
	"testing"
	"time"
)

func dispositionHub(t *testing.T, storePath string) (*HubServer, *fakeHandoffkeep, func()) {
	t.Helper()
	fake, hk, closeServer := newFakeHandoffkeep(t)
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": ackStateOperatorToken, "node-a": ackStateNodeAToken},
		ReportRelayPath:    r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`),
		DeliveryPolicyPath: "default", InboxStorePath: storePath,
		handoffkeep: hk,
		Now:         func() time.Time { return time.Date(2026, 11, 30, 7, 9, 41, 0, time.UTC) },
		Logger:      slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		closeServer()
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	return h, fake, closeServer
}

func dispositionEvent(id string) hubJobEventPayload {
	return hubJobEventPayload{JobID: laneEventTransportID("lane-dead", id), Epoch: 1, OwnerLane: "lane-dead", EventID: id, Text: "review requested", PaneID: "source-pane", SourceLane: "lane-sender"}
}

func addEndedDispositionJob(h *HubServer, at time.Time) {
	h.mu.Lock()
	h.jobs["job-ended"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-ended", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "dead-pane"}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: at, PaneGoneReason: "pane_absent"}
	h.mu.Unlock()
}

func TestUndeliverableInboxOnlyNoticeFailureRecovers(t *testing.T) {
	h, fake, closeServer := dispositionHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"))
	defer closeServer()
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	event := dispositionEvent("inbox-only-recovery")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "inbox", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	pending, err := h.inbox.store.pendingUndeliverableNotices()
	if err != nil || len(pending) != 1 {
		t.Fatalf("pending=%d err=%v", len(pending), err)
	}
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil || stage != laneInboxStageUndeliverable {
		t.Fatalf("inbox-only row stage=%q err=%v", stage, err)
	}
	fake.mu.Lock()
	fake.failPostOwnerLane = "lane-sender"
	fake.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	fake.mu.Lock()
	fake.failPostOwnerLane = ""
	fake.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("recovered sender notices=%d owner=%d, want 1", got, len(undeliverableNoticeRows(t, h, "lane-owner")))
	}
	var filed int
	if err := h.inbox.store.db.QueryRow(`SELECT undeliverable_notices_filed FROM lane_inbox WHERE event_key=?`, key).Scan(&filed); err != nil || filed != 1 {
		t.Fatalf("notices_filed=%d err=%v", filed, err)
	}
}

func TestUndeliverableRetireFailureRetriesAfterRestart(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	h, fake, closeServer := dispositionHub(t, path)
	defer closeServer()
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	event := dispositionEvent("retire-restart")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET relay_id=77 WHERE event_key=?`, key); err != nil {
		t.Fatal(err)
	}
	fake.seedUndelivered(handoffkeepRelayEvent{ID: 77, Kind: "lane.event", OwnerLane: event.OwnerLane, EventID: event.EventID, JobID: event.JobID, Machine: "node-a", PaneID: event.PaneID})
	fake.mu.Lock()
	fake.deliveredFailIDs = map[int64]bool{77: true}
	fake.mu.Unlock()
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	h.retryUndeliverableInboxNotices(t.Context())
	_ = h.Close()
	fake.mu.Lock()
	fake.deliveredFailIDs = nil
	fake.mu.Unlock()
	h2, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": ackStateOperatorToken, "node-a": ackStateNodeAToken},
		ReportRelayPath:    r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`),
		DeliveryPolicyPath: "default", InboxStorePath: path, handoffkeep: h.handoffkeep,
		Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h2.Close() })
	h2.retryUndeliverableInboxNotices(t.Context())
	var retired int
	if err := h2.inbox.store.db.QueryRow(`SELECT undeliverable_relay_retired FROM lane_inbox WHERE event_key=?`, key).Scan(&retired); err != nil || retired != 1 {
		t.Fatalf("relay_retired=%d err=%v", retired, err)
	}
}

func TestUndeliverableSupersededResendFilesNoNotice(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("superseded-no-bounce")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.db.Exec(`UPDATE lane_inbox SET superseded_at=? WHERE event_key=?`, h.now().UnixMilli(), key); err != nil {
		t.Fatal(err)
	}
	if h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("superseded row accepted an undeliverable decision")
	}
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 0 {
		t.Fatalf("superseded row filed %d notices", got)
	}
}

func TestUndeliverableRecoveryUsesRecordedSourceLane(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	addEndedDispositionJob(h, h.now().Add(-time.Minute))
	event := dispositionEvent("source-lane-reuse")
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}) {
		t.Fatal("undeliverable decision was not recorded")
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-reused":{"machine":"node-a","pane":"source-pane"}}}`)
	h.retryUndeliverableInboxNotices(t.Context())
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("original source lane notices=%d, want 1", got)
	}
	if got := len(undeliverableNoticeRows(t, h, "lane-reused")); got != 0 {
		t.Fatalf("reused pane occupant received %d notices", got)
	}
}

func TestLaneEventSourceLaneIsHubOwnedAtReceipt(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs["source-job"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "source-job", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.mu.Unlock()
	event := dispositionEvent("source-lane-provenance")
	event.SourceLane = "producer-forgery"
	if got := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 2), persisted: make(chan hubRelayPersistedEvent, 2)}); got.PersistFailed {
		t.Fatalf("relay failed: %+v", got)
	}
	var payload string
	if err := h.inbox.store.db.QueryRow(`SELECT payload FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&payload); err != nil {
		t.Fatal(err)
	}
	var stored hubJobEventPayload
	if err := json.Unmarshal([]byte(payload), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.SourceLane != "lane-sender" {
		t.Fatalf("stored source lane=%q, want hub-resolved lane-sender", stored.SourceLane)
	}
}

func TestUndeliverableNoticeReloadDoesNotBounceHubNotice(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	closedAt := h.now().Add(-time.Minute)
	addEndedDispositionJob(h, closedAt)
	h.mu.Lock()
	h.jobs["job-sender"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.mu.Unlock()
	event := dispositionEvent("original-to-dead-lane")
	if got := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}); got.PersistFailed {
		t.Fatalf("relay failed: %+v", got)
	}
	rows := undeliverableNoticeRows(t, h, "lane-sender")
	if len(rows) != 1 {
		t.Fatalf("initial notices=%d, want one", len(rows))
	}
	var notice hubJobEventPayload
	if err := json.Unmarshal([]byte(rows[0]), &notice); err != nil {
		t.Fatal(err)
	}
	// Rebuild process-local relay identities to exercise the durable 200 reload.
	h.mu.Lock()
	h.relayDedupe = make(map[string]int64)
	h.lanePersisted = make(map[string]int64)
	h.laneEventSHA = make(map[string]string)
	h.lanePersistedOrder = lruIndex[string]{}
	h.laneEventSHAOrder = lruIndex[string]{}
	h.mu.Unlock()
	h.relayLaneEvent(notice, nil)
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("reloaded hub notice bounced into %d notices", got)
	}
}

func TestClearHubJobPaneGoneAllowsSecondClosureTime(t *testing.T) {
	first := time.Date(2026, 11, 30, 7, 0, 0, 0, time.UTC)
	second := first.Add(time.Hour)
	hk := &ownerFenceHK{record: map[string]any{"state": "spawned", "owner_node": "machine-b", "owner_epoch": float64(2)}}
	h, _ := ownerFenceHub(t, hk)
	rec := h.jobs["fenced-job"]
	markHubJobPaneGone(rec, first, "first")
	intent := hubOwnerTransfer{Job: "fenced-job", From: "machine-a", To: "machine-b", Epoch: 1}
	if err := h.saveOwnerTransfer(intent); err != nil {
		t.Fatal(err)
	}
	if !h.recoverOwnerTransfer(t.Context(), intent) {
		t.Fatal("owner transfer did not recover")
	}
	markHubJobPaneGone(rec, second, "second")
	if !rec.PaneGone || !rec.PaneGoneAt.Equal(second) || rec.PaneGoneReason != "second" {
		t.Fatalf("second pane closure=%+v", rec)
	}
}
