package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"
)

func TestLaneEventJobIDRoutesToRegisteredAgentLane_hk8956(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	target := &hubAgent{machineID: "node-b", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.mu.Lock()
	h.nodes = map[string]*hubNodeRecord{
		"node-a": {machineID: "node-a", agent: sender, state: "connected"},
		"node-b": {machineID: "node-b", agent: target, state: "connected"},
	}
	h.jobs["job-target"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-target", AgentLabel: "lane-target", Pane: "worker-pane"}, Node: "node-b"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("job-target", "ev-job-route"), Epoch: 1, OwnerLane: "job-target", EventID: "ev-job-route", Text: "review requested", PaneID: "source-pane"}
	result := h.relayLaneEvent(event, sender)
	if !result.Routed || result.Machine != "node-b" {
		t.Fatalf("relay result=%+v", result)
	}
	select {
	case directive := <-target.relays:
		if directive.Pane != "worker-pane" {
			t.Fatalf("directive=%+v", directive)
		}
	default:
		t.Fatal("job lane did not receive the event")
	}
	var payload hubJobEventPayload
	var raw string
	if err := h.inbox.store.db.QueryRow(`SELECT payload FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(raw), &payload); err != nil {
		t.Fatal(err)
	}
	if payload.OwnerLane != "job-target" || payload.RoutedLane != "lane-target" {
		t.Fatalf("stored original/rewrite lanes=%q/%q", payload.OwnerLane, payload.RoutedLane)
	}
}

func TestEmitHubRouteAnswerPrintsWarningAndKeepsSuccess_hk8956(t *testing.T) {
	payload := []byte(`{"type":"relay.persisted","job_id":"job-target","kind":"lane.event","epoch":1,"report_path":"","reason":"","event_id":17,"lane":"job-target","producer_event_id":"ev-route","routed_lane":"lane-target"}`)
	answer, ok := parseHubOutbound(payload)
	if !ok || answer.RoutedLane != "lane-target" {
		t.Fatalf("parsed route answer=%+v ok=%t", answer, ok)
	}
	warning := "emit: hub rewrote lane job-target to job lane lane-target"
	var stderr bytes.Buffer
	if code := reportEmitPushResult(&stderr, emitPushResult{reached: true, ok: true, warning: warning}); code != ExitOK || stderr.String() != warning+"\n" {
		t.Fatalf("code=%d stderr=%q", code, stderr.String())
	}
}

func TestUnknownLaneEventBouncesAfterRegistrationWindow_hk8956(t *testing.T) {
	h, server, now := deliveryStageHub(t)
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
	h.mu.Lock()
	h.jobs["job-sender"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", agent: sender, state: "connected"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("never-registered", "ev-bounce"), Epoch: 1, OwnerLane: "never-registered", EventID: "ev-bounce", Text: "review requested", PaneID: "source-pane"}
	result := h.relayLaneEvent(event, sender)
	if result.Routed || result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	h.retryUndeliverableInboxNotices(t.Context())
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageUndeliverable {
		t.Fatalf("stage=%v, want undeliverable", state["stage"])
	}
	settled, err := h.inbox.store.settled(relayEventDedupeKey("lane.event", event))
	if err != nil || !settled {
		t.Fatalf("settled=%t err=%v", settled, err)
	}
	if notices := undeliverableNoticeRows(t, h, "lane-sender"); len(notices) != 1 {
		t.Fatalf("sender notices=%d, want 1", len(notices))
	}
	h.retryUndeliverableInboxNotices(context.Background())
	if notices := undeliverableNoticeRows(t, h, "lane-sender"); len(notices) != 1 {
		t.Fatalf("repeat scan created %d notices, want one", len(notices))
	}
}

func TestLaneRegistersInsideUnroutedGraceAndReceivesEvent_hk8956(t *testing.T) {
	h, _, now := deliveryStageHub(t)
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	target := &hubAgent{machineID: "node-b", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.mu.Lock()
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", agent: sender, state: "connected"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("lane-late", "ev-late"), Epoch: 1, OwnerLane: "lane-late", EventID: "ev-late", Text: "review requested", PaneID: "source-pane"}
	if result := h.relayLaneEvent(event, sender); result.Routed || result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-late":{"machine":"node-b","pane":"late-pane"}}}`)
	h.mu.Lock()
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", agent: target, state: "connected"}
	h.mu.Unlock()
	*now = now.Add(5 * time.Second)
	h.retryUndeliverableInboxNotices(t.Context())
	h.replayUndeliveredLaneEvents(context.Background())
	select {
	case directive := <-target.relays:
		if directive.Pane != "late-pane" {
			t.Fatalf("directive=%+v", directive)
		}
	default:
		t.Fatal("registered lane did not receive queued event")
	}
	if len(undeliverableNoticeRows(t, h, "lane-sender")) != 0 {
		t.Fatal("event was bounced despite registration inside the window")
	}
}
