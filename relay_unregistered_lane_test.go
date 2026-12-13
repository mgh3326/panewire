package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"path/filepath"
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
	} else {
		var notice hubJobEventPayload
		if err := json.Unmarshal([]byte(notices[0]), &notice); err != nil {
			t.Fatal(err)
		}
		if !validOwnerInfoNotice(notice.Notice) {
			t.Fatalf("undeliverable info notice lacks owner-notify metadata: %+v", notice)
		}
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

func TestJobIDRewriteUsesEffectiveInboxLane_hk8956(t *testing.T) {
	h, _, now := deliveryStageHub(t)
	target := &hubAgent{machineID: "node-b", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.mu.Lock()
	h.nodes = map[string]*hubNodeRecord{
		"node-a": {machineID: "node-a", agent: sender, state: "connected"},
		"node-b": {machineID: "node-b", agent: target, state: "connected"},
	}
	h.jobs["job-inbox"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-inbox", AgentLabel: "lane-design", Pane: "design-pane"}, Node: "node-b"}
	h.mu.Unlock()
	h.inbox.policy.legacy = false
	h.inbox.policy.Relay.DesignLanes = []string{"lane-design"}
	event := hubJobEventPayload{JobID: laneEventTransportID("job-inbox", "ev-inbox"), Epoch: 1, OwnerLane: "job-inbox", EventID: "ev-inbox", NotifyType: "info", Text: "review requested", PaneID: "source-pane"}
	if result := h.relayLaneEvent(event, sender); result.PersistFailed {
		t.Fatalf("relay result=%+v", result)
	}
	var lane, class string
	if err := h.inbox.store.db.QueryRow(`SELECT lane,class FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&lane, &class); err != nil {
		t.Fatal(err)
	}
	if lane != "lane-design" || class != "inbox" || len(target.relays) != 0 {
		t.Fatalf("inbox lane/class=%q/%q pane directives=%d", lane, class, len(target.relays))
	}
	unknownDesignEvent := hubJobEventPayload{JobID: laneEventTransportID("lane-design", "ev-design-inbox"), Epoch: 1, OwnerLane: "lane-design", EventID: "ev-design-inbox", NotifyType: "info", Text: "design inbox item", PaneID: "source-pane"}
	if result := h.relayLaneEvent(unknownDesignEvent, sender); result.PersistFailed {
		t.Fatalf("design inbox relay=%+v", result)
	}
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	h.retryUndeliverableInboxNotices(t.Context())
	for _, item := range []hubJobEventPayload{event, unknownDesignEvent} {
		settled, _, err := h.inbox.store.undeliverable(relayEventDedupeKey("lane.event", item))
		if err != nil || settled {
			t.Fatalf("inbox-only %s became undeliverable=%t err=%v", item.EventID, settled, err)
		}
	}
}

func TestEndedJobIdLaneGetsExistingUndeliverableDisposition_hk8956(t *testing.T) {
	h, server, _ := deliveryStageHub(t)
	closedAt := h.now().Add(-time.Minute)
	h.mu.Lock()
	h.jobs["job-ended-id"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-ended-id", AgentLabel: "lane-ended", OwnerLane: "lane-owner", Pane: "ended-pane", LastEventKind: "job.completed"}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: closedAt, PaneGoneReason: "job_completed"}
	h.mu.Unlock()
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
	h.mu.Lock()
	h.jobs["job-sender"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", agent: sender, state: "connected"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("job-ended-id", "ev-ended-id"), Epoch: 1, OwnerLane: "job-ended-id", EventID: "ev-ended-id", Text: "review requested", PaneID: "source-pane"}
	if result := h.relayLaneEvent(event, sender); result.PersistFailed {
		t.Fatalf("relay result=%+v", result)
	}
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageUndeliverable || state["reason"] != relayUndeliverableReason {
		t.Fatalf("ended job-ID stage/reason=%v/%v", state["stage"], state["reason"])
	}
	if got := len(undeliverableNoticeRows(t, h, "lane-sender")); got != 1 {
		t.Fatalf("sender bounce count=%d, want one", got)
	}
}

func TestUnknownLaneBounceWaitsForAvailableRouteFile_hk8956(t *testing.T) {
	h, server, now := deliveryStageHub(t)
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	event := hubJobEventPayload{JobID: laneEventTransportID("missing-lane", "ev-file-error"), Epoch: 1, OwnerLane: "missing-lane", EventID: "ev-file-error", Text: "review requested", PaneID: "source-pane"}
	if result := h.relayLaneEvent(event, sender); result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	h.reportRelayPath = filepath.Join(t.TempDir(), "temporarily-unavailable-lanes.json")
	h.retryUndeliverableInboxNotices(t.Context())
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageQueued {
		t.Fatalf("missing route file settled event: stage=%v", state["stage"])
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{}}`)
	h.retryUndeliverableInboxNotices(t.Context())
	state = deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageUndeliverable {
		t.Fatalf("confirmed missing lane stage=%v, want undeliverable", state["stage"])
	}
}

func TestUnknownLaneDispositionKeepsKnownRelayID_hk8956(t *testing.T) {
	h, _, now := deliveryStageHub(t)
	event := hubJobEventPayload{JobID: laneEventTransportID("missing-lane", "ev-relay-id"), Epoch: 1, OwnerLane: "missing-lane", EventID: "ev-relay-id", Text: "review requested"}
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, event.OwnerLane, "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	stored := handoffkeepRelayEvent{ID: 739, Kind: "lane.event", EventID: event.EventID, OwnerLane: event.OwnerLane}
	if !h.declareUndeliverable(key, event, reportRelayRoute{}, stored) {
		t.Fatal("undeliverable disposition was not recorded")
	}
	var relayID, noRelay, retired int
	if err := h.inbox.store.db.QueryRow(`SELECT relay_id,undeliverable_no_relay,undeliverable_relay_retired FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&relayID, &noRelay, &retired); err != nil {
		t.Fatal(err)
	}
	if relayID != int(stored.ID) || noRelay != 0 || retired != 0 {
		t.Fatalf("relay_id/no_relay/retired=%d/%d/%d", relayID, noRelay, retired)
	}
}

func TestEndedJobIDEventStoredUnderRoutedLaneBouncesOnce_hk8960(t *testing.T) {
	h, server, _ := deliveryStageHub(t)
	target := &hubAgent{machineID: "node-b", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.mu.Lock()
	h.jobs["job-routed"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-routed", AgentLabel: "lane-routed", Pane: "worker-pane"}, Node: "node-b"}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", agent: sender, state: "connected"}
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", agent: target, state: "connected"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("job-routed", "ev-job-ended"), Epoch: 1, OwnerLane: "job-routed", EventID: "ev-job-ended", Text: "review requested", PaneID: "w1:p1"}
	if result := h.relayLaneEvent(event, sender); result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	var storedLane string
	if err := h.inbox.store.db.QueryRow(`SELECT lane FROM lane_inbox WHERE event_id=?`, event.EventID).Scan(&storedLane); err != nil {
		t.Fatal(err)
	}
	if storedLane != "lane-routed" {
		t.Fatalf("stored lane=%q, want effective lane lane-routed", storedLane)
	}
	h.mu.Lock()
	job := h.jobs["job-routed"]
	job.Completed, job.PaneGone, job.PaneGoneAt, job.PaneGoneReason = true, true, h.now(), "job_completed"
	h.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageUndeliverable {
		t.Fatalf("stage=%v, want undeliverable", state["stage"])
	}
	if notices := undeliverableNoticeRows(t, h, "lane-a"); len(notices) != 1 {
		t.Fatalf("sender notices=%d, want one", len(notices))
	}
	h.retryUndeliverableInboxNotices(t.Context())
	if notices := undeliverableNoticeRows(t, h, "lane-a"); len(notices) != 1 {
		t.Fatalf("repeat scan created %d sender notices, want one", len(notices))
	}
}

func TestDisconnectedJobIDEventIgnoresStaleLabelJobBinding_hk8960(t *testing.T) {
	h, server, _ := deliveryStageHub(t)
	target := &hubAgent{machineID: "node-b", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	sender := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-a":{"machine":"node-a","pane":"w1:p1"},"lane-routed":{"machine":"node-c","pane":"old-pane","job":"job-old"}}}`)
	h.mu.Lock()
	h.jobs["job-routed"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-routed", AgentLabel: "lane-routed", Pane: "worker-pane"}, Node: "node-b"}
	h.jobs["job-old"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "job-old", AgentLabel: "lane-routed", Pane: "old-pane"}, Node: "node-c", Completed: true, PaneGone: true, PaneGoneAt: h.now().Add(-time.Minute), PaneGoneReason: "job_completed"}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", agent: sender, state: "connected"}
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", agent: target, state: "connected"}
	h.mu.Unlock()
	event := hubJobEventPayload{JobID: laneEventTransportID("job-routed", "ev-disconnected-job"), Epoch: 1, OwnerLane: "job-routed", EventID: "ev-disconnected-job", Text: "review requested", PaneID: "w1:p1"}
	if result := h.relayLaneEvent(event, sender); result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	h.mu.Lock()
	h.nodes["node-b"].agent = nil
	h.mu.Unlock()
	h.retryUndeliverableInboxNotices(t.Context())
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageQueued || len(undeliverableNoticeRows(t, h, "lane-a")) != 0 {
		t.Fatalf("live disconnected job was bounced via stale label route: stage=%v notices=%v", state["stage"], undeliverableNoticeRows(t, h, "lane-a"))
	}
}

func TestInvalidConfiguredRouteEntryDoesNotBounceLane_hk8960(t *testing.T) {
	h, server, now := deliveryStageHub(t)
	event := hubJobEventPayload{JobID: laneEventTransportID("missing-route", "ev-invalid-route"), Epoch: 1, OwnerLane: "missing-route", EventID: "ev-invalid-route", Text: "review requested", PaneID: "w1:p1"}
	if result := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}); result.PersistFailed {
		t.Fatalf("initial relay=%+v", result)
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"missing-route":{"machine":"invalid machine","pane":"worker-pane"}}}`)
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	h.retryUndeliverableInboxNotices(t.Context())
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageQueued || len(undeliverableNoticeRows(t, h, "lane-a")) != 0 {
		t.Fatalf("invalid configured route settled event: stage=%v notices=%v", state["stage"], undeliverableNoticeRows(t, h, "lane-a"))
	}
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"unrelated-lane":{"machine":"invalid machine","pane":"worker-pane"}}}`)
	h.retryUndeliverableInboxNotices(t.Context())
	state = deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageUndeliverable {
		t.Fatalf("unrelated invalid entry blocked confirmed absence: stage=%v", state["stage"])
	}
}

func TestAcceptedWorkerTrialInboxItemDoesNotBounceAfterExpiry_hk8960(t *testing.T) {
	h, server, now := deliveryStageHub(t)
	h.inbox.policy.legacy = false
	h.inbox.policy.Relay.WorkerInboxTrial = []string{"worker-trial"}
	h.inbox.policy.Relay.trialUntil = now.Add(time.Second)
	event := hubJobEventPayload{JobID: laneEventTransportID("worker-trial", "ev-trial-inbox"), Epoch: 1, OwnerLane: "worker-trial", EventID: "ev-trial-inbox", Text: "review requested", PaneID: "w1:p1"}
	if result := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}); result.PersistFailed {
		t.Fatalf("trial relay=%+v", result)
	}
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageInboxOnly {
		t.Fatalf("trial event stage=%v, want accepted inbox_only", state["stage"])
	}
	*now = now.Add(relayUnregisteredLaneGrace + time.Second)
	h.retryUndeliverableInboxNotices(t.Context())
	state = deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageInboxOnly || len(undeliverableNoticeRows(t, h, "lane-a")) != 0 {
		t.Fatalf("expired trial bounced accepted item: stage=%v notices=%v", state["stage"], undeliverableNoticeRows(t, h, "lane-a"))
	}
}
