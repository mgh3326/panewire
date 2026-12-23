package panewire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

const t10241Lanes = `{"lanes":{
 "handoffkeep-design":{"machine":"machine-a","pane":"w1:design"},
 "operator-desk":{"machine":"machine-a","pane":"w1:desk"},
 "worker-3404":{"machine":"machine-a","pane":"w1:worker","parent":"handoffkeep-design"},
 "plain-lane":{"machine":"machine-a","pane":"w1:plain"}
}}`

func t10241Hub(t *testing.T, path string, hk *handoffkeepRelayClient) *HubServer {
	t.Helper()
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"},
		ReportRelayPath:    r20LanesFile(t, t10241Lanes),
		DeliveryPolicyPath: "default",
		InboxStorePath:     path,
		handoffkeep:        hk,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	return h
}

func t10241SendLost(t *testing.T, node *websocket.Conn, event hubJobEventPayload, final bool) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"job_id": event.JobID, "epoch": event.Epoch, "owner_lane": event.OwnerLane,
		"event_id": event.EventID, "reason": event.Reason, "pane_id": event.PaneID,
		"agent_label": event.AgentLabel, "final": final,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := wsjson.Write(t.Context(), node, hubClientWireEvent(hubClientEvent{Kind: "job.lost", Payload: payload})); err != nil {
		t.Fatal(err)
	}
}

func TestFailedSpawnEndIsKeptHKOnlyForEveryOwnerLane_t10241(t *testing.T) {
	fake, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	hub, _, jobs, held := roleHolderHub(t, hubSpawnOutcome{RC: 0, Host: "machine-a", Pane: roleHeldPane}, "lost", "succeeded")
	hub.handoffkeep = hk
	hub.reportRelayPath = r20LanesFile(t, t10241Lanes)
	hub.mu.Lock()
	hub.jobs["test-job"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "test-job", OwnerLane: "handoffkeep-design", Epoch: 1}, Node: "machine-a", FencedNodes: map[string]uint64{}}
	for _, lane := range []string{"operator-desk", "worker-3404", "plain-lane"} {
		job := "failed-spawn-" + lane
		hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, OwnerLane: lane, Epoch: 1}, Node: "machine-a", FencedNodes: map[string]uint64{}}
	}
	hub.mu.Unlock()
	if jobs == nil || held.Request.RequestID == "" {
		t.Fatal("the fixture did not hold the task role")
	}
	server := httptest.NewServer(hub.Handler())
	t.Cleanup(server.Close)
	node := t14NamedNode(t, hub, server, "machine-a", true, true)

	cases := []struct{ job, lane string }{
		{"test-job", "handoffkeep-design"},
		{"failed-spawn-operator-desk", "operator-desk"},
		{"failed-spawn-worker-3404", "worker-3404"},
		{"failed-spawn-plain-lane", "plain-lane"},
	}
	for _, tc := range cases {
		event := hubJobEventPayload{JobID: tc.job, Epoch: 1, OwnerLane: tc.lane, EventID: "00001-job.lost.json", Reason: "failed_spawn", PaneID: "w1:failed", AgentLabel: tc.job}
		t10241SendLost(t, node, event, true)
		ack := nodeFrameOfType(t, node, "relay.persisted", time.Second)
		if ack == nil || string(ack["kind"]) != `"job.lost"` || string(ack["producer_event_id"]) != `"00001-job.lost.json"` {
			t.Fatalf("lane %s persisted ack=%v, want the node event acknowledgement", tc.lane, ack)
		}
		rows, delivered := t4270Rows(fake, tc.job)
		if len(rows) != 1 || delivered[0] != "hub/filtered:failed-spawn-ended" {
			t.Fatalf("lane %s rows=%+v delivered_to=%q", tc.lane, rows, delivered)
		}
		if items, err := hub.inbox.store.list(tc.lane, false); err != nil || len(items) != 0 {
			t.Fatalf("lane %s inbox=%+v err=%v", tc.lane, items, err)
		}
		if t5351JobSettled(hub) == false && tc.job == "test-job" {
			t.Fatal("the hub job record was not ended")
		}
		if tc.job == "test-job" && t5351Reserved(t, hub) {
			t.Fatal("the final loss did not release its task role")
		}
		// A replay of the same producer event remains filtered even though hk's
		// stored row need not carry the node-only final flag.
		t10241SendLost(t, node, event, false)
		if replayAck := nodeFrameOfType(t, node, "relay.persisted", time.Second); replayAck == nil {
			t.Fatalf("lane %s retry got no persisted acknowledgement", tc.lane)
		}
		hub.mu.Lock()
		agent := hub.nodes["machine-a"].agent
		hub.mu.Unlock()
		if got := t3426Injected(agent); len(got) != 0 {
			t.Fatalf("lane %s was injected or woken: %+v", tc.lane, got)
		}
	}
}

func TestFailedSpawnEndUndeliveredHKReplayStaysHKOnly_t10241(t *testing.T) {
	fake, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	h := t10241Hub(t, path, hk)
	fake.seedUndelivered(handoffkeepRelayEvent{ID: 941, Kind: "job.lost", JobID: "replay-failed-spawn", Epoch: 1, OwnerLane: "operator-desk", Machine: "machine-a", PaneID: "w1:desk", EventID: "00001-job.lost.json", Reason: "failed_spawn"})
	h.Close()
	h2 := t10241Hub(t, path, hk)
	fake.mu.Lock()
	replay := fake.undelivere[0]
	fake.mu.Unlock()
	if !h2.replayInbox(replay) {
		t.Fatal("the replayed row was not consumed after hub rebuild")
	}
	if items, err := h2.inbox.store.list("operator-desk", false); err != nil || len(items) != 0 {
		t.Fatalf("rebuilt inbox=%+v err=%v", items, err)
	}
	rows, delivered := t4270Rows(fake, "replay-failed-spawn")
	if len(rows) != 1 || delivered[0] != "hub/filtered:failed-spawn-ended" {
		t.Fatalf("replayed rows=%+v delivered_to=%q", rows, delivered)
	}
}

func TestFailedSpawnEndFilterPreservesOtherRelayEvents_t10241(t *testing.T) {
	fake, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	h := t10241Hub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
	agent := &hubAgent{machineID: "machine-a", relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
	h.mu.Lock()
	h.nodes["machine-a"] = &hubNodeRecord{machineID: "machine-a", state: "connected", agent: agent, sessionSnapshot: &hubSessionSnapshotRecord{sessions: []HubSession{{PaneID: "w1:desk", Status: "idle", Harness: "claude"}}, snapshotStatus: hubSnapshotStatusOK, receivedAt: time.Now()}}
	h.mu.Unlock()
	cases := []struct{ kind, reason, job string }{
		{"job.lost", "pane_gone", "other-pane-gone"},
		{"job.lost", "hub_close", "other-hub-close"},
		{"job.lost", "quota_stop", "other-quota-stop"},
		{"job.lost", "unknown_reason", "other-unknown"},
		{"job.lost", "failed_spawn_unworked", "other-unworked"},
		{"job.revoked", "failed_spawn", "other-revoked"},
	}
	for i, tc := range cases {
		event := hubJobEventPayload{JobID: tc.job, Epoch: 1, OwnerLane: "operator-desk", EventID: "event-" + tc.job, Reason: tc.reason}
		h.relayJobEventFrom("machine-a", tc.kind, event)
		items, err := h.inbox.store.list("operator-desk", false)
		if err != nil {
			t.Fatal(err)
		}
		if len(items) != i+1 {
			t.Fatalf("%s/%s created %d inbox items, want %d: %+v", tc.kind, tc.reason, len(items), i+1, items)
		}
		for _, row := range fake.rows {
			if row.JobID == tc.job && strings.HasPrefix(row.DeliveredTo, "hub/filtered:") {
				t.Fatalf("%s/%s was filtered as %+v", tc.kind, tc.reason, row)
			}
		}
	}
	h.flushInboxWakes()
	wakes := t3426Injected(agent)
	if len(wakes) != 1 || wakes[0].Pane != "w1:desk" || !strings.Contains(wakes[0].Text, "operator-desk:") {
		t.Fatalf("other relay events did not wake operator-desk once: %+v", wakes)
	}
}

func TestFailedSpawnEndHKReceiptFailureAndNoClient_t10241(t *testing.T) {
	t.Run("refused write", func(t *testing.T) {
		fake, hk, closeHK := newFakeHandoffkeep(t)
		t.Cleanup(closeHK)
		fake.status = http.StatusInternalServerError
		h := t10241Hub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
		agent := &hubAgent{machineID: "machine-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
		h.mu.Lock()
		h.nodes["machine-a"] = &hubNodeRecord{machineID: "machine-a", state: "connected", agent: agent}
		h.mu.Unlock()
		event := hubJobEventPayload{JobID: "refused-filter", Epoch: 1, OwnerLane: "operator-desk", EventID: "refused-event", Reason: fleet.SweepFailedSpawn}
		h.relayJobEventFromContext(context.Background(), "machine-a", "job.lost", event)
		if items, err := h.inbox.store.list("operator-desk", false); err != nil || len(items) != 0 {
			t.Fatalf("refused write inbox=%+v err=%v", items, err)
		}
		select {
		case ack := <-agent.persisted:
			t.Fatalf("refused hk write acknowledged node event: %+v", ack)
		default:
		}
	})

	t.Run("refused mark", func(t *testing.T) {
		fake, hk, closeHK := newFakeHandoffkeep(t)
		t.Cleanup(closeHK)
		fake.deliveredStatus = http.StatusInternalServerError
		h := t10241Hub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
		agent := &hubAgent{machineID: "machine-a", relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
		h.mu.Lock()
		h.nodes["machine-a"] = &hubNodeRecord{machineID: "machine-a", state: "connected", agent: agent}
		h.mu.Unlock()
		event := hubJobEventPayload{JobID: "refused-mark", Epoch: 1, OwnerLane: "operator-desk", EventID: "refused-mark-event", Reason: fleet.SweepFailedSpawn}
		h.relayJobEventFromContext(context.Background(), "machine-a", "job.lost", event)
		if items, err := h.inbox.store.list("operator-desk", false); err != nil || len(items) != 0 {
			t.Fatalf("refused mark inbox=%+v err=%v", items, err)
		}
		select {
		case ack := <-agent.persisted:
			t.Fatalf("refused hk mark acknowledged node event: %+v", ack)
		default:
		}
	})

	t.Run("no hk client", func(t *testing.T) {
		h := t10241Hub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), nil)
		event := hubJobEventPayload{JobID: "no-hk-filter", Epoch: 1, OwnerLane: "operator-desk", EventID: "no-hk-event", Reason: fleet.SweepFailedSpawn}
		h.relayJobEventFrom("machine-a", "job.lost", event)
		items, err := h.inbox.store.list("operator-desk", false)
		if err != nil || len(items) != 1 || items[0].Kind != "job.lost" {
			t.Fatalf("no-hk path items=%+v err=%v, want ordinary inbox path", items, err)
		}
	})

	t.Run("another event owns the row", func(t *testing.T) {
		fake, hk, closeHK := newFakeHandoffkeep(t)
		t.Cleanup(closeHK)
		fake.seedUndelivered(handoffkeepRelayEvent{ID: 950, Kind: "job.lost", JobID: "collision", Epoch: 1, OwnerLane: "operator-desk", Machine: "machine-a", EventID: "first-event", Reason: fleet.SweepFailedSpawn})
		h := t10241Hub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), hk)
		event := hubJobEventPayload{JobID: "collision", Epoch: 1, OwnerLane: "operator-desk", EventID: "second-event", Reason: fleet.SweepFailedSpawn}
		h.relayJobEventFrom("machine-a", "job.lost", event)
		items, err := h.inbox.store.list("operator-desk", false)
		if err != nil || len(items) != 1 || items[0].Event.EventID != event.EventID {
			t.Fatalf("collision inbox=%+v err=%v, want the second event", items, err)
		}
	})
}
