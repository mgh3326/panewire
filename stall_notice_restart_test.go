package panewire

import (
	"bytes"
	"encoding/json"
	"log/slog"
	"path/filepath"
	"testing"
	"time"
)

// stallRestartLanes binds the job's own route to the job, as a spawned job's
// route is bound, so the route-decided rows of the stall-notice table can pass.
var stallRestartLanes = stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`, "")

// stallRestartHub opens a hub over the given store and route file. A restart
// opens a second hub over the same two files, and keeps nothing in memory.
func stallRestartHub(t *testing.T, lanesPath, storePath string, hk *handoffkeepRelayClient, logs *bytes.Buffer) *HubServer {
	t.Helper()
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": "op", "host-a": "node"},
		ReportRelayPath:    lanesPath,
		DeliveryPolicyPath: "default",
		InboxStorePath:     storePath,
		handoffkeep:        hk,
		Now:                func() time.Time { return now },
		Logger:             slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	return h
}

// stallRestartSend feeds one node message through the production websocket
// reader, the same entry point a node's frames take.
func stallRestartSend(t *testing.T, h *HubServer, agent *hubAgent, wire any) {
	t.Helper()
	payload, err := json.Marshal(wire)
	if err != nil {
		t.Fatal(err)
	}
	h.handleAgentMessageContext(t.Context(), "host-a", "127.0.0.1", agent, payload)
}

// stallRestartHello sends the node's hello and returns the registration's agent.
func stallRestartHello(t *testing.T, h *HubServer) *hubAgent {
	t.Helper()
	agent := &hubAgent{machineID: "host-a", relays: make(chan hubRelayInjectEvent, 64), persisted: make(chan hubRelayPersistedEvent, 64)}
	stallRestartSend(t, h, agent, map[string]any{"type": "hello", "machine_id": "host-a", "version": "stall-test", "accepting": true})
	return agent
}

// stallRestartHeartbeatActive reports the job as active on its pane, as a
// node's heartbeat does while the job runs.
func stallRestartHeartbeatActive(t *testing.T, h *HubServer, agent *hubAgent, job string) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{"active_jobs": []HubActiveJob{{JobID: job, AgentLabel: job, Epoch: 1, OwnerLane: job, Pane: stallAckPane}}})
	if err != nil {
		t.Fatal(err)
	}
	stallRestartSend(t, h, agent, hubClientWireEvent(hubClientEvent{Kind: "heartbeat", Payload: raw}))
}

// stallRestartCompletion reports job.completed. A replayed one is what a node
// sends after a hub restart, from its outbox.
func stallRestartCompletion(t *testing.T, h *HubServer, agent *hubAgent, job string, replay bool) {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"job_id": job, "epoch": 1, "agent_label": job, "owner_lane": job, "label": job,
		"host": "host-a", "pane_id": stallAckPane, "event_id": "done-" + job,
		"report_path": "report.md", "report_last_line": "READY", "replay": replay,
	})
	if err != nil {
		t.Fatal(err)
	}
	stallRestartSend(t, h, agent, hubClientWireEvent(hubClientEvent{Kind: "job.completed", Payload: raw}))
}

// TestStallNoticeFinishedJobAfterRestartFiledInfo is the fault: the job runs and
// completes, the hub restarts on the same store and route file, the node says
// hello and replays the finished job's completion, and then the stall notice
// arrives with the newest order acknowledged. The rebuilt record is completed
// and has no pane, so the notice stays blocked on the base commit (hk 12521).
func TestStallNoticeFinishedJobAfterRestartFiledInfo(t *testing.T) {
	lanesPath := r20LanesFile(t, stallRestartLanes)
	storePath := filepath.Join(t.TempDir(), "inbox.sqlite3")
	_, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	logs := &bytes.Buffer{}

	before := stallRestartHub(t, lanesPath, storePath, hk, logs)
	agent := stallRestartHello(t, before)
	stallRestartHeartbeatActive(t, before, agent, stallAckJob)
	stallRestartCompletion(t, before, agent, stallAckJob, false)
	if err := before.Close(); err != nil {
		t.Fatal(err)
	}

	after := stallRestartHub(t, lanesPath, storePath, hk, logs)
	t.Cleanup(func() { _ = after.Close() })
	agent = stallRestartHello(t, after)
	stallRestartCompletion(t, after, agent, stallAckJob, true)
	after.mu.Lock()
	record := after.jobs[stallAckJob]
	after.mu.Unlock()
	if record == nil || !record.Completed || record.Pane != "" {
		t.Fatalf("record after restart = %+v, want a completed record without a pane", record)
	}
	stallAckAckOrder(t, after, "ev-order-restart")
	t3426Drain(agent)
	logs.Reset()
	res := after.relayLaneEvent(stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob)), agent)
	if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
		t.Fatalf("relay result=%+v, want an inbox item", res)
	}
	stallAckAssert(t, after, agent, logs, stallAckEvent, "info", false, true, false)
}
