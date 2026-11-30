package panewire

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestUnroutedLaneEventToEndedJobNotifiesSenderAndOwnerOnce(t *testing.T) {
	for _, owner := range []string{"lane-owner", "lane-sender"} {
		t.Run(owner, func(t *testing.T) {
			h, server, _ := deliveryStageHub(t)
			closedAt := time.Date(2026, 11, 30, 7, 9, 41, 0, time.UTC)
			h.mu.Lock()
			h.jobs = map[string]*hubJobRecord{
				"job-ended":  {HubActiveJob: HubActiveJob{JobID: "job-ended", AgentLabel: "lane-dead", OwnerLane: owner, Pane: "dead-pane", LastEventKind: "job.completed", LastEventAt: closedAt.Format(time.RFC3339)}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: closedAt, PaneGoneReason: "job_completed"},
				"job-sender": {HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"},
			}
			h.mu.Unlock()
			agent := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
			event := hubJobEventPayload{JobID: laneEventTransportID("lane-dead", "ev-dead"), Epoch: 1, OwnerLane: "lane-dead", EventID: "ev-dead", Text: "review requested", PaneID: "source-pane"}
			for attempt := 0; attempt < 2; attempt++ {
				if attempt == 1 {
					// Model a restart: the inbox and handoffkeep rows survive, but
					// every process-local relay identity is rebuilt empty.
					h.mu.Lock()
					h.relayDedupe = make(map[string]int64)
					h.lanePersisted = make(map[string]int64)
					h.laneEventSHA = make(map[string]string)
					h.lanePersistedOrder = lruIndex[string]{}
					h.laneEventSHAOrder = lruIndex[string]{}
					h.mu.Unlock()
				}
				result := h.relayLaneEvent(event, agent)
				if result.ID == 0 || result.PersistFailed || result.Routed {
					t.Fatalf("attempt %d: %+v", attempt+1, result)
				}
			}
			state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, "ev-dead")
			if state["stage"] != laneInboxStageUndeliverable || state["reason"] != relayUndeliverableReason {
				t.Fatalf("original row stage/reason=%v/%v", state["stage"], state["reason"])
			}
			lanes := []string{"lane-sender"}
			if owner != "lane-sender" {
				lanes = append(lanes, owner)
			}
			for _, lane := range lanes {
				notices := undeliverableNoticeRows(t, h, lane)
				if len(notices) != 1 {
					t.Fatalf("%s got %d notices, want 1", lane, len(notices))
				}
				var payload hubJobEventPayload
				if err := json.Unmarshal([]byte(notices[0]), &payload); err != nil {
					t.Fatal(err)
				}
				for _, part := range []string{"ev-dead to lane-dead", closedAt.Format(time.RFC3339), "(job_completed)", "successor: none"} {
					if !strings.Contains(payload.Text, part) {
						t.Fatalf("notice text %q lacks %q", payload.Text, part)
					}
				}
			}
		})
	}
}

func TestUnknownOrLiveLaneEventDoesNotNotify(t *testing.T) {
	for _, tc := range []struct {
		name string
		jobs map[string]*hubJobRecord
	}{
		{name: "unknown lane", jobs: map[string]*hubJobRecord{}},
		{name: "live job", jobs: map[string]*hubJobRecord{"live": {HubActiveJob: HubActiveJob{JobID: "live", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "dead-pane"}, Node: "node-b"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, server, _ := deliveryStageHub(t)
			h.mu.Lock()
			h.jobs = tc.jobs
			h.mu.Unlock()
			agent := &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 8), persisted: make(chan hubRelayPersistedEvent, 8)}
			event := hubJobEventPayload{JobID: laneEventTransportID("lane-dead", "ev-ordinary"), Epoch: 1, OwnerLane: "lane-dead", EventID: "ev-ordinary", Text: "review requested", PaneID: "source-pane"}
			result := h.relayLaneEvent(event, agent)
			if result.Routed || result.PersistFailed {
				t.Fatalf("unrouted event: %+v", result)
			}
			state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, "ev-ordinary")
			if state["stage"] != laneInboxStageQueued || len(undeliverableNoticeRows(t, h, "lane-sender")) != 0 || len(undeliverableNoticeRows(t, h, "lane-owner")) != 0 {
				t.Fatalf("stage=%v, sender notices=%v owner notices=%v", state["stage"], undeliverableNoticeRows(t, h, "lane-sender"), undeliverableNoticeRows(t, h, "lane-owner"))
			}
		})
	}
}

func TestUndeliverableSuccessorUsesCurrentRouteJob(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	ended := &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "predecessor"}}
	h.mu.Lock()
	h.jobs["successor"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "successor"}}
	h.mu.Unlock()
	if got := h.undeliverableSuccessor(t.Context(), ended, reportRelayRoute{Job: "successor"}); got != "successor" {
		t.Fatalf("successor=%q, want successor", got)
	}
}

func TestUndeliverableSuccessorUsesMovedTaskBinding(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/tasks/7563" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"refs":{"job_id":"successor-r2"}}`)
	}))
	t.Cleanup(server.Close)
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: server.URL, Token: "test-token"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	h.handoffkeep = client
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: t3431Jobs{records: map[string]map[string]any{"predecessor": {"task_id": float64(7563)}}}, Out: out, Err: errout}, nil
	}
	ended := &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "predecessor"}}
	if got := h.undeliverableSuccessor(t.Context(), ended, reportRelayRoute{}); got != "successor-r2" {
		t.Fatalf("successor=%q, want task binding successor-r2", got)
	}
}

func undeliverableNoticeRows(t *testing.T, h *HubServer, lane string) []string {
	t.Helper()
	rows, err := h.inbox.store.db.QueryContext(t.Context(), h.inbox.store.q(`SELECT payload FROM lane_inbox WHERE lane=? AND event_id LIKE 'undeliverable:%' ORDER BY id`), lane)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var payloads []string
	for rows.Next() {
		var payload string
		if err := rows.Scan(&payload); err != nil {
			t.Fatal(err)
		}
		payloads = append(payloads, payload)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return payloads
}
