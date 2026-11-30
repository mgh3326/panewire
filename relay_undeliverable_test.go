package panewire

import (
	"context"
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
			settled, err := h.inbox.store.settled(relayEventDedupeKey("lane.event", event))
			if err != nil || !settled {
				t.Fatalf("undeliverable row replay settled=%t err=%v", settled, err)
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
				for _, part := range []string{"ev-dead to lane-dead", "observed gone at " + closedAt.Format(time.RFC3339), "(job_completed)", "successor: none"} {
					if !strings.Contains(payload.Text, part) {
						t.Fatalf("notice text %q lacks %q", payload.Text, part)
					}
				}
			}
			missingLane := owner
			noticeID := undeliverableNoticeID("lane-dead", "ev-dead")
			if _, err := h.inbox.store.db.ExecContext(t.Context(), h.inbox.store.q(`DELETE FROM lane_inbox WHERE lane=? AND event_id=?`), missingLane, noticeID); err != nil {
				t.Fatal(err)
			}
			if _, err := h.inbox.store.db.ExecContext(t.Context(), h.inbox.store.q(`UPDATE lane_inbox SET delivery_stage='queued',delivery_reason='' WHERE lane='lane-dead' AND event_id='ev-dead'`)); err != nil {
				t.Fatal(err)
			}
			h.retryUndeliverableInboxNotices(t.Context())
			for _, lane := range lanes {
				if notices := undeliverableNoticeRows(t, h, lane); len(notices) != 1 {
					t.Fatalf("recovery left %s with %d notices, want one", lane, len(notices))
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

func TestUndeliverableUsesBoundJobAndItsOwnPane(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	closedAt := time.Date(2026, 11, 30, 7, 9, 41, 0, time.UTC)
	h.mu.Lock()
	h.jobs["bound-job"] = &hubJobRecord{
		HubActiveJob: HubActiveJob{JobID: "bound-job", AgentLabel: "successor-label", OwnerLane: "owner-lane", Pane: "closed-pane"},
		Node:         "node-b", Completed: true, PaneGone: true, PaneGoneAt: closedAt, PaneGoneReason: "job_lost",
	}
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", state: "connected", sessionSnapshot: t6900Snapshot(h.now(), HubSession{PaneID: "route-pane", Label: "still-live"})}
	h.mu.Unlock()
	route := reportRelayRoute{Machine: "node-a", Pane: "route-pane", Job: "bound-job"}
	ended, ok := h.undeliverableLaneJob("lane-dead", route)
	if !ok || ended.job.JobID != "bound-job" || !ended.closed.Equal(closedAt) || ended.reason != "job_lost" {
		t.Fatalf("bound job verdict=%+v, ok=%t", ended, ok)
	}
}

func TestLiveJobPaneOverridesStaleBoundRoutePane(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs["bound-job"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "bound-job", AgentLabel: "successor-label", Pane: "live-pane"}, Node: "node-b", Completed: true}
	h.nodes["node-b"] = &hubNodeRecord{machineID: "node-b", state: "connected", sessionSnapshot: t6900Snapshot(h.now(), HubSession{PaneID: "live-pane", Label: "successor-label"})}
	h.mu.Unlock()
	if ended, ok := h.undeliverableLaneJob("lane-dead", reportRelayRoute{Machine: "node-b", Pane: "old-pane", Job: "bound-job"}); ok {
		t.Fatalf("stale route pane classified live bound job as ended: %+v", ended)
	}
}

func TestUndeliverableEventNamespaceIsReserved(t *testing.T) {
	generated := undeliverableNoticeID("lane-a", "event-a")
	if !validLaneEventID(generated) || validProducerLaneEventID(generated) {
		t.Fatalf("generated notice id %q: internal-valid=%t producer-valid=%t", generated, validLaneEventID(generated), validProducerLaneEventID(generated))
	}
	if !validProducerLaneEventID("producer-event") {
		t.Fatal("ordinary producer event id was rejected")
	}
}

func TestLaneEventSenderCanResolveRegisteredRoute(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"panewire-design":{"machine":"node-a","pane":"source-pane"}}}`)
	if got := h.laneEventSenderLane("node-a", "source-pane"); got != "panewire-design" {
		t.Fatalf("sender lane=%q, want registered route", got)
	}
}

func TestLaneEventSenderResolvesCompletedWorkerWithLivePane(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs["completed-source"] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: "completed-source", AgentLabel: "lane-source", Pane: "source-pane"}, Node: "node-a", Completed: true}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "connected", sessionSnapshot: t6900Snapshot(h.now(), HubSession{PaneID: "source-pane", Label: "lane-source"})}
	h.mu.Unlock()
	if got := h.laneEventSenderLane("node-a", "source-pane"); got != "lane-source" {
		t.Fatalf("sender lane=%q, want completed worker with a live pane", got)
	}
}

func TestDisconnectedSuccessorBindingKeepsEventQueued(t *testing.T) {
	h, server, _ := deliveryStageHub(t)
	h.mu.Lock()
	h.jobs = map[string]*hubJobRecord{
		"predecessor": {HubActiveJob: HubActiveJob{JobID: "predecessor", AgentLabel: "lane-dead", Pane: "old-pane"}, Node: "node-b", Completed: true, PaneGone: true},
		"successor":   {HubActiveJob: HubActiveJob{JobID: "successor", AgentLabel: "successor-label", Pane: "new-pane"}, Node: "node-c"},
	}
	h.mu.Unlock()
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-dead":{"machine":"node-c","pane":"new-pane","job":"successor"}}}`)
	event := hubJobEventPayload{JobID: laneEventTransportID("lane-dead", "event-disconnected-successor"), Epoch: 1, OwnerLane: "lane-dead", EventID: "event-disconnected-successor", Text: "review requested"}
	result := h.relayLaneEvent(event, &hubAgent{machineID: "node-a", relays: make(chan hubRelayInjectEvent, 2), persisted: make(chan hubRelayPersistedEvent, 2)})
	if result.Routed || result.PersistFailed {
		t.Fatalf("disconnected successor relay=%+v", result)
	}
	state := deliveryState(t, server, pw2Caller{"node-a", "node-a", ackStateNodeAToken}, event.EventID)
	if state["stage"] != laneInboxStageQueued || state["reason"] != nil {
		t.Fatalf("disconnected successor stage/reason=%v/%v, want queued without reason", state["stage"], state["reason"])
	}
}

func TestRelayUndeliverableRecoveryDoesNotBlockInboxTicks(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	requested := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/tasks/7563" {
			close(requested)
			<-r.Context().Done()
			return
		}
		http.NotFound(w, r)
	}))
	t.Cleanup(server.Close)
	client, err := newHandoffkeepRelayClient(hubHandoffkeepEnv{URL: server.URL, Token: "test-token"}, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	h.handoffkeep = client
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: t3431Jobs{records: map[string]map[string]any{"job-ended": {"task_id": float64(7563)}}}}, nil
	}
	closedAt := h.now().Add(-time.Minute)
	h.mu.Lock()
	h.jobs = map[string]*hubJobRecord{
		"job-ended":  {HubActiveJob: HubActiveJob{JobID: "job-ended", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "dead-pane"}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: closedAt, PaneGoneReason: "pane_absent"},
		"job-sender": {HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"},
	}
	h.mu.Unlock()
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`)
	event := hubJobEventPayload{JobID: laneEventTransportID("lane-dead", "ev-slow-recovery"), Epoch: 1, OwnerLane: "lane-dead", EventID: "ev-slow-recovery", Text: "review requested", PaneID: "source-pane", SourceLane: "lane-sender"}
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, "lane-dead", "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	if !h.declareUndeliverable(key, event, loadReportRelayRoutes(h.reportRelayPath)[event.OwnerLane]) {
		t.Fatal("could not record test disposition")
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); h.runInbox(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	eventually(t, 4*time.Second, "undeliverable recovery to enter its slow task lookup", func() bool {
		select {
		case <-requested:
			return true
		default:
			return false
		}
	})
	h.inbox.flushMu.Lock()
	h.inbox.nextPrune = h.now().Add(-time.Minute)
	h.inbox.flushMu.Unlock()
	eventually(t, 2*time.Second, "regular inbox maintenance to run during recovery", func() bool {
		h.inbox.flushMu.Lock()
		defer h.inbox.flushMu.Unlock()
		return h.inbox.nextPrune.After(h.now())
	})
}

func TestRelayUndeliverableRecoverySkipsLaneWithCurrentRoute(t *testing.T) {
	h, _, _ := deliveryStageHub(t)
	closedAt := h.now().Add(-time.Minute)
	currentAgent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	senderAgent := &hubAgent{relays: make(chan hubRelayInjectEvent, 4), persisted: make(chan hubRelayPersistedEvent, 4)}
	h.mu.Lock()
	h.jobs = map[string]*hubJobRecord{
		"old-job":    {HubActiveJob: HubActiveJob{JobID: "old-job", AgentLabel: "lane-dead", OwnerLane: "lane-owner", Pane: "old-pane"}, Node: "node-b", Completed: true, PaneGone: true, PaneGoneAt: closedAt, PaneGoneReason: "pane_absent"},
		"job-sender": {HubActiveJob: HubActiveJob{JobID: "job-sender", AgentLabel: "lane-sender", Pane: "source-pane"}, Node: "node-a"},
	}
	h.nodes["node-c"] = &hubNodeRecord{machineID: "node-c", state: "connected", agent: currentAgent}
	h.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "connected", agent: senderAgent}
	h.mu.Unlock()
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"lane-dead":{"machine":"node-c","pane":"new-pane"},"lane-sender":{"machine":"node-a","pane":"source-pane"}}}`)
	event := hubJobEventPayload{JobID: laneEventTransportID("lane-dead", "ev-current-route"), Epoch: 1, OwnerLane: "lane-dead", EventID: "ev-current-route", Text: "review requested", PaneID: "source-pane"}
	key := relayEventDedupeKey("lane.event", event)
	if _, err := h.inbox.store.putFrom("node-a", key, "lane-dead", "lane.event", "interrupt", event, h.now(), 0, 0); err != nil {
		t.Fatal(err)
	}
	h.retryUndeliverableInboxNotices(t.Context())
	var stage string
	if err := h.inbox.store.db.QueryRow(`SELECT delivery_stage FROM lane_inbox WHERE event_key=?`, key).Scan(&stage); err != nil {
		t.Fatal(err)
	}
	if stage != laneInboxStageQueued || len(undeliverableNoticeRows(t, h, "lane-sender")) != 0 || len(undeliverableNoticeRows(t, h, "lane-owner")) != 0 {
		t.Fatalf("stage=%q sender notices=%d owner notices=%d; current route must remain deliverable", stage, len(undeliverableNoticeRows(t, h, "lane-sender")), len(undeliverableNoticeRows(t, h, "lane-owner")))
	}
}

func TestRelayUndeliverableRowsAreExcludedFromInboxBatches(t *testing.T) {
	h, _, now := deliveryStageHub(t)
	s := h.inbox.store
	held := hubJobEventPayload{JobID: "held", OwnerLane: "lane-a", EventID: "ev-held", Text: "sensitive original held text"}
	heldKey := relayEventDedupeKey("lane.event", held)
	if _, err := s.put(heldKey, "lane-a", "lane.event", "inbox", held, *now, 0, 0, time.Minute); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`INSERT INTO lane_inbox_batches(id,lane,text) VALUES('held-existing','lane-a','old batch text')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE lane_inbox SET digest_batch='held-existing' WHERE event_key=?`, heldKey); err != nil {
		t.Fatal(err)
	}
	if err := s.recordStage(heldKey, laneInboxStageUndeliverable, relayUndeliverableReason, "", "", *now); err != nil {
		t.Fatal(err)
	}
	prepared, err := h.prepareHeldBatch(laneInboxBatch{ID: "held-existing", Lane: "lane-a", Text: "old batch text"})
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(prepared.Text, "sensitive original held text") {
		t.Fatalf("undeliverable original leaked through prepared held batch %q", prepared.Text)
	}

	for _, test := range []struct {
		id, class string
	}{
		{id: "ev-digest", class: "interrupt"},
		{id: "ev-escalation", class: "inbox"},
	} {
		event := hubJobEventPayload{JobID: test.id, OwnerLane: "lane-a", EventID: test.id, Text: "already bounced"}
		key := relayEventDedupeKey("lane.event", event)
		deadline, window := time.Duration(0), time.Duration(0)
		if test.class == "interrupt" {
			window = time.Second
		} else {
			deadline = time.Second
		}
		if _, err := s.put(key, "lane-a", "lane.event", test.class, event, *now, deadline, window); err != nil {
			t.Fatal(err)
		}
		if err := s.recordStage(key, laneInboxStageUndeliverable, relayUndeliverableReason, "", "", *now); err != nil {
			t.Fatal(err)
		}
	}
	if got := laneInboxIDs(t, s, laneInboxHeldQuery); len(got) != 0 {
		t.Fatalf("held scan returned undeliverable rows %v", got)
	}
	if _, err := s.makeBatchesDue(now.Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := s.db.QueryRow(`SELECT count(*) FROM lane_inbox_batches WHERE id<>'held-existing'`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("created %d digest/escalation batches from undeliverable rows", count)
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
