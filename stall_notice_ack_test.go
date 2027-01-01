package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	stallAckDesign = "stalltest-design"
	stallAckJob    = "stalltest-job"
	stallAckPane   = "w1:worker"
	stallAckEvent  = "stall:key"
)

const stallAckLanes = `{"lanes":{"stalltest-design":{"machine":"host-a","pane":"w1:design"},"stalltest-job":{"machine":"host-a","pane":"w1:worker"}}}`

func stallAckHub(t *testing.T) (*HubServer, *hubAgent, *bytes.Buffer) {
	t.Helper()
	return stallAckHubLanes(t, stallAckLanes)
}

func stallAckHubLanes(t *testing.T, lanes string) (*HubServer, *hubAgent, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": "op", "host-a": "node"},
		ReportRelayPath:    r20LanesFile(t, lanes),
		DeliveryPolicyPath: "default",
		InboxStorePath:     filepath.Join(t.TempDir(), "inbox.sqlite3"),
		Now:                func() time.Time { return now },
		Logger:             slog.New(slog.NewTextHandler(logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { h.Close() })
	agent := &hubAgent{machineID: "host-a", relays: make(chan hubRelayInjectEvent, 32), persisted: make(chan hubRelayPersistedEvent, 32)}
	h.mu.Lock()
	h.nodes["host-a"] = &hubNodeRecord{
		machineID: "host-a",
		state:     "connected",
		agent:     agent,
		sessionSnapshot: &hubSessionSnapshotRecord{
			sessions: []HubSession{
				{PaneID: "w1:design", Status: "idle", Harness: "claude"},
				{PaneID: stallAckPane, Status: "working", Harness: "claude"},
			},
			snapshotStatus: hubSnapshotStatusOK,
			receivedAt:     now,
		},
	}
	h.mu.Unlock()
	return h, agent, logs
}

func stallAckKey(lane, kind, notifyType, eventID string) string {
	return "stalltest-" + lane + "/" + kind + "/" + notifyType + "/" + eventID
}

func stallAckRow(t *testing.T, h *HubServer, lane, kind, notifyType, eventID string) laneInboxItem {
	t.Helper()
	e := hubJobEventPayload{JobID: laneEventTransportID(lane, eventID), Epoch: 1, OwnerLane: lane, EventID: eventID, NotifyType: notifyType, Text: "fixture " + eventID}
	item, err := h.inbox.store.put(stallAckKey(lane, kind, notifyType, eventID), lane, kind, "inbox", e, h.now().UTC(), 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return item
}

func stallAckAck(t *testing.T, h *HubServer, item laneInboxItem, lane string, at time.Time) {
	t.Helper()
	n, err := h.inbox.store.ack(item.ID, lane, false, at)
	if err != nil || n != 1 {
		t.Fatalf("ack row %d: n=%d err=%v", item.ID, n, err)
	}
}

func stallAckText(job string) string {
	return "[stall] job " + job + " pane " + stallAckPane + " owner owner idle 31 min examination stall-examination/key: screen-secret"
}

func stallAckNotice(eventID, notifyType, text string) hubJobEventPayload {
	return hubJobEventPayload{
		JobID:      laneEventTransportID(stallAckDesign, eventID),
		Epoch:      1,
		OwnerLane:  stallAckDesign,
		EventID:    eventID,
		NotifyType: notifyType,
		PaneID:     stallAckPane,
		Text:       text,
	}
}

func stallAckAssert(t *testing.T, h *HubServer, agent *hubAgent, logs *bytes.Buffer, eventID, wantType string, wantWake, wantInfoLog, wantWarn bool) {
	t.Helper()
	items, err := h.inbox.store.list(stallAckDesign, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("design lane items=%d %+v, want one stall notice", len(items), items)
	}
	item := items[0]
	if item.Event.EventID != eventID || item.Event.NotifyType != wantType {
		t.Fatalf("notice event_id=%q notify_type=%q, want %q %q", item.Event.EventID, item.Event.NotifyType, eventID, wantType)
	}
	if item.Class != "inbox" || item.ReadAt != 0 || item.AckedAt != 0 {
		t.Fatalf("notice stored as %+v, want unread inbox item", item)
	}
	if wantType == "info" && item.MustAck {
		t.Fatalf("info notice is must-ack: %+v", item)
	}
	if wantType == "blocked" && !item.MustAck {
		t.Fatalf("blocked notice is not must-ack: %+v", item)
	}
	if counts, err := h.inbox.store.counts(stallAckDesign); err != nil || counts[stallAckDesign] != 1 {
		t.Fatalf("unread counts=%v err=%v, want 1", counts, err)
	}
	got := t3426Injected(agent)
	if wantWake {
		want := "[inbox] " + stallAckDesign + ": 1 unread (most urgent: blocked) | panewire inbox list --lane " + stallAckDesign + " --unread"
		if len(got) != 1 || got[0].Pane != "w1:design" || got[0].EventID != 0 || got[0].Text != want {
			t.Fatalf("wake injections=%+v, want one %q", got, want)
		}
	} else if len(got) != 0 {
		t.Fatalf("wake injections=%+v, want none", got)
	}
	logstr := logs.String()
	const infoMsg = "stall notice filed as info"
	if wantInfoLog {
		if strings.Count(logstr, infoMsg) != 1 || !strings.Contains(logstr, "level=INFO") || !strings.Contains(logstr, "job="+stallAckJob) || !strings.Contains(logstr, "event_id="+eventID) {
			t.Fatalf("info log=%q, want one INFO with job and event_id", logstr)
		}
	} else if strings.Contains(logstr, infoMsg) {
		t.Fatalf("unexpected info conversion log=%q", logstr)
	}
	if wantWarn {
		if strings.Count(logstr, "stall notice acknowledgement read failed") != 1 || !strings.Contains(logstr, "level=WARN") || !strings.Contains(logstr, "job="+stallAckJob) || strings.Contains(logstr, "screen-secret") {
			t.Fatalf("warn log=%q, want one WARN with the job and no notice text", logstr)
		}
	}
}

// A stall notice is filed as info when the job's newest order is acknowledged,
// and stays blocked with its wake when it is not (hk 11995).
func TestStallNoticeNewestOrderAckedFiledInfo(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	type testCase struct {
		name        string
		setup       func(t *testing.T, h *HubServer)
		eventID     string
		text        string
		wantType    string
		wantWake    bool
		wantInfoLog bool
		wantWarn    bool
	}
	cases := []testCase{
		{
			name: "older order unacked newest order acked",
			setup: func(t *testing.T, h *HubServer) {
				stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-older-unacked")
				newer := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-newer-acked")
				stallAckAck(t, h, newer, stallAckJob, now.Add(time.Second))
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "info", wantInfoLog: true,
		},
		{
			name: "newer info unacked",
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-order")
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
				stallAckRow(t, h, stallAckJob, "lane.event", "info", "ev-newer-info")
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "info", wantInfoLog: true,
		},
		{
			name: "ack older than delivery",
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-ack-old")
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
				if err := h.inbox.store.recordDelivery(stallAckKey(stallAckJob, "lane.event", "order", "ev-ack-old"), "host-a", stallAckPane, now.Add(2*time.Second)); err != nil {
					t.Fatal(err)
				}
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "info", wantInfoLog: true,
		},
		{
			name: "newest order unacked",
			setup: func(t *testing.T, h *HubServer) {
				older := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-older-acked")
				stallAckAck(t, h, older, stallAckJob, now.Add(time.Second))
				stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-newest-unacked")
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "blocked", wantWake: true,
		},
		{
			name:    "lane has no order",
			setup:   func(t *testing.T, h *HubServer) {},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "blocked", wantWake: true,
		},
		{
			name: "only info acked",
			setup: func(t *testing.T, h *HubServer) {
				info := stallAckRow(t, h, stallAckJob, "lane.event", "info", "ev-only-info")
				stallAckAck(t, h, info, stallAckJob, now.Add(time.Second))
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "blocked", wantWake: true,
		},
		{
			name: "text starts with cause",
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-order-cause")
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
			},
			eventID: stallAckEvent, text: "Claude login changed: " + stallAckText(stallAckJob), wantType: "blocked", wantWake: true,
		},
		{
			name: "job id not valid",
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-order-badjob")
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
			},
			eventID: stallAckEvent, text: stallAckText("not/a/job"), wantType: "blocked", wantWake: true,
		},
		{
			name: "read fails",
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-order-failread")
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
				if _, err := h.inbox.store.db.ExecContext(context.Background(), h.inbox.store.q(`UPDATE lane_inbox SET payload=? WHERE id=?`), "not-json", order.ID); err != nil {
					t.Fatal(err)
				}
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "blocked", wantWake: true, wantWarn: true,
		},
	}
	for _, typ := range []string{"order", "findings", "blocked", "decision"} {
		typ := typ
		cases = append(cases, testCase{
			name: "newest order acked type " + typ,
			setup: func(t *testing.T, h *HubServer) {
				order := stallAckRow(t, h, stallAckJob, "lane.event", typ, "ev-"+typ)
				stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
			},
			eventID: stallAckEvent, text: stallAckText(stallAckJob), wantType: "info", wantInfoLog: true,
		})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallAckHub(t)
			tc.setup(t, h)
			logs.Reset()
			res := h.relayLaneEvent(stallAckNotice(tc.eventID, "blocked", tc.text), agent)
			if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, tc.eventID, tc.wantType, tc.wantWake, tc.wantInfoLog, tc.wantWarn)
		})
	}
}

// A job id may differ from the lane that holds its orders: a job-id-addressed
// order is stored under the agent label, and a registered lane is keyed by its
// own row name bound to the job (hk 11995).
func TestStallNoticeResolvesJobLane(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	registered := func(lane string) string {
		return `{"lanes":{"stalltest-design":{"machine":"host-a","pane":"w1:design"},"stalltest-job":{"machine":"host-a","pane":"w1:worker"},"` + lane + `":{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}}}`
	}
	for _, tc := range []struct {
		name      string
		lanes     string
		orderLane string
		jobRecord bool
		label     string
	}{
		{name: "routed agent label differs from job id", lanes: stallAckLanes, orderLane: "stalltest-label", jobRecord: true, label: "stalltest-label"},
		{name: "registered spawn label differs from job id", lanes: registered("stalltest-label"), orderLane: "stalltest-label"},
		{name: "registered takeover lane differs from job id", lanes: registered("stalltest-takeover"), orderLane: "stalltest-takeover", jobRecord: true, label: "stalltest-label"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallAckHubLanes(t, tc.lanes)
			if tc.jobRecord {
				h.mu.Lock()
				h.jobs[stallAckJob] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: stallAckJob, AgentLabel: tc.label, Epoch: 1, OwnerLane: stallAckDesign}, Node: "host-a"}
				h.mu.Unlock()
			}
			order := stallAckRow(t, h, tc.orderLane, "lane.event", "order", "ev-lane-diff")
			stallAckAck(t, h, order, tc.orderLane, now.Add(time.Second))
			logs.Reset()
			res := h.relayLaneEvent(stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob)), agent)
			if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, stallAckEvent, "info", false, true, false)
		})
	}
}

// The newest order is taken across every lane that can route orders to the
// job's pane, not only one bound or label lane (hk 11995).
func TestStallNoticeNewestOrderAcrossJobLanes(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	allBound := `{"lanes":{` +
		`"stalltest-design":{"machine":"host-a","pane":"w1:design"},` +
		`"stalltest-job":{"machine":"host-a","pane":"w1:worker"},` +
		`"stalltest-label":{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"},` +
		`"stalltest-takeover":{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}}}`
	withAlias := `{"lanes":{` +
		`"stalltest-design":{"machine":"host-a","pane":"w1:design"},` +
		`"stalltest-alias":{"machine":"host-a","pane":"w1:worker"}}}`
	type testCase struct {
		name     string
		lanes    string
		setup    func(t *testing.T, h *HubServer)
		wantType string
		wantWake bool
		wantInfo bool
	}
	addJob := func(h *HubServer, label string) {
		h.mu.Lock()
		h.jobs[stallAckJob] = &hubJobRecord{
			HubActiveJob: HubActiveJob{JobID: stallAckJob, AgentLabel: label, Epoch: 1, OwnerLane: stallAckDesign, Pane: stallAckPane},
			Node:         "host-a",
		}
		h.mu.Unlock()
	}
	cases := []testCase{
		{
			name:  "newer unacked label order over older acked takeover order",
			lanes: allBound,
			setup: func(t *testing.T, h *HubServer) {
				addJob(h, "stalltest-label")
				older := stallAckRow(t, h, "stalltest-takeover", "lane.event", "order", "ev-older-takeover")
				stallAckAck(t, h, older, "stalltest-takeover", now.Add(time.Second))
				stallAckRow(t, h, "stalltest-label", "lane.event", "order", "ev-newer-unacked-label")
			},
			wantType: "blocked", wantWake: true,
		},
		{
			name:  "newer acked job id order over older unacked takeover order",
			lanes: allBound,
			setup: func(t *testing.T, h *HubServer) {
				addJob(h, "stalltest-label")
				stallAckRow(t, h, "stalltest-takeover", "lane.event", "order", "ev-older-unacked-takeover")
				newer := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-newer-acked-jobid")
				stallAckAck(t, h, newer, stallAckJob, now.Add(time.Second))
			},
			wantType: "info", wantInfo: true,
		},
		{
			name:  "newer acked label order over older unacked takeover order",
			lanes: allBound,
			setup: func(t *testing.T, h *HubServer) {
				addJob(h, "stalltest-label")
				stallAckRow(t, h, "stalltest-takeover", "lane.event", "order", "ev-older-unacked-takeover")
				newer := stallAckRow(t, h, "stalltest-label", "lane.event", "order", "ev-newer-acked-label")
				stallAckAck(t, h, newer, "stalltest-label", now.Add(time.Second))
			},
			wantType: "info", wantInfo: true,
		},
		{
			name:  "acked order in alias lane for the same pane",
			lanes: withAlias,
			setup: func(t *testing.T, h *HubServer) {
				addJob(h, "stalltest-label")
				order := stallAckRow(t, h, "stalltest-alias", "lane.event", "order", "ev-alias-acked")
				stallAckAck(t, h, order, "stalltest-alias", now.Add(time.Second))
			},
			wantType: "info", wantInfo: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallAckHubLanes(t, tc.lanes)
			tc.setup(t, h)
			logs.Reset()
			res := h.relayLaneEvent(stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob)), agent)
			if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, stallAckEvent, tc.wantType, tc.wantWake, tc.wantInfo, false)
		})
	}
}

// The same stall event sent twice keeps one row with its first type, even when
// the order's acknowledgement changes between the two sends (hk 11995).
func TestStallNoticeDuplicateKeepsFirstType(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	t.Run("acknowledged between sends keeps blocked", func(t *testing.T) {
		h, agent, logs := stallAckHub(t)
		order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-dup-blocked")
		e := stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob))
		if res := h.relayLaneEvent(e, agent); res.ID == 0 || res.PersistFailed {
			t.Fatalf("first relay=%+v", res)
		}
		stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
		if res := h.relayLaneEvent(e, agent); res.ID == 0 || res.PersistFailed || !res.Duplicate {
			t.Fatalf("second relay=%+v, want duplicate", res)
		}
		stallAckAssert(t, h, agent, logs, stallAckEvent, "blocked", true, true, false)
	})
	t.Run("new unacked order between sends keeps info", func(t *testing.T) {
		h, agent, logs := stallAckHub(t)
		order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-dup-info")
		stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
		e := stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob))
		if res := h.relayLaneEvent(e, agent); res.ID == 0 || res.PersistFailed {
			t.Fatalf("first relay=%+v", res)
		}
		stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-dup-newer-unacked")
		if res := h.relayLaneEvent(e, agent); res.ID == 0 || res.PersistFailed || !res.Duplicate {
			t.Fatalf("second relay=%+v, want duplicate", res)
		}
		stallAckAssert(t, h, agent, logs, stallAckEvent, "info", false, true, false)
	})
}

// A worker's blocked event and a stall-info: event are filed as on the base
// commit whatever the job's order acknowledgement is (hk 11995).
func TestStallNoticeOtherEventsUnchanged(t *testing.T) {
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name               string
		eventID            string
		notifyType, text   string
		wantType           string
		wantWake, wantInfo bool
	}{
		{
			name:       "worker blocked event",
			eventID:    "emit-worker-blocked",
			notifyType: "blocked",
			text:       "BLOCKED stalltest-job: needs a decision",
			wantType:   "blocked",
			wantWake:   true,
		},
		{
			name:       "stall-info event",
			eventID:    "stall-info:key",
			notifyType: "info",
			text:       stallAckText(stallAckJob),
			wantType:   "info",
		},
		{
			name:       "stall-info id with blocked type",
			eventID:    "stall-info:blocked",
			notifyType: "blocked",
			text:       stallAckText(stallAckJob),
			wantType:   "blocked",
			wantWake:   true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallAckHub(t)
			order := stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-other-"+tc.eventID)
			stallAckAck(t, h, order, stallAckJob, now.Add(time.Second))
			logs.Reset()
			res := h.relayLaneEvent(stallAckNotice(tc.eventID, tc.notifyType, tc.text), agent)
			if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, tc.eventID, tc.wantType, tc.wantWake, tc.wantInfo, false)
		})
	}
}
