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
	stallAckDesign  = "stalltest-design"
	stallAckOps     = "ops-lane"
	stallAckJob     = "stalltest-job"
	stallAckPane    = "w1:worker"
	stallAckOpsPane = "w1:ops"
	stallAckEvent   = "stall:key"
)

const stallAckLanes = `{"lanes":{"stalltest-design":{"machine":"host-a","pane":"w1:design"},"ops-lane":{"machine":"host-a","pane":"w1:ops"},"stalltest-job":{"machine":"host-a","pane":"w1:worker"}}}`

func stallAckLanesWith(jobRoute, extra string) string {
	entries := []string{
		`"stalltest-design":{"machine":"host-a","pane":"w1:design"}`,
		`"ops-lane":{"machine":"host-a","pane":"w1:ops"}`,
		`"stalltest-job":` + jobRoute,
	}
	if extra != "" {
		entries = append(entries, extra)
	}
	return `{"lanes":{` + strings.Join(entries, ",") + `}}`
}

func stallAckHub(t *testing.T) (*HubServer, *hubAgent, *bytes.Buffer) {
	t.Helper()
	return stallAckHubLanes(t, stallAckLanes)
}

func stallAckHubLanes(t *testing.T, lanes string) (*HubServer, *hubAgent, *bytes.Buffer) {
	t.Helper()
	logs := &bytes.Buffer{}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	_, hk, closeHK := newFakeHandoffkeep(t)
	t.Cleanup(closeHK)
	h, err := NewHubServer(HubServerConfig{
		Tokens:             map[string]string{"operator": "op", "host-a": "node"},
		ReportRelayPath:    r20LanesFile(t, lanes),
		DeliveryPolicyPath: "default",
		InboxStorePath:     filepath.Join(t.TempDir(), "inbox.sqlite3"),
		handoffkeep:        hk,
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
				{PaneID: stallAckOpsPane, Status: "working", Harness: "claude"},
				{PaneID: stallAckPane, Status: "working", Harness: "claude"},
			},
			snapshotStatus: hubSnapshotStatusOK,
			receivedAt:     now,
		},
	}
	h.jobs[stallAckJob] = &hubJobRecord{
		HubActiveJob: HubActiveJob{JobID: stallAckJob, AgentLabel: stallAckJob, Epoch: 1, OwnerLane: stallAckDesign, Pane: stallAckPane},
		Node:         "host-a",
	}
	h.mu.Unlock()
	return h, agent, logs
}

func stallAckSetPaneStatus(h *HubServer, pane, status string) {
	h.mu.Lock()
	for i := range h.nodes["host-a"].sessionSnapshot.sessions {
		if h.nodes["host-a"].sessionSnapshot.sessions[i].PaneID == pane {
			h.nodes["host-a"].sessionSnapshot.sessions[i].Status = status
		}
	}
	h.mu.Unlock()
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

func stallAckAckOrder(t *testing.T, h *HubServer, eventID string) {
	t.Helper()
	order := stallAckRow(t, h, stallAckJob, "lane.event", "order", eventID)
	stallAckAck(t, h, order, stallAckJob, h.now().Add(time.Second))
}

func stallAckText(job string) string {
	return "[stall] job " + job + " pane " + stallAckPane + " owner owner idle 31 min examination stall-examination/key: screen-secret"
}

func stallAckNoticeOn(lane, eventID, notifyType, text string) hubJobEventPayload {
	return hubJobEventPayload{
		JobID:      laneEventTransportID(lane, eventID),
		Epoch:      1,
		OwnerLane:  lane,
		EventID:    eventID,
		NotifyType: notifyType,
		PaneID:     stallAckPane,
		Text:       text,
	}
}

func stallAckNotice(eventID, notifyType, text string) hubJobEventPayload {
	return stallAckNoticeOn(stallAckDesign, eventID, notifyType, text)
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

func stallAckAssertOpsBlocked(t *testing.T, h *HubServer, logs *bytes.Buffer, eventID string) {
	t.Helper()
	items, err := h.inbox.store.list(stallAckOps, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(items) != 1 {
		t.Fatalf("ops lane items=%d %+v, want one stall notice", len(items), items)
	}
	item := items[0]
	if item.Event.EventID != eventID || item.Event.NotifyType != "blocked" || item.Class != "interrupt" || item.ReadAt != 0 || item.AckedAt != 0 || !item.MustAck {
		t.Fatalf("ops-lane notice stored as %+v, want base-commit blocked interrupt", item)
	}
	if strings.Contains(logs.String(), "stall notice filed as info") {
		t.Fatalf("unexpected info conversion on non-inbox-only lane: %q", logs.String())
	}
}

// With the plain-case conditions true, an acknowledged newest order files the
// notice as info; otherwise it stays blocked with its base delivery (hk 11995).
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
				stallAckAckOrder(t, h, "ev-order-cause")
			},
			eventID: stallAckEvent, text: "Claude login changed: " + stallAckText(stallAckJob), wantType: "blocked", wantWake: true,
		},
		{
			name: "job id not valid",
			setup: func(t *testing.T, h *HubServer) {
				stallAckAckOrder(t, h, "ev-order-badjob")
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
				row := stallAckRow(t, h, stallAckJob, "lane.event", typ, "ev-"+typ)
				stallAckAck(t, h, row, stallAckJob, now.Add(time.Second))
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

// Every failure of the plain-case conditions leaves the notice as on the base
// commit even when the job-id lane has an acknowledged newest order (hk 11995).
func TestStallNoticePlainCaseConditionsFailLeaveBlocked(t *testing.T) {
	jobRoute := `{"machine":"host-a","pane":"w1:worker"}`
	type testCase struct {
		name    string
		lanes   string
		lane    string
		sendNil bool
		setup   func(t *testing.T, h *HubServer)
		opsBase bool
	}
	cases := []testCase{
		{
			name:  "non inbox-only ops-lane idle",
			lanes: stallAckLanes, lane: stallAckOps, opsBase: true,
			setup: func(t *testing.T, h *HubServer) {
				stallAckSetPaneStatus(h, stallAckOpsPane, "idle")
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name:  "non inbox-only ops-lane working",
			lanes: stallAckLanes, lane: stallAckOps, opsBase: true,
			setup: func(t *testing.T, h *HubServer) {
				stallAckSetPaneStatus(h, stallAckOpsPane, "working")
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name: "empty senderID", lanes: stallAckLanes, sendNil: true,
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name: "no job record", lanes: stallAckLanes,
			setup: func(t *testing.T, h *HubServer) {
				h.mu.Lock()
				delete(h.jobs, stallAckJob)
				h.mu.Unlock()
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name: "record on another node", lanes: stallAckLanes,
			setup: func(t *testing.T, h *HubServer) {
				h.mu.Lock()
				h.jobs[stallAckJob].Node = "host-b"
				h.mu.Unlock()
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name:  "record pane differs from notice pane without job route",
			lanes: `{"lanes":{"stalltest-design":{"machine":"host-a","pane":"w1:design"},"ops-lane":{"machine":"host-a","pane":"w1:ops"}}}`,
			setup: func(t *testing.T, h *HubServer) {
				h.mu.Lock()
				h.jobs[stallAckJob].Pane = "w1:other"
				h.mu.Unlock()
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name: "agent label other than job id", lanes: stallAckLanes,
			setup: func(t *testing.T, h *HubServer) {
				h.mu.Lock()
				h.jobs[stallAckJob].AgentLabel = "stalltest-other-label"
				h.mu.Unlock()
				stallAckAckOrder(t, h, "ev-condition")
			},
		},
		{
			name:  "another route names this job",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-alias":{"machine":"host-a","pane":"w1:other","job":"stalltest-job"}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "another route same machine and pane empty job",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-alias":{"machine":"host-a","pane":"w1:worker"}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "another route same machine and pane this job",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-alias":{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "another route same machine and pane another job",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-alias":{"machine":"host-a","pane":"w1:worker","job":"stalltest-other-job"}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "sink route on that pane",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-sink":{"machine":"host-a","pane":"w1:worker","sink":true}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "sink route naming this job",
			lanes: stallAckLanesWith(jobRoute, `"stalltest-sink":{"machine":"host-a","pane":"w1:other","job":"stalltest-job","sink":true}`),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "job own route is a sink",
			lanes: stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","sink":true}`, ""),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "job own route on another pane",
			lanes: stallAckLanesWith(`{"machine":"host-a","pane":"w1:other"}`, ""),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
		{
			name:  "job own route bound to another job",
			lanes: stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-other-job"}`, ""),
			setup: func(t *testing.T, h *HubServer) { stallAckAckOrder(t, h, "ev-condition") },
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallAckHubLanes(t, tc.lanes)
			tc.setup(t, h)
			logs.Reset()
			lane := tc.lane
			if lane == "" {
				lane = stallAckDesign
			}
			event := stallAckNoticeOn(lane, stallAckEvent, "blocked", stallAckText(stallAckJob))
			var res relayLaneEventResult
			if tc.sendNil {
				res = h.relayLaneEvent(event, nil)
			} else {
				res = h.relayLaneEvent(event, agent)
			}
			if res.ID == 0 || res.PersistFailed {
				t.Fatalf("relay result=%+v, want a stored notice", res)
			}
			if tc.opsBase {
				stallAckAssertOpsBlocked(t, h, logs, stallAckEvent)
				return
			}
			if res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, stallAckEvent, "blocked", true, false, false)
		})
	}
}

// The same stall event sent twice keeps one row with its first type, in both
// directions of a change of the acknowledgement between the two (hk 11995).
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
		stallAckAckOrder(t, h, "ev-dup-info")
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
			stallAckAckOrder(t, h, "ev-other-"+tc.eventID)
			logs.Reset()
			res := h.relayLaneEvent(stallAckNotice(tc.eventID, tc.notifyType, tc.text), agent)
			if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
				t.Fatalf("relay result=%+v, want an inbox item", res)
			}
			stallAckAssert(t, h, agent, logs, tc.eventID, tc.wantType, tc.wantWake, tc.wantInfo, false)
		})
	}
}
