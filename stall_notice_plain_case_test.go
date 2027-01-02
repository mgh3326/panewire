package panewire

import (
	"bytes"
	"strings"
	"testing"
)

// stallPlainNoJobRoute is a route file with no route keyed by the job id.
const stallPlainNoJobRoute = `{"lanes":{"stalltest-design":{"machine":"host-a","pane":"w1:design"},"ops-lane":{"machine":"host-a","pane":"w1:ops"}}}`

// stallPlainHub builds the hub of stall_notice_ack_test.go over a route file,
// puts the job record in the form a case names, and orders the newest order
// of the job's lane acknowledged, so only the plain case decides (hk 12521).
func stallPlainHub(t *testing.T, lanes string, record func(*HubServer)) (*HubServer, *hubAgent, *bytes.Buffer) {
	t.Helper()
	h, agent, logs := stallAckHubLanes(t, lanes)
	h.mu.Lock()
	record(h)
	h.mu.Unlock()
	stallAckAckOrder(t, h, "ev-plain-order")
	logs.Reset()
	return h, agent, logs
}

// stallPlainRelay relays the notice and checks its filed type, the info log and
// the wake that a blocked notice causes.
func stallPlainRelay(t *testing.T, h *HubServer, agent *hubAgent, logs *bytes.Buffer, wantType string) {
	t.Helper()
	res := h.relayLaneEvent(stallAckNotice(stallAckEvent, "blocked", stallAckText(stallAckJob)), agent)
	if res.ID == 0 || res.PersistFailed || res.Machine != "inbox" {
		t.Fatalf("relay result=%+v, want an inbox item", res)
	}
	stallAckAssert(t, h, agent, logs, stallAckEvent, wantType, wantType == "blocked", wantType == "info", false)
}

// One case per row of the job record table of docs/config.md (hk 12521). The
// route is the job's own route, bound to the job, except where a row says
// otherwise, so each row isolates the record.
func TestStallNoticeJobRecordRowsOfTheTable(t *testing.T) {
	bound := stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`, "")
	cases := []struct {
		name     string
		lanes    string
		record   func(*HubServer)
		wantType string
	}{
		{
			name:  "record holds node label and pane equal to the notice",
			lanes: stallAckLanes,
			record: func(h *HubServer) {
				// Unchanged: stallAckHubLanes sets node, label and pane equal to the notice.
			},
			wantType: "info",
		},
		{
			name:  "record names another node",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Node = "host-b"
			},
			wantType: "blocked",
		},
		{
			name:  "record names another label",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].AgentLabel = "stalltest-other-label"
			},
			wantType: "blocked",
		},
		{
			name:  "record names another pane",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Pane = "w1:other"
			},
			wantType: "blocked",
		},
		{
			name:  "finished record names another pane",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Pane = "w1:other"
				h.jobs[stallAckJob].Completed = true
			},
			wantType: "blocked",
		},
		{
			name:  "finished record with node and label equal and no pane, bound route decides",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Pane = ""
				h.jobs[stallAckJob].Completed = true
			},
			wantType: "info",
		},
		{
			name:  "finished record with no pane names another node",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Node = "host-b"
				h.jobs[stallAckJob].Pane = ""
				h.jobs[stallAckJob].Completed = true
			},
			wantType: "blocked",
		},
		{
			name:  "record with no pane that is not finished",
			lanes: bound,
			record: func(h *HubServer) {
				h.jobs[stallAckJob].Pane = ""
			},
			wantType: "blocked",
		},
		{
			name:  "no record, bound route decides",
			lanes: bound,
			record: func(h *HubServer) {
				delete(h.jobs, stallAckJob)
			},
			wantType: "info",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h, agent, logs := stallPlainHub(t, tc.lanes, tc.record)
			stallPlainRelay(t, h, agent, logs, tc.wantType)
		})
	}
}

// The two rows decided by the job's own route, each in both forms a finished
// job can take after a restart: a record completed without a pane, and no
// record. Only a route bound to the job, on this machine and pane, files info;
// every other route stays blocked (hk 12521).
func TestStallNoticeFinishedJobRouteDecidesRowsStayBlocked(t *testing.T) {
	forms := []struct {
		name   string
		record func(*HubServer)
	}{
		{name: "finished without pane", record: func(h *HubServer) {
			h.jobs[stallAckJob].Pane = ""
			h.jobs[stallAckJob].Completed = true
		}},
		{name: "no record", record: func(h *HubServer) {
			delete(h.jobs, stallAckJob)
		}},
	}
	routes := []struct {
		name     string
		lanes    string
		wantType string
	}{
		{
			name:     "bound to the job on this machine and pane",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`, ""),
			wantType: "info",
		},
		{
			name:     "no route",
			lanes:    stallPlainNoJobRoute,
			wantType: "blocked",
		},
		{
			name:     "sink",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job","sink":true}`, ""),
			wantType: "blocked",
		},
		{
			name:     "another machine",
			lanes:    stallAckLanesWith(`{"machine":"host-b","pane":"w1:worker","job":"stalltest-job"}`, ""),
			wantType: "blocked",
		},
		{
			name:     "another pane",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:other","job":"stalltest-job"}`, ""),
			wantType: "blocked",
		},
		{
			name:     "bound to another job",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-other-job"}`, ""),
			wantType: "blocked",
		},
		{
			name:     "empty binding",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker"}`, ""),
			wantType: "blocked",
		},
		{
			name:     "another route names the job",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`, `"stalltest-alias":{"machine":"host-a","pane":"w1:other","job":"stalltest-job"}`),
			wantType: "blocked",
		},
		{
			name:     "another route on this machine and pane",
			lanes:    stallAckLanesWith(`{"machine":"host-a","pane":"w1:worker","job":"stalltest-job"}`, `"stalltest-alias":{"machine":"host-a","pane":"w1:worker","job":"stalltest-other-job"}`),
			wantType: "blocked",
		},
	}
	for _, form := range forms {
		for _, route := range routes {
			t.Run(form.name+" "+route.name, func(t *testing.T) {
				h, agent, logs := stallPlainHub(t, route.lanes, form.record)
				stallPlainRelay(t, h, agent, logs, route.wantType)
			})
		}
	}
}

// A notice whose newest order is acknowledged and whose plain case fails stays
// blocked, and the hub logs one info line with the job and the failed
// condition's name and no text of the notice (hk 12521).
func TestStallNoticeKeptBlockedLogsTheFailedCondition(t *testing.T) {
	finishedNoPane := func(h *HubServer) {
		h.jobs[stallAckJob].Pane = ""
		h.jobs[stallAckJob].Completed = true
	}
	t.Run("acknowledged newest order and no job route", func(t *testing.T) {
		h, agent, logs := stallPlainHub(t, stallPlainNoJobRoute, finishedNoPane)
		stallPlainRelay(t, h, agent, logs, "blocked")
		logstr := logs.String()
		want := `condition="job route missing"`
		if strings.Count(logstr, "stall notice kept blocked") != 1 || !strings.Contains(logstr, "level=INFO") || !strings.Contains(logstr, "job="+stallAckJob) || !strings.Contains(logstr, want) {
			t.Fatalf("log=%q, want one INFO line with the job and %s", logstr, want)
		}
		if strings.Contains(logstr, "screen-secret") || strings.Contains(logstr, "owner owner") {
			t.Fatalf("log holds notice text: %q", logstr)
		}
	})
	t.Run("newest order not acknowledged logs nothing", func(t *testing.T) {
		h, agent, logs := stallAckHubLanes(t, stallPlainNoJobRoute)
		h.mu.Lock()
		finishedNoPane(h)
		h.mu.Unlock()
		stallAckRow(t, h, stallAckJob, "lane.event", "order", "ev-plain-unacked")
		logs.Reset()
		stallPlainRelay(t, h, agent, logs, "blocked")
		if strings.Contains(logs.String(), "stall notice kept blocked") {
			t.Fatalf("unacknowledged newest order logged: %q", logs.String())
		}
	})
}
