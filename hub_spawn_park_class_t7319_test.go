package panewire

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/parkreason"
)

// hk 7319: a park says what holds a request and whether a person must clear
// it. The needs_person parks are listed as "parked" in the fleet status
// snapshot and GET /v1/state; the self-clearing ones are never listed. The
// spawn status read carries park_class.

// parkedListOf reads the needs-person list the hub would publish now.
func parkedListOf(t *testing.T, h *HubServer) fleetParkedList {
	t.Helper()
	list, err := h.fleetParkedRead(t.Context(), h.now())
	if err != nil {
		t.Fatal(err)
	}
	return list
}

func parkedRequestIDs(list fleetParkedList) []string {
	ids := make([]string, 0, len(list.Parked))
	for _, entry := range list.Parked {
		ids = append(ids, entry.RequestID)
	}
	return ids
}

// Invariants 1 and 2: the cause and class of a host-on-battery park read in
// the status read, GET /v1/state and the snapshot; quota and host_full parks
// are not listed.
func TestParkNeedsPersonReadsCauseAndClassT7319(t *testing.T) {
	h := asyncSpawnHub(t)
	clock := expiryClock(h, expiryNow())
	h.spawnRand = func() float64 { return 0.5 }
	onBattery := claimParkRequest(t, h, 1, *clock)
	parkNow(t, h, onBattery, parkreason.HostNotAcceptingCode(parkreason.OnBattery))
	quota := claimParkRequest(t, h, 2, *clock)
	parkNow(t, h, quota, spawnParkQuota)
	full := claimParkRequest(t, h, 3, *clock)
	parkNow(t, h, full, spawnParkHostFull)

	server := httptest.NewServer(h.Handler())
	defer server.Close()
	code, _, body := t14HTTP(t, http.MethodGet, server.URL+"/v1/spawns/"+onBattery.Request.RequestID, t14OperatorToken, nil)
	var status struct {
		Status    string `json:"status"`
		Reason    string `json:"reason"`
		ParkClass string `json:"park_class"`
	}
	if code != http.StatusOK || json.Unmarshal(body, &status) != nil || status.Status != "parked" || status.Reason != "host_not_accepting(on_battery)" || status.ParkClass != string(parkreason.NeedsPerson) {
		t.Fatalf("status read %d %s", code, body)
	}
	code, _, body = t14HTTP(t, http.MethodGet, server.URL+"/v1/spawns/"+quota.Request.RequestID, t14OperatorToken, nil)
	if err := json.Unmarshal(body, &status); code != http.StatusOK || err != nil || status.Reason != spawnParkQuota || status.ParkClass != string(parkreason.SelfClearing) {
		t.Fatalf("quota status read %d %s", code, body)
	}

	stored := parkedTask(t, h, onBattery.Request.RequestID)
	wantEntry := FleetParked{
		RequestID:   onBattery.Request.RequestID,
		Job:         onBattery.Job,
		OwnerLane:   onBattery.Owner,
		Reason:      "host_not_accepting(on_battery)",
		Since:       clock.UTC().Format(time.RFC3339),
		NextCheckAt: stored.NextCheck.UTC().Format(time.RFC3339),
	}
	list := parkedListOf(t, h)
	if len(list.Parked) != 1 || list.ParkedTruncated {
		t.Fatalf("parked list = %+v, want only the host on battery", list.Parked)
	}
	if got := list.Parked[0]; got.RequestID != wantEntry.RequestID || got.Job != wantEntry.Job || got.OwnerLane != wantEntry.OwnerLane || got.Reason != wantEntry.Reason || got.Since != wantEntry.Since || got.NextCheckAt != wantEntry.NextCheckAt {
		t.Fatalf("parked entry = %+v, want %+v", got, wantEntry)
	}

	code, _, body = t14HTTP(t, http.MethodGet, server.URL+"/v1/state", t14OperatorToken, nil)
	var state struct {
		Parked []FleetParked `json:"parked"`
	}
	if code != http.StatusOK || json.Unmarshal(body, &state) != nil || len(state.Parked) != 1 || state.Parked[0].RequestID != onBattery.Request.RequestID {
		t.Fatalf("GET /v1/state parked = %d %s", code, body)
	}

	h.fleetStatusPlanFn = func(context.Context) []fleet.StatusPlan { return nil }
	snapshot, err := h.fleetStatusDocument(t.Context(), *clock)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := snapshot.body()
	if err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Parked []FleetParked `json:"parked"`
	}
	if err := json.Unmarshal([]byte(encoded), &doc); err != nil || len(doc.Parked) != 1 || doc.Parked[0].Reason != "host_not_accepting(on_battery)" {
		t.Fatalf("snapshot parked = %s (%v)", encoded, err)
	}
}

// Invariant 3: a node down under ten minutes is self-clearing; at ten minutes
// it is listed as node_disconnected.
func TestParkNodeDisconnectedNeedsPersonAfterTenMinutesT7319(t *testing.T) {
	h := asyncSpawnHub(t)
	clock := expiryClock(h, expiryNow())
	task := claimParkRequest(t, h, 1, *clock)
	parkNow(t, h, task, spawnParkNodeDisconnected)
	*clock = clock.Add(parkreason.NodeDownGrace - time.Second)
	if list := parkedListOf(t, h); len(list.Parked) != 0 {
		t.Fatalf("node down under ten minutes is listed: %+v", list.Parked)
	}
	*clock = clock.Add(time.Second)
	list := parkedListOf(t, h)
	if len(list.Parked) != 1 || list.Parked[0].RequestID != task.Request.RequestID || list.Parked[0].Reason != spawnParkNodeDisconnected {
		t.Fatalf("node down ten minutes is not listed as node_disconnected: %+v", list.Parked)
	}
}

// Invariant 5: more than fifty needs_person parks list fifty, oldest first,
// with parked_truncated. A self-clearing backlog older than them does not
// fill the read.
func TestParkedListCapsAtFiftyOldestFirstT7319(t *testing.T) {
	h := asyncSpawnHub(t)
	clock := expiryClock(h, expiryNow())
	n := 0
	for range 60 {
		n++
		*clock = clock.Add(time.Second)
		parkNow(t, h, claimParkRequest(t, h, n, *clock), spawnParkQuota)
	}
	var wantFirst string
	for i := range 51 {
		n++
		*clock = clock.Add(time.Second)
		task := claimParkRequest(t, h, n, *clock)
		parkNow(t, h, task, parkreason.HostNotAcceptingCode(parkreason.OnBattery))
		if i == 0 {
			wantFirst = task.Request.RequestID
		}
	}
	list := parkedListOf(t, h)
	if len(list.Parked) != fleetParkedMax || !list.ParkedTruncated {
		t.Fatalf("listed %d, truncated %v; want %d and true", len(list.Parked), list.ParkedTruncated, fleetParkedMax)
	}
	if list.Parked[0].RequestID != wantFirst {
		t.Fatalf("first listed %s, want the oldest wait %s", list.Parked[0].RequestID, wantFirst)
	}
	for i := 1; i < len(list.Parked); i++ {
		if list.Parked[i].Since < list.Parked[i-1].Since {
			t.Fatalf("list is not oldest first at %d: %s before %s", i, list.Parked[i-1].Since, list.Parked[i].Since)
		}
	}
}

// The park reason names the host's cause: a refusal names its sub-reason, a
// login names its pool, and the host that names it is the one listed.
func TestParkReasonNamesHostCauseAndLoginT7319(t *testing.T) {
	const noCandidate = "local spawns are disabled on this host; no remote candidate completed"
	for _, tc := range []struct {
		name  string
		tried []fleet.PlacementCandidateRecord
		want  string
		host  string
	}{
		{"on battery", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(on_battery)"}}, "host_not_accepting(on_battery)", "mac-work"},
		{"no power report", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(power_unknown)"}}, "host_not_accepting(power_unknown)", "mac-work"},
		{"override off", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(override_off)"}}, "host_not_accepting(override_off)", "mac-work"},
		{"memory pressure", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(memory_pressure)"}}, "host_not_accepting(memory_pressure)", ""},
		{"bare refusal clears itself", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting"}}, spawnParkNoEligibleHost, ""},
		{"login missing names the pool", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "login_missing(claude)"}}, "login_missing(claude)", "mac-work"},
		{"two blockers", []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(on_battery)"}, {Host: "desk", Outcome: "skipped", Reason: "quota_exhausted"}}, "quota,host_not_accepting(on_battery)", "mac-work"},
	} {
		if got := spawnParkReasonFor(80, noCandidate+" (tried: "+tc.name+")", tc.tried); got != tc.want {
			t.Errorf("%s: reason = %q, want %q", tc.name, got, tc.want)
		}
		if got := spawnParkTriedHost(spawnTriedCandidates(tc.tried), parkreason.Listed(tc.want, parkreason.NodeDownGrace)); got != tc.host {
			t.Errorf("%s: host = %q, want %q", tc.name, got, tc.host)
		}
	}
}

// The entry's host is the pinned host when one is set, else the tried host
// whose refusal names the listed cause; its urgency is the flag, else the
// task priority already read.
func TestParkedEntryNamesHostTaskAndUrgencyT7319(t *testing.T) {
	now := expiryNow()
	task := hubSpawnTask{
		Request:         fleet.Submission{RequestID: "req-1", Args: []string{"--task", "7274", "--urgency", "urgent"}},
		Job:             "athk7274-aside-runner",
		Owner:           "auto_trader-design",
		ParkReason:      "host_not_accepting(on_battery)",
		ParkReasonSince: now.Add(-time.Minute),
		NextCheck:       now.Add(time.Minute),
		ParkPriority:    -1,
		Tried: []hubSpawnTried{
			{Host: "desk", Reason: "task_slots_full"},
			{Host: "mac-work", Reason: "hub_not_accepting(on_battery)"},
		},
	}
	got := fleetParkedEntry(task, now)
	if got.TaskID != 7274 || got.Host != "mac-work" || !got.Urgent || got.OwnerLane != "auto_trader-design" || got.Job != task.Job {
		t.Fatalf("entry = %+v", got)
	}
	task.Request.Args = []string{"--task", "7274", "--urgency", "normal", "--host", "mac-personal"}
	task.ParkPriority = 1
	if got := fleetParkedEntry(task, now); got.Host != "mac-personal" || got.Urgent {
		t.Fatalf("pinned host or explicit normal urgency lost: %+v", got)
	}
	task.Request.Args = []string{"--task", "7274"}
	if got := fleetParkedEntry(task, now); got.Urgent != fleet.UrgentTaskPriority(1) {
		t.Fatalf("priority read not used: urgent=%v", got.Urgent)
	}
	if got := fleetParkedEntry(hubSpawnTask{Request: fleet.Submission{RequestID: "r", Args: []string{"--task", "x"}}, ParkReason: "quota", ParkPriority: -1}, now); got.TaskID != 0 || got.Host != "" || got.Reason != "" {
		t.Fatalf("no-task entry = %+v", got)
	}
}
