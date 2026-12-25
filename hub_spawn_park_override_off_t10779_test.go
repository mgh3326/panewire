package panewire

import (
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/parkreason"
)

// hk 10779: a host whose accepting override is off was turned off by a person
// on purpose, so its park asks nobody for anything. It is self-clearing: no
// desk notice, no listed park, and the owner gets the ordinary SPAWN_PARKED
// line when the request is urgent. A needs-person refusal in the same row
// still names the cause.

// An override-off park is never noticed to the desk nor listed, however long it
// waits, and the store reads that feed both skip it.
func TestOverrideOffParkIsNotDeskNoticedOrListedT10779(t *testing.T) {
	clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	// The desk notice reads the task priority through the hub's own client, as
	// hk 7320 does; the owner path's env client is not used for it.
	priorityServer := newParkDeskPriorityServer(t, map[string]int{"466101": 1})
	client := priorityServer.client(t)
	t.Setenv("HANDOFFKEEP_URL", "http://127.0.0.1:1")
	t.Setenv("HANDOFFKEEP_TOKEN_SVC_PANEWIRE", "unused")
	h, _ := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
	task := claimParkRequest(t, h, 1, clock)
	reason := spawnParkQuota + "," + parkreason.HostNotAcceptingCode(parkreason.OverrideOff)
	if !parkNow(t, h, task, reason) {
		t.Fatal("the park was refused")
	}
	// The desk delay counts from the first sweep that sees the park.
	checkParkNotices(t, h)
	clock = clock.Add(31 * time.Minute)
	checkParkNotices(t, h)
	if got, err := h.inbox.store.list("operator-desk", false); err != nil || len(got) != 0 {
		t.Fatalf("an override-off park sent a desk notice: %+v err=%v", got, err)
	}
	desk, err := h.inbox.store.needsPersonParkDeskNoticeCandidates(t.Context(), clock, spawnDefaultParkDeskNotice, spawnParkNoticeCursor{}, spawnParkDeskNoticePage)
	if err != nil || len(desk) != 0 {
		t.Fatalf("the desk candidate read returned %d rows, err=%v", len(desk), err)
	}
	list, err := h.fleetParkedRead(t.Context(), clock)
	if err != nil || len(list.Parked) != 0 {
		t.Fatalf("an override-off park is listed as parked: %+v err=%v", list.Parked, err)
	}
}

// An urgent request parked only on an off host, or on quota and an off host,
// gets its owner's one SPAWN_PARKED line, as a capacity park does.
func TestOverrideOffParkOwnerGetsSpawnParkedLineT10779(t *testing.T) {
	off := parkreason.HostNotAcceptingCode(parkreason.OverrideOff)
	for _, reason := range []string{off, spawnParkQuota + "," + off} {
		clock := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
		newParkNoticePriority(t, map[string]int{"466101": 1})
		_, client, stop := newFakeHandoffkeep(t)
		t.Cleanup(stop)
		h, destination := parkNoticeHub(t, filepath.Join(t.TempDir(), "inbox.sqlite3"), client, &clock)
		task := claimParkRequest(t, h, 1, clock)
		if !parkNow(t, h, task, reason) {
			t.Fatalf("park %q was refused", reason)
		}
		clock = clock.Add(31 * time.Minute)
		checkParkNotices(t, h)
		clock = clock.Add(2 * time.Minute)
		checkParkNotices(t, h)
		clock = clock.Add(2 * time.Minute)
		checkParkNotices(t, h)
		injected := spawnFailedInjections(destination)
		if len(injected) != 1 {
			t.Fatalf("%q: owner lane received %d injections, want 1: %+v", reason, len(injected), injected)
		}
		for _, want := range []string{"SPAWN_PARKED", "request=" + task.Request.RequestID, "reason=" + reason} {
			if !strings.Contains(injected[0].Text, want) {
				t.Fatalf("%q: notice omits %q: %q", reason, want, injected[0].Text)
			}
		}
		if got, err := h.inbox.store.list("operator-desk", false); err != nil || len(got) != 0 {
			t.Fatalf("%q: an owner-noticed park sent a desk notice: %+v err=%v", reason, got, err)
		}
	}
}

// Naming the refusals of one row: a needs-person sub-reason replaces a kept one
// that clears itself, and the order of the refusals does not matter.
func TestRefusalRowKeepsTheNeedsPersonSubReasonT10779(t *testing.T) {
	refusal := func(sub string) fleet.PlacementCandidateRecord {
		return fleet.PlacementCandidateRecord{Host: "mac-" + sub, Outcome: "skipped", Reason: "not_accepting(" + sub + ")"}
	}
	for _, tc := range []struct {
		name  string
		tried []fleet.PlacementCandidateRecord
		want  string
	}{
		{"off then battery", []fleet.PlacementCandidateRecord{refusal("override_off"), refusal("on_battery")}, "host_not_accepting(on_battery)"},
		{"battery then off", []fleet.PlacementCandidateRecord{refusal("on_battery"), refusal("override_off")}, "host_not_accepting(on_battery)"},
		{"memory then power", []fleet.PlacementCandidateRecord{refusal("memory_pressure"), refusal("power_unknown")}, "host_not_accepting(power_unknown)"},
		{"battery then power", []fleet.PlacementCandidateRecord{refusal("on_battery"), refusal("power_unknown")}, "host_not_accepting(on_battery)"},
		{"quota then off", []fleet.PlacementCandidateRecord{{Host: "desk", Outcome: "skipped", Reason: "quota_refused"}, refusal("override_off")}, "quota,host_not_accepting(override_off)"},
	} {
		if got := spawnParkReasonOfRefusals(tc.tried); got != tc.want {
			t.Errorf("%s: reason = %q, want %q", tc.name, got, tc.want)
		}
	}
}

// The refusal still names its cause, and the host whose refusal gave it is
// still that host: the code is stored and shown even though no person is asked.
func TestOverrideOffNamesItsCauseAndHostT10779(t *testing.T) {
	refusal := []fleet.PlacementCandidateRecord{{Host: "mac-work", Outcome: "skipped", Reason: "not_accepting(override_off)"}}
	code := parkreason.HostNotAcceptingCode(parkreason.OverrideOff)
	if got := spawnParkReasonFor(80, "local spawns are disabled on this host; no remote candidate completed (tried: override off)", refusal); got != code {
		t.Fatalf("reason = %q, want %q", got, code)
	}
	tried := []hubSpawnTried{{Host: "mac-work", Reason: "not_accepting(override_off)"}}
	if got := spawnParkTriedHost(tried, code); got != "mac-work" {
		t.Fatalf("host of %q = %q, want mac-work", code, got)
	}
}
