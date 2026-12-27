package fleet

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"slices"
	"testing"
)

// hk 11260: host a is saturated (free .03, power 100); host b has free .30 and a
// CPU speed limit ratio of .7 on power 35. The hub publishes b with power 24.5
// and no throttled reason, so the engine puts it first.
func TestSortPlaceCandidatesSpeedLimitedHostFirst_t11260(t *testing.T) {
	mk := func(name string, order int, free, power, score float64, reason string) *placeCandidate {
		sig := PlacementSignals{Terms: &PlacementTerms{CPU: free, Mem: 1, IO: 1, Load: 1, Jobs: 1}, Power: ptrF(power), BelowFreeFloor: free < 0.05}
		view := HostView{Name: name, Connected: true, Reason: reason, Source: "prometheus", Signals: sig}
		return &placeCandidate{name: name, order: order, awake: true, load: ptrF(0.1), score: ptrF(score), signals: sig, login: loginUnknown, unusable: !viewUsable(view, false)}
	}
	a := mk("a", 0, 0.03, 100, 3, "memory_unknown")
	b := mk("b", 1, 0.30, 24.5, 7.35, "memory_unknown")
	for _, ordered := range [][]*placeCandidate{{a, b}, {b, a}} {
		sortPlaceCandidates(ordered, 0.5, "")
		if ordered[0].name != "b" {
			t.Fatalf("order %s,%s: want b first", ordered[0].name, ordered[1].name)
		}
	}
	// The hub's reason under speed_floor still keeps a host behind.
	throttled := mk("b", 1, 0.30, 35, -89.5, "memory_unknown,throttled")
	ordered := []*placeCandidate{throttled, a}
	sortPlaceCandidates(ordered, 0.5, "")
	if ordered[0].name != "a" {
		t.Fatalf("order %s first: a throttled host must stay a fallback", ordered[0].name)
	}
}

// The record of a scaled host carries the keys it always did: hk rejects a
// record with an unknown one.
func TestPlacementRecordOfASpeedLimitedHostKeys_t11260(t *testing.T) {
	hosts, err := parseHubHosts(`{"source":"prometheus","candidates":[{"machine":"host-b","score":7.35,"connected":true,"reason":"memory_unknown","throttled":false,"signals":{"cpu_busy_1m":0.7,"cpu_busy_5m":0.7,"mem_available":0.9,"swap_in_mbps":null,"live_jobs":0,"terms":{"cpu":0.3,"mem":1,"io":1,"load":1,"jobs":1},"free":0.3,"power":24.5,"bridged_jobs":0}}]}`)
	if err != nil {
		t.Fatal(err)
	}
	a := placementApp(t, &fakePlacementSource{hosts: hosts})
	h := placementServer(t, a)
	a.Config.Local = map[string]any{"spawn": false}
	a.Config.Hosts = map[string]map[string]any{"host-b": {}}
	a.Config.HostOrder = []string{"host-b"}
	plan, err := a.plan(context.Background(), Spawn{Profile: "claude"}, "", 0)
	if err != nil {
		t.Fatal(err)
	}
	s := Spawn{Job: "job-speed", Task: "11260", Profile: "claude", Host: "auto", placement: &placementDecision{plan: plan}}
	a.finishPlacement(context.Background(), s, errors.New("refused"))
	requests, _ := h.snapshot()
	if len(requests) != 1 {
		t.Fatalf("want one record, got %d", len(requests))
	}
	var wire struct {
		Candidates []map[string]json.RawMessage `json:"candidates"`
	}
	if err := json.Unmarshal(requests[0], &wire); err != nil {
		t.Fatal(err)
	}
	for _, candidate := range wire.Candidates {
		if string(candidate["host"]) != `"host-b"` {
			continue
		}
		got := slices.Sorted(maps.Keys(candidate))
		want := []string{"bridged_jobs", "cpu_busy_5m", "host", "live_jobs", "mem_available", "outcome", "power", "reason", "score", "terms"}
		if !slices.Equal(got, want) || string(candidate["power"]) != "24.5" {
			t.Fatalf("record keys=%v power=%s, want %v and 24.5", got, candidate["power"], want)
		}
		return
	}
	t.Fatalf("host-b not recorded: %s", requests[0])
}
