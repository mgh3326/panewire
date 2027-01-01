package fleet

import (
	"math"
	"testing"

	"github.com/mgh3326/panewire/internal/fleetevent"
)

func pressureTestHost(name string, pressure *float64, caps ...string) selHost {
	return selHost{name: name, awake: true, view: &HostView{Name: name, Connected: true, Score: ptrF(77), Signals: PlacementSignals{
		Power: ptrF(100), BridgedJobs: ptrI(0), Terms: &PlacementTerms{CPU: 0.8, Jobs: 0.5, Mem: 0.01, IO: 0.01, Load: 0.01},
		Load1PerCore: ptrF(5), MemAvailable: ptrF(0.01),
	}, Extra: HostExtra{Pressure: pressure, MemFreePct: ptrF(10), SwapInPerS: ptrF(999999)}}, cfg: map[string]any{"caps": stringsToAny(caps)}}
}

func stringsToAny(values []string) []any {
	out := make([]any, len(values))
	for i, value := range values {
		out[i] = value
	}
	return out
}

func pressureTestPolicy() shadowPolicy {
	return shadowPolicy{threshold: 1, cpuBusyOver: 1, hysteresis: 1.25, freeFloor: 0.05, bridgeCost: 10}
}

func pressureRanked(hosts []selHost, pol shadowPolicy) []fleetevent.ShadowHostRank {
	return shadowRank(rankHosts(shadowPressure(hosts, shadowReq{class: workHeavy}, pol)))
}

func TestPlacementShadowPressureArm_T12367(t *testing.T) {
	pol := pressureTestPolicy()
	mac0 := pressureTestHost("mac", ptrF(0), "macos")
	other := pressureTestHost("other", nil, "linux")
	other.score = ptrF(20)
	got := pressureRanked([]selHost{mac0, other}, pol)
	if got[0].Host != "mac" || got[0].Score == nil || *got[0].Score != 40 {
		t.Fatalf("level zero must use CPU × jobs × power only: %+v", got)
	}

	mac1 := pressureTestHost("mac", ptrF(1), "macos")
	mac1.view.Signals.BridgedJobs = ptrI(1)
	got = pressureRanked([]selHost{mac1}, pol)
	if got[0].Score == nil || math.Abs(*got[0].Score-10) > 1e-9 {
		t.Fatalf("level one score=%v, want 10", *got[0].Score)
	}

	mac2 := pressureTestHost("mac", ptrF(2), "macos")
	got = pressureRanked([]selHost{mac2}, pol)
	if len(got) != 0 {
		t.Fatalf("level two was not refused: %+v", got)
	}

	linux := pressureTestHost("linux", ptrF(2), "linux")
	got = pressureRanked([]selHost{linux}, pol)
	if len(got) != 1 || got[0].Score == nil || *got[0].Score != 40 {
		t.Fatalf("Linux pressure was used as a level: %+v", got)
	}

	missing := pressureTestHost("missing", nil, "macos")
	got = pressureRanked([]selHost{missing}, pol)
	if len(got) != 1 || got[0].Score == nil || *got[0].Score != 40 {
		t.Fatalf("missing pressure should give term one: %+v", got)
	}

	floor := pressureTestHost("floor", ptrF(0), "macos")
	floor.memExcluded, floor.memOnly, floor.fit, floor.fitNoMem = true, true, "excluded", ""
	usable := true
	floor.view.Extra.Usable = &usable
	got = pressureRanked([]selHost{floor}, pol)
	if len(got) != 1 || got[0].Host != "floor" {
		t.Fatalf("known level zero did not restore memory-floor host: %+v", got)
	}
	floor.view.Extra.Pressure = nil
	if got = pressureRanked([]selHost{floor}, pol); len(got) != 0 {
		t.Fatalf("unknown level restored memory-floor host: %+v", got)
	}
	floor.memExcluded, floor.memOnly, floor.fit, floor.fitNoMem = false, false, "other-refusal", ""
	floor.view.Extra.Pressure = ptrF(0)
	if got = pressureRanked([]selHost{floor}, pol); len(got) != 0 {
		t.Fatalf("pressure arm lifted a non-memory refusal: %+v", got)
	}
}
