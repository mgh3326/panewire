package fleet

import (
	"testing"

	"github.com/mgh3326/panewire/internal/fleetevent"
)

// pressureFleetHosts are the host-first fleet's hosts, in the order the hub
// publishes them, with the hub's score for each.
var pressureFleetHosts = []struct {
	name  string
	score float64
}{{"mac-b", 100}, {"cloud-small", 90}, {"cloud-tiny", 40}, {"pi", 30}}

// pressureFleetReadings are the memory readings one hub snapshot carries:
// free percentage and swap-in rate for every host, and macPressure for the Mac
// (nil when it sends none). present false is a snapshot with no readings at all.
type pressureFleetReadings struct {
	present     bool
	macPressure *float64
	freePct     float64
	swapIn      float64
}

// runPressureFleet publishes one hub snapshot of the host-first fleet with the
// readings, selects through the hub's fleet state (stateSource) and returns the
// live record together with the placement_shadow event of that selection.
func runPressureFleet(t *testing.T, r pressureFleetReadings) (string, *fleetevent.PlacementShadow) {
	t.Helper()
	scores := map[string]float64{}
	for _, h := range pressureFleetHosts {
		scores[h.name] = h.score
	}
	a, s, src := workerFleet(t, scores)
	now := a.Now()
	a.Config.Hub = map[string]any{"hub_url": "https://hub.invalid"}
	var states []map[string]any
	for _, h := range pressureFleetHosts {
		load := fsLoad(h.name, true, h.score, 0.4, now)
		body := load["load"].(map[string]any)
		body["signals"] = map[string]any{
			"power": 100.0, "live_jobs": 0, "bridged_jobs": 0,
			"terms": map[string]any{"cpu": 0.8, "mem": 0.2, "io": 0.2, "load": 0.2, "jobs": 0.5},
		}
		if r.present {
			body["memory_free_pct"], body["swap_in_per_s"] = r.freePct, r.swapIn
		}
		if h.name == "mac-b" && r.macPressure != nil {
			body["pressure"] = *r.macPressure
		}
		states = append(states, fsPublisher(h.name, true, now), load)
	}
	a.State = &fakeStateReader{snap: fsSnapshot(t, now, states...)}
	a.Source = stateSource{a: a, inner: src}
	events := shadowEvents(a)
	live := liveRecord(t, a, s, events)
	return live, shadowEventOf(t, *events).Shadow
}

// The hub's snapshots of one fleet that differ only in the pressure, free
// percentage and swap-rate readings select the same host with the same live
// order and scores. The placement_shadow event of the first carries those
// readings, and the memory source, for every host that reported them.
func TestPlacementShadowPressureSnapshotInputs_T12367(t *testing.T) {
	first := pressureFleetReadings{present: true, macPressure: ptrF(0), freePct: 10, swapIn: 3}
	second := pressureFleetReadings{present: true, macPressure: ptrF(1), freePct: 60, swapIn: 800}
	liveFirst, sh := runPressureFleet(t, first)
	liveSecond, _ := runPressureFleet(t, second)
	if liveFirst != liveSecond {
		t.Fatalf("live order, scores or chosen host changed with the readings:\nfirst  %s\nsecond %s", liveFirst, liveSecond)
	}

	inputs := map[string]fleetevent.ShadowInput{}
	for _, in := range sh.Inputs {
		inputs[in.Host] = in
	}
	if len(inputs) != len(pressureFleetHosts) {
		t.Fatalf("shadow inputs for %d hosts, want %d: %+v", len(inputs), len(pressureFleetHosts), sh.Inputs)
	}
	mac := inputs["mac-b"]
	if mac.MemorySrc != "pressure" || mac.Pressure == nil || *mac.Pressure != 0 || mac.MemFreePct == nil || *mac.MemFreePct != 10 || mac.SwapInPerS == nil || *mac.SwapInPerS != 3 {
		t.Fatalf("mac-b inputs %+v", mac)
	}
	for _, name := range []string{"cloud-small", "cloud-tiny", "pi"} {
		in := inputs[name]
		if in.Pressure != nil || in.MemFreePct == nil || *in.MemFreePct != 10 || in.SwapInPerS == nil || *in.SwapInPerS != 3 || in.MemorySrc != "available" {
			t.Fatalf("%s inputs %+v: no pressure reading, but free and swap come from the snapshot", name, in)
		}
	}

	// A snapshot with no memory readings leaves every one of them nil.
	_, none := runPressureFleet(t, pressureFleetReadings{})
	for _, in := range none.Inputs {
		if in.Pressure != nil || in.MemFreePct != nil || in.SwapInPerS != nil {
			t.Fatalf("%s reported readings the snapshot did not send: %+v", in.Host, in)
		}
	}
}
