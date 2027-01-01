package fleet

import (
	"context"
	"testing"
)

func TestPlacementShadowPressureSnapshotInputs_T12367(t *testing.T) {
	a := testApp(t)
	a.Config.Hub = map[string]any{"hub_url": "https://hub.invalid"}
	now := a.Now()
	load := fsLoad("host-a", true, 77, 0.4, now)
	load["load"].(map[string]any)["memory_free_pct"] = 10.0
	load["load"].(map[string]any)["swap_used_mb"] = 3.0
	load["load"].(map[string]any)["swap_in_per_s"] = 8.0
	load["load"].(map[string]any)["pressure"] = 0.0
	load["load"].(map[string]any)["signals"] = map[string]any{
		"power": 100.0, "live_jobs": 0, "bridged_jobs": 0,
		"terms": map[string]any{"cpu": 0.8, "mem": 0.2, "io": 0.2, "load": 0.2, "jobs": 0.5},
	}
	reader := &fakeStateReader{snap: fsSnapshot(t, now, fsPublisher("host-a", true, now), load)}
	a.State = reader
	views, why := a.hubHosts(context.Background())
	if why != "" || len(views) != 1 {
		t.Fatalf("snapshot hosts=%+v why=%q", views, why)
	}
	host := views[0]
	if host.Extra.MemFreePct == nil || *host.Extra.MemFreePct != 10 || host.Extra.SwapUsedMB == nil || *host.Extra.SwapUsedMB != 3 || host.Extra.SwapInPerS == nil || *host.Extra.SwapInPerS != 8 || host.Extra.Pressure == nil || *host.Extra.Pressure != 0 {
		t.Fatalf("HostExtra did not preserve snapshot readings: %+v", host.Extra)
	}
	local := selHost{name: host.Name, awake: true, score: host.Score, view: &host, cfg: map[string]any{"caps": []any{"macos"}}}
	rec := a.recordPlacementShadow(Spawn{Job: "job"}, "implementer", nil, []selHost{local}, []selHost{local}, now)
	if rec == nil || rec.sh.Arms[shadowArmPressure].Outcome == "" {
		t.Fatalf("pressure arm missing: %+v", rec)
	}
	if len(rec.sh.Inputs) != 1 || rec.sh.Inputs[0].MemorySrc != "pressure" || rec.sh.Inputs[0].Pressure == nil || rec.sh.Inputs[0].MemFreePct == nil || rec.sh.Inputs[0].SwapInPerS == nil {
		t.Fatalf("snapshot pressure readings missing from shadow inputs: %+v", rec.sh.Inputs)
	}

	legacy := fsLoad("host-a", true, 77, 0.4, now)
	reader.snap = fsSnapshot(t, now, fsPublisher("host-a", true, now), legacy)
	a.fleetLog = nil
	oldViews, why := a.hubHosts(context.Background())
	if why != "" || len(oldViews) != 1 || oldViews[0].Extra.Pressure != nil || oldViews[0].Extra.MemFreePct != nil || oldViews[0].Extra.SwapInPerS != nil {
		t.Fatalf("older snapshot did not leave readings nil: %+v why=%q", oldViews, why)
	}
	if oldViews[0].Name != host.Name || *oldViews[0].Score != *host.Score {
		t.Fatalf("memory snapshot fields changed live order or score: new=%+v old=%+v", host, oldViews[0])
	}

}
