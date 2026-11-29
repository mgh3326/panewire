package panewire

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Invariants 1 and 2 (hk 7278): with the switch off a listed laptop on battery
// is refused as before; with it on only on_battery lifts, and a stale or missing
// report still refuses as power_unknown.
func TestBatterySpawnSwitchLiftsOnlyOnBattery_t7278(t *testing.T) {
	for _, tc := range []struct {
		name      string
		allow     bool
		power     string
		reportAge time.Duration
		want      string // the reason text; "" is eligible
	}{
		{name: "switch off: battery is refused", power: powerSourceBattery, want: "not_accepting(on_battery)"},
		{name: "switch off: AC is eligible", power: powerSourceAC},
		{name: "switch on: battery is eligible", allow: true, power: powerSourceBattery},
		{name: "switch on: AC is eligible", allow: true, power: powerSourceAC},
		{name: "switch on: stale battery report is power_unknown", allow: true, power: powerSourceBattery, reportAge: time.Hour, want: "not_accepting(power_unknown)"},
		{name: "switch on: no report is power_unknown", allow: true, want: "not_accepting(power_unknown)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub, policy, now := powerTestHub(t, "mac-work")
			hub.batterySpawn = map[string]bool{"mac-work": tc.allow}
			if tc.power != "" {
				record := hub.nodes["mac-work"]
				record.powerSource, record.powerAt = tc.power, now.Add(-tc.reportAge)
			}
			candidate := powerReason(t, hub, policy, now, "mac-work")
			if tc.want == "" {
				if strings.Contains(candidate.Reason, "not_accepting") || !candidate.accepting {
					t.Fatalf("candidate=%+v", candidate)
				}
				return
			}
			if !strings.Contains(candidate.Reason, tc.want) || candidate.accepting {
				t.Fatalf("reason=%q accepting=%t, want %q", candidate.Reason, candidate.accepting, tc.want)
			}
		})
	}
}

// Invariant 3: the switch lifts the battery refusal and nothing else. An
// accepting override of off, the memory floor, the task slots and the lane cap
// each still make the host unusable, with the switch on.
func TestBatterySpawnSwitchDoesNotLiftOtherRefusals_t7278(t *testing.T) {
	onBattery := func(t *testing.T, hub *HubServer, now time.Time, machine string) {
		t.Helper()
		hub.batterySpawn = map[string]bool{machine: true}
		record := hub.nodes[machine]
		record.powerSource, record.powerAt = powerSourceBattery, now
	}
	t.Run("accepting override off", func(t *testing.T) {
		hub, policy, now := powerTestHub(t, "mac-work")
		onBattery(t, hub, now, "mac-work")
		hub.relayControl.acceptingOverride = map[string]acceptingOverride{"mac-work": {Mode: "off"}}
		candidate := powerReason(t, hub, policy, now, "mac-work")
		if candidate.accepting || !strings.Contains(candidate.Reason, "not_accepting") || strings.Contains(candidate.Reason, "battery") || placementUsable(candidate, policy, "hub-only") {
			t.Fatalf("reason=%q accepting=%t", candidate.Reason, candidate.accepting)
		}
	})
	t.Run("memory floor", func(t *testing.T) {
		hub, policy, now := powerTestHub(t, "mac-work")
		onBattery(t, hub, now, "mac-work")
		low := 5.0
		hub.nodes["mac-work"].hostMemory = &HubHostMemory{FreePct: &low, Source: "proc_meminfo"}
		candidate := powerReason(t, hub, policy, now, "mac-work")
		if !strings.Contains(candidate.Reason, "memory_pressure") || placementUsable(candidate, policy, "hub-only") {
			t.Fatalf("reason=%q", candidate.Reason)
		}
	})
	t.Run("task slots", func(t *testing.T) {
		hub, policy, now := powerTestHub(t, "mac-work")
		onBattery(t, hub, now, "mac-work")
		policy.Machines = map[string]PlacementMachineSlots{"mac-work": {TaskSlots: 1}}
		hub.nodes["mac-work"].activeJobs = map[string]HubActiveJob{"job-1": {JobID: "job-1", Epoch: 1}}
		candidate := powerReason(t, hub, policy, now, "mac-work")
		if !candidate.slotFull || !strings.Contains(candidate.Reason, "task_slots_full") || placementUsable(candidate, policy, "hub-only") {
			t.Fatalf("reason=%q slotFull=%t", candidate.Reason, candidate.slotFull)
		}
	})
	t.Run("lane cap", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "lanes.json")
		lanesProjectionWrite(t, path, `{"lanes":{"rev-a1":{"machine":"machine-a","pane":"w1:p1"}}}`)
		hub := lanesNodeHub(t, path, func(config *HubServerConfig) { config.LanesNodeRowCap = 1 })
		hub.connect("machine-a", "fixture", "fixture", &hubAgent{}, true)
		now := time.Now().UTC()
		hub.batterySpawn = map[string]bool{"machine-a": true}
		record := hub.nodes["machine-a"]
		record.powerSource, record.powerAt = powerSourceBattery, now
		policy := memoryPlacementPolicy("machine-b", "machine-a")
		policy.Laptops = []string{"machine-a"}
		candidate := powerReason(t, hub, policy, now, "machine-a")
		if !candidate.lanesFull || !strings.Contains(candidate.Reason, "lanes_full") || placementUsable(candidate, policy, "hub-only") {
			t.Fatalf("reason=%q lanesFull=%t", candidate.Reason, candidate.lanesFull)
		}
	})
}

// Invariant 4 and 5 (route): the operator sets the switch, it survives a restart,
// and a request without operator auth, with an unknown field, or with a bad
// machine or body is refused and changes nothing.
func TestBatterySpawnSwitchRouteSetsAndPersists_t7278(t *testing.T) {
	path := filepath.Join(t.TempDir(), "battery-spawn.json")
	config := HubServerConfig{Tokens: map[string]string{"operator": "op", "mac-work": "node"}, BatterySpawnPath: path}
	h, err := NewHubServer(config)
	if err != nil {
		t.Fatal(err)
	}
	post := func(hub *HubServer, machine, token, body string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/nodes/"+machine+"/battery-spawn", strings.NewReader(body))
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		hub.Handler().ServeHTTP(w, req)
		return w
	}
	refused := []struct {
		name, machine, token, body string
		code                       int
	}{
		{"no operator auth", "mac-work", "", `{"allow":true}`, http.StatusUnauthorized},
		{"node token is not operator", "mac-work", "node", `{"allow":true}`, http.StatusUnauthorized},
		{"unknown field", "mac-work", "op", `{"allow":true,"floor":10}`, http.StatusBadRequest},
		{"missing allow", "mac-work", "op", `{}`, http.StatusBadRequest},
		{"non-boolean allow", "mac-work", "op", `{"allow":"yes"}`, http.StatusBadRequest},
		{"bad machine id", "Bad_Machine", "op", `{"allow":true}`, http.StatusBadRequest},
		{"operator machine", "operator", "op", `{"allow":true}`, http.StatusBadRequest},
	}
	for _, tc := range refused {
		if w := post(h, tc.machine, tc.token, tc.body); w.Code != tc.code {
			t.Fatalf("%s: code %d, want %d: %s", tc.name, w.Code, tc.code, w.Body.String())
		}
		if h.batterySpawnAllowedLocked("mac-work") {
			t.Fatalf("%s changed the switch", tc.name)
		}
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("a refused request wrote the file: %v", err)
	}

	w := post(h, "mac-work", "op", `{"allow":true}`)
	if w.Code != http.StatusOK || strings.TrimSpace(w.Body.String()) != `{"machine_id":"mac-work","allow_on_battery":true,"changed":true}` {
		t.Fatalf("on: %d %s", w.Code, w.Body.String())
	}
	if w := post(h, "mac-work", "op", `{"allow":true}`); !strings.Contains(w.Body.String(), `"changed":false`) {
		t.Fatalf("a repeat was reported as a change: %s", w.Body.String())
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var persisted batterySpawnFile
	if err := json.Unmarshal(raw, &persisted); err != nil || len(persisted.AllowOnBattery) != 1 || persisted.AllowOnBattery[0] != "mac-work" {
		t.Fatalf("persisted %s: %v", raw, err)
	}
	restarted, err := NewHubServer(config)
	if err != nil {
		t.Fatal(err)
	}
	if !restarted.batterySpawnAllowedLocked("mac-work") {
		t.Fatal("the switch did not survive a restart")
	}

	if w := post(restarted, "mac-work", "op", `{"allow":false}`); strings.TrimSpace(w.Body.String()) != `{"machine_id":"mac-work","allow_on_battery":false,"changed":true}` {
		t.Fatalf("off: %s", w.Body.String())
	}
	again, err := NewHubServer(config)
	if err != nil {
		t.Fatal(err)
	}
	if again.batterySpawnAllowedLocked("mac-work") {
		t.Fatal("a switch turned off came back after a restart")
	}
}

// A corrupt switch file refuses the hub start rather than reading as all off.
func TestBatterySpawnSwitchFileInvalidRefusesStart_t7278(t *testing.T) {
	for name, contents := range map[string]string{
		"not json":    `{"allow_on_battery":`,
		"unknown key": `{"allow_on_battery":["mac-work"],"floor":10}`,
		"bad machine": `{"allow_on_battery":["BAD NAME"]}`,
		"operator id": `{"allow_on_battery":["operator"]}`,
		"oversized":   `{"allow_on_battery":["` + strings.Repeat("a", batterySpawnMaxBytes) + `"]}`,
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "battery-spawn.json")
			if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
			if _, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "op"}, BatterySpawnPath: path}); err == nil {
				t.Fatal("the hub started on an invalid switch file")
			}
		})
	}
}

// The switch applies at once: turning it on wakes a spawn parked for no
// eligible host without a node reconnect, and turning it off or repeating the
// same value does not.
func TestBatterySpawnSwitchOnReplacesParkedSpawn_t7278(t *testing.T) {
	h := asyncSpawnHub(t)
	clock := expiryClock(h, expiryNow())
	h.spawnRand = func() float64 { return 0.5 }
	task := claimParkRequest(t, h, 70, *clock)
	if !parkNow(t, h, task, spawnParkNoEligibleHost) {
		t.Fatal("park was not stored")
	}
	id := task.Request.RequestID
	if !parkedTask(t, h, id).NextCheck.After(*clock) {
		t.Fatal("a fresh park is already due")
	}
	post := func(body string) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/nodes/machine-a/battery-spawn", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+t14OperatorToken)
		w := httptest.NewRecorder()
		h.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
	post(`{"allow":false}`)
	h.wakeParkedSpawns(t.Context(), true)
	if !parkedTask(t, h, id).NextCheck.After(*clock) {
		t.Fatal("a switch left off woke the park")
	}
	post(`{"allow":true}`)
	h.wakeParkedSpawns(t.Context(), true)
	if got := parkedTask(t, h, id).NextCheck; got.After(*clock) {
		t.Fatalf("turning the switch on left the park at %v", got)
	}
}

// The views: GET /v1/nodes (Nodes) and the per-host load value of GET /v1/state
// carry the laptop flag, the power source, its report time, the switch and the
// refusal placement applies. A node that never reported is unknown and omits
// its report time.
func TestBatterySpawnSwitchShowsPowerOnNodesAndLoad_t7278(t *testing.T) {
	path := filepath.Join(t.TempDir(), "placement.json")
	if err := os.WriteFile(path, []byte(`{"local_machine":"mac-work","spill_targets":["desktop"],"max_active_jobs":5,"laptops":["mac-work"]}`), 0600); err != nil {
		t.Fatal(err)
	}
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "op", "mac-work": "node", "desktop": "node2"}, PlacementPolicyPath: path})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	hub.connect("mac-work", "test", "fixture", &hubAgent{}, true)
	hub.connect("desktop", "test", "fixture", &hubAgent{}, true)
	mac := hub.nodes["mac-work"]
	mac.connectedSince = now.Add(-time.Hour)
	mac.powerSource, mac.powerAt = powerSourceBattery, now.Add(-10*time.Second)

	load := func(t *testing.T) FleetStateLoad {
		t.Helper()
		hub.publishFleetLoad(t.Context(), now)
		message, ok := fsLatest(hub, "mac-work", fleetStateKindLoad, "")
		if !ok || message.Load == nil {
			t.Fatal("no load value published for mac-work")
		}
		return *message.Load
	}
	got := load(t)
	if !got.Laptop || got.PowerSource != powerSourceBattery || got.PowerRefusal != "on_battery" || got.AllowOnBattery || got.PowerReportedAt == nil {
		t.Fatalf("switch off: %+v", got)
	}

	hub.batterySpawn = map[string]bool{"mac-work": true}
	got = load(t)
	if got.PowerRefusal != "" || !got.AllowOnBattery || got.PowerSource != powerSourceBattery {
		t.Fatalf("switch on: %+v", got)
	}

	nodes := map[string]HubNode{}
	for _, node := range hub.Nodes() {
		nodes[node.MachineID] = node
	}
	if n := nodes["mac-work"]; !n.Laptop || n.PowerSource != powerSourceBattery || n.PowerRefusal != "" || !n.AllowOnBattery || n.PowerReportedAt == nil {
		t.Fatalf("nodes mac-work: %+v", n)
	}
	desktop := nodes["desktop"]
	if desktop.Laptop || desktop.PowerSource != powerSourceUnknown || desktop.PowerRefusal != "" || desktop.PowerReportedAt != nil {
		t.Fatalf("nodes desktop: %+v", desktop)
	}
	raw, err := json.Marshal(desktop)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if _, has := fields["power_reported_at"]; has {
		t.Fatalf("a node that never reported carries power_reported_at: %s", raw)
	}
	for _, key := range []string{"laptop", "power_source", "allow_on_battery", "power_refusal"} {
		if _, has := fields[key]; !has {
			t.Fatalf("nodes entry lacks %s: %s", key, raw)
		}
	}
}

// A switch file the loader would refuse is never written: a change that would
// exceed batterySpawnMaxBytes is refused with 409 and nothing is stored, so the
// hub restarts from the file it has. Without the bound, the POST that passes the
// limit is persisted and the next NewHubServer fails.
func TestBatterySpawnSwitchFileStaysLoadable_t7278(t *testing.T) {
	path := filepath.Join(t.TempDir(), "battery-spawn.json")
	config := HubServerConfig{Tokens: map[string]string{"operator": "op"}, BatterySpawnPath: path}
	h, err := NewHubServer(config)
	if err != nil {
		t.Fatal(err)
	}
	accepted := 0
	refused := ""
	for i := range 200 {
		machine := fmt.Sprintf("m%062d", i) // 63 characters: the longest id the pattern allows
		req := httptest.NewRequest(http.MethodPost, "/v1/nodes/"+machine+"/battery-spawn", strings.NewReader(`{"allow":true}`))
		req.Header.Set("Authorization", "Bearer op")
		w := httptest.NewRecorder()
		h.Handler().ServeHTTP(w, req)
		if w.Code == http.StatusConflict {
			refused = machine
			break
		}
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", machine, w.Code, w.Body.String())
		}
		accepted++
	}
	if refused == "" || accepted == 0 {
		t.Fatalf("the limit was never reached: accepted=%d refused=%q", accepted, refused)
	}
	if h.batterySpawnAllowedLocked(refused) {
		t.Fatal("a refused switch was stored")
	}
	restarted, err := NewHubServer(config)
	if err != nil {
		t.Fatalf("the hub would not restart from its own switch file: %v", err)
	}
	if len(restarted.batterySpawn) != accepted {
		t.Fatalf("restarted with %d switches, accepted %d", len(restarted.batterySpawn), accepted)
	}
}

// An off switch is not stored: the file and the map list only machines that are on.
func TestBatterySpawnSwitchOffIsNotKept_t7278(t *testing.T) {
	path := filepath.Join(t.TempDir(), "battery-spawn.json")
	h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "op"}, BatterySpawnPath: path})
	if err != nil {
		t.Fatal(err)
	}
	for _, body := range []string{`{"allow":true}`, `{"allow":false}`} {
		req := httptest.NewRequest(http.MethodPost, "/v1/nodes/mac-work/battery-spawn", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer op")
		w := httptest.NewRecorder()
		h.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", body, w.Code, w.Body.String())
		}
	}
	if _, kept := h.batterySpawn["mac-work"]; kept {
		t.Fatal("an off switch is kept in memory")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), "mac-work") {
		t.Fatalf("an off switch is in the file: %s", raw)
	}
}

// power_reported_at moves on every heartbeat that carries host_signals, so it is
// not a change in the load value; the power source and the refusal are.
func TestFleetStateLoadBodyIgnoresPowerReportTime_t7278(t *testing.T) {
	at := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	load := func(reported time.Time, source, refusal string) FleetStateMessage {
		return FleetStateMessage{Host: "mac-work", Kind: fleetStateKindLoad, Load: &FleetStateLoad{PowerSource: source, PowerRefusal: refusal, PowerReportedAt: powerReportedAt(reported)}}
	}
	if fleetStateBody(load(at, "battery", "on_battery")) != fleetStateBody(load(at.Add(10*time.Second), "battery", "on_battery")) {
		t.Fatal("a later report time changed the load body")
	}
	if fleetStateBody(load(at, "battery", "on_battery")) == fleetStateBody(load(at, "ac", "")) {
		t.Fatal("a power source change did not change the load body")
	}
	if fleetStateBody(load(at, "battery", "on_battery")) == fleetStateBody(load(at, "battery", "")) {
		t.Fatal("a refusal change did not change the load body")
	}
}
