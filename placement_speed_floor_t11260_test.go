package panewire

import (
	"encoding/json"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// hk 11260: a CPU speed limit ratio under 1 scales a host's power; only a ratio
// under score.speed_floor throttles the host.

func speedFloorHub(t *testing.T, promURL string, policy PlacementPolicy) *HubServer {
	t.Helper()
	data, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "placement.json")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": r6OperatorToken, "host-a": r6NodeAToken, "host-b": r6NodeBToken}, PlacementPolicyPath: path, PrometheusURL: promURL})
	if err != nil {
		t.Fatal(err)
	}
	return hub
}

// speedFloorHost places one power-35 host with one claim inside the spawn
// bridge. An empty ratio means the host exports no speed limit reading.
func speedFloorHost(t *testing.T, ratio string, score *PlacementScoreConfig) (PlacementCandidate, bool) {
	t.Helper()
	thermal := map[string]string{}
	if ratio != "" {
		thermal["host-a"] = ratio
	}
	busy := map[string]string{"host-a": "0.4"}
	prom := newCountFixtureProm(t, map[string]map[string]string{
		placementCPUBusyQuery: busy, placementCPUBusy1mQuery: busy, placementMemAvailableQuery: {"host-a": "0.9"},
		placementThermalQuery: thermal,
	})
	policy := PlacementPolicy{LocalMachine: "host-a", MaxActiveJobs: 5, Power: map[string]float64{"host-a": 35}, Score: score}
	hub := speedFloorHub(t, prom.server.URL, policy)
	hub.connect("host-a", "test", "fixture", &hubAgent{}, true)
	now := time.Now().UTC()
	hub.observeActiveJobs("host-a", []HubActiveJob{{JobID: "claimed", AgentLabel: "agent", Epoch: 1, StartedAt: now.Add(-time.Minute).Format(time.RFC3339)}}, now)
	got := hub.placement(t.Context(), "worker", "repo")
	c, ok := t607Candidate(got, "host-a")
	if !ok || got.Source != "prometheus" || c.Signals == nil || c.Signals.BridgedJobs != 1 {
		t.Fatalf("fixture: %+v", got)
	}
	return c, placementUsable(c, policy, got.Source)
}

// wantSpeedFloorCandidate checks the throttle verdict and that the score can be
// recomputed from the published fields.
func wantSpeedFloorCandidate(t *testing.T, c PlacementCandidate, usable bool, power float64, throttled bool) {
	t.Helper()
	if c.Throttled != throttled || usable == throttled || strings.Contains(c.Reason, "throttled") != throttled {
		t.Fatalf("throttled=%t usable=%t reason=%q, want throttled=%t", c.Throttled, usable, c.Reason, throttled)
	}
	if math.Abs(c.Signals.Power-power) > 1e-9 {
		t.Fatalf("signals.power=%v, want %v", c.Signals.Power, power)
	}
	// free is (1-.4) busy times 1/(1+1/8) for the one job.
	const free = 0.6 / 1.125
	want := c.Signals.Free*c.Signals.Power - float64(c.Signals.BridgedJobs)*placementDefaultBridgeCost*100/c.Signals.Power
	if throttled {
		want -= 100
	}
	if math.Abs(c.Signals.Free-free) > 1e-9 || math.Abs(c.Score-want) > 1e-9 {
		t.Fatalf("free=%v score=%v, want %v and %v", c.Signals.Free, c.Score, free, want)
	}
}

func TestPlacementSpeedLimitScalesPowerAtOrOverTheFloor(t *testing.T) {
	for _, tc := range []struct {
		ratio     string
		power     float64
		throttled bool
	}{
		{"", 35, false},
		{"1", 35, false},
		{"1.2", 35, false},
		{"0.97", 33.95, false},
		{"0.7", 24.5, false},
		{"0.5", 17.5, false},
		{"0.49", 35, true},
		{"0.2", 35, true},
		{"0", 35, true},
	} {
		t.Run("ratio="+tc.ratio, func(t *testing.T) {
			c, usable := speedFloorHost(t, tc.ratio, nil)
			wantSpeedFloorCandidate(t, c, usable, tc.power, tc.throttled)
		})
	}
}

func TestPlacementSpeedFloorSetting(t *testing.T) {
	for _, tc := range []struct {
		name, ratio  string
		floor, power float64
		throttled    bool
	}{
		// 1 is the earlier rule: any limit refuses, and nothing is scaled.
		{"floor 1 refuses any limit", "0.97", 1, 35, true},
		{"floor 1 keeps a full-speed host", "1", 1, 35, false},
		{"floor 0 refuses nothing", "0.2", 0, 7, false},
		// A power of 0 would score as the default 100.
		{"floor 0 does not scale to zero", "0", 0, 35, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, usable := speedFloorHost(t, tc.ratio, &PlacementScoreConfig{SpeedFloor: new(tc.floor)})
			wantSpeedFloorCandidate(t, c, usable, tc.power, tc.throttled)
		})
	}
	policy := func(score string) (PlacementPolicy, error) {
		return ParsePlacementPolicy([]byte(`{"local_machine":"host-a","max_active_jobs":5,"score":` + score + `}`))
	}
	for _, bad := range []string{"-0.1", "1.1"} {
		if _, err := policy(`{"speed_floor":` + bad + `}`); err == nil {
			t.Fatalf("speed_floor %s accepted", bad)
		}
	}
	absent, err := policy(`{}`)
	if err != nil || absent.scoreK().speedFloor != 0.5 {
		t.Fatalf("absent speed_floor: %v %v, want 0.5", absent.scoreK().speedFloor, err)
	}
}

// A limited host with far more free capacity than a saturated one takes the
// decision. Under speed_floor 1, the earlier rule, the saturated host kept it.
func TestPlacementSpeedLimitedHostIsDecidedOverASaturatedOne(t *testing.T) {
	for _, tc := range []struct {
		name         string
		score        *PlacementScoreConfig
		want, reason string
	}{
		{"default floor", nil, "host-b", "below_free_floor"},
		{"floor 1", &PlacementScoreConfig{SpeedFloor: new(1.0)}, "host-a", "all_loaded"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			busy := map[string]string{"host-a": "0.97", "host-b": "0.70"}
			prom := newCountFixtureProm(t, map[string]map[string]string{
				placementCPUBusyQuery: busy, placementCPUBusy1mQuery: busy,
				placementMemAvailableQuery: {"host-a": "0.9", "host-b": "0.9"},
				placementThermalQuery:      {"host-b": "0.7"},
			})
			policy := PlacementPolicy{LocalMachine: "host-a", SpillTargets: []string{"host-b"}, MaxActiveJobs: 5, Power: map[string]float64{"host-a": 100, "host-b": 35}, Score: tc.score}
			hub := speedFloorHub(t, prom.server.URL, policy)
			hub.connect("host-a", "test", "fixture", &hubAgent{}, true)
			hub.connect("host-b", "test", "fixture", &hubAgent{}, true)
			got := hub.placement(t.Context(), "worker", "repo")
			a, _ := t607Candidate(got, "host-a")
			b, _ := t607Candidate(got, "host-b")
			if math.Abs(a.Signals.Free-0.03) > 1e-9 || math.Abs(b.Signals.Free-0.30) > 1e-9 {
				t.Fatalf("fixture free: %v %v", a.Signals.Free, b.Signals.Free)
			}
			if got.Decision != tc.want || got.Reason != tc.reason {
				t.Fatalf("decision=%s reason=%q, want %s %q", got.Decision, got.Reason, tc.want, tc.reason)
			}
		})
	}
}

// With Prometheus down no ratio is known, so nothing is scaled or throttled.
func TestPlacementSpeedLimitHubOnlyIsUnscaled(t *testing.T) {
	prom := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer prom.Close()
	policy := PlacementPolicy{LocalMachine: "host-a", MaxActiveJobs: 5, Power: map[string]float64{"host-a": 35}}
	hub := speedFloorHub(t, prom.URL, policy)
	hub.connect("host-a", "test", "fixture", &hubAgent{}, true)
	got := hub.placement(t.Context(), "worker", "repo")
	c, ok := t607Candidate(got, "host-a")
	if !ok || got.Source != "hub-only" || got.Decision != "host-a" {
		t.Fatalf("fixture: %+v", got)
	}
	if c.Throttled || !placementUsable(c, policy, got.Source) || c.Signals.Power != 35 || c.Score != 35 || c.Reason != "memory_unknown" {
		t.Fatalf("hub-only candidate=%+v signals=%+v", c, c.Signals)
	}
}

// The record's receiver rejects unknown fields, so scaling a host adds none to
// what the hub publishes about it.
func TestPlacementSpeedLimitAddsNoCandidateFields(t *testing.T) {
	keys := func(ratio string) (candidate, signals []string) {
		c, _ := speedFloorHost(t, ratio, nil)
		decode := func(v any) []string {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			var object map[string]json.RawMessage
			if err := json.Unmarshal(raw, &object); err != nil {
				t.Fatal(err)
			}
			return slices.Sorted(maps.Keys(object))
		}
		return decode(c), decode(c.Signals)
	}
	fullCandidate, fullSignals := keys("1")
	scaledCandidate, scaledSignals := keys("0.7")
	if !slices.Equal(fullCandidate, scaledCandidate) || !slices.Equal(fullSignals, scaledSignals) {
		t.Fatalf("scaled keys %v %v, full-speed keys %v %v", scaledCandidate, scaledSignals, fullCandidate, fullSignals)
	}
}
