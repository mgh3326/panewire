package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
)

// The swap capacity beside the used swap (hk 10941, docs/r22-memory-admission.md).
// The node reads it in the same call as swap_used_mb and sends it only to a hub
// that lists hubFeatureHostMemorySwapTotal; the hub accepts it, refuses the
// values the contract rules out, and shows it wherever it shows swap_used_mb.

func swapTotalBare(memory *HubHostMemory) *HubClient {
	return &HubClient{
		assignedJobs: map[string]uint64{}, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{},
		hostLoadCollector:   func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, errors.New("unavailable") },
		hostMemoryCollector: func(context.Context) (*HubHostMemory, error) { return memory, nil },
	}
}

func swapTotalPeer(accepts bool) *hubClientConnection {
	peer := &hubClientConnection{}
	peer.acceptsHostMemorySwapTotal.Store(accepts)
	return peer
}

// optionalFloatText names a *float64 for a failure message: "absent" or its value.
func optionalFloatText(value *float64) string {
	if value == nil {
		return "absent"
	}
	return fmt.Sprint(*value)
}

func sameOptionalMemoryFloat(got, want *float64) bool {
	if got == nil || want == nil {
		return got == want
	}
	return sameMemoryFloat(got, *want)
}

// Linux: the total comes from the same /proc/meminfo read as the used swap.
// Darwin: from the same vm.swapusage line. An unreadable total is absent, never
// zero, and the used swap is reported as it was before the field existed.
func TestSwapTotalIsReadWithSwapUsedAndAbsentWhenUnreadable(t *testing.T) {
	capture := string(readMemoryFixture(t, "memory/linux-aarch64-proc.txt"))
	linux, ok := parseLinuxHostMemory(capture, "")
	if !ok || !sameMemoryFloat(linux.SwapTotalMB, 524272.0/1024) || !sameMemoryFloat(linux.SwapUsedMB, (524272.0-189536.0)/1024.0) {
		t.Fatalf("aarch64 capture total/used=%+v ok=%t", linux, ok)
	}
	for name, tc := range map[string]struct {
		meminfo   string
		wantTotal *float64
		wantUsed  *float64
	}{
		"no swap":              {"MemTotal: 1000 kB\nMemAvailable: 850 kB\nSwapTotal: 0 kB\nSwapFree: 0 kB\n", memoryFloat(0), memoryFloat(0)},
		"total unreadable":     {"MemTotal: 1000 kB\nMemAvailable: 850 kB\nSwapTotal: x kB\nSwapFree: 0 kB\n", nil, nil},
		"total line missing":   {"MemTotal: 1000 kB\nMemAvailable: 850 kB\n", nil, nil},
		"free without total":   {"MemTotal: 1000 kB\nMemAvailable: 850 kB\nSwapFree: 0 kB\n", nil, nil},
		"free above the total": {"MemTotal: 1000 kB\nMemAvailable: 850 kB\nSwapTotal: 1024 kB\nSwapFree: 2048 kB\n", memoryFloat(1), nil},
	} {
		got, ok := parseLinuxHostMemory(tc.meminfo, "")
		if !ok {
			t.Fatalf("%s: parse rejected the capture", name)
		}
		if !sameOptionalMemoryFloat(got.SwapTotalMB, tc.wantTotal) || !sameOptionalMemoryFloat(got.SwapUsedMB, tc.wantUsed) {
			t.Fatalf("%s: total=%s used=%s, want total=%s used=%s", name, optionalFloatText(got.SwapTotalMB), optionalFloatText(got.SwapUsedMB), optionalFloatText(tc.wantTotal), optionalFloatText(tc.wantUsed))
		}
	}

	pressure := readMemoryFixture(t, "memory/macos-memory_pressure.txt")
	darwin := func(swap string, swapErr error) *HubHostMemory {
		t.Helper()
		memory, err := collectDarwinHostMemory(t.Context(), func(_ context.Context, argv ...string) ([]byte, error) {
			switch strings.Join(argv, " ") {
			case "memory_pressure":
				return pressure, nil
			case "sysctl -n vm.swapusage":
				return []byte(swap), swapErr
			default:
				return nil, errors.New("fixture unavailable")
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		return memory
	}
	macFixture := string(readMemoryFixture(t, "memory/macos-sysctl.txt"))
	if got := darwin(macFixture, nil); !sameMemoryFloat(got.SwapTotalMB, 0) || !sameMemoryFloat(got.SwapUsedMB, 0) || !got.valid() {
		t.Fatalf("macOS no-swap fixture total=%s used=%s", optionalFloatText(got.SwapTotalMB), optionalFloatText(got.SwapUsedMB))
	}
	if got := darwin("total = 2.00G  used = 0.50G  free = 1.50G  (encrypted)\n", nil); !sameMemoryFloat(got.SwapTotalMB, 2048) || !sameMemoryFloat(got.SwapUsedMB, 512) {
		t.Fatalf("macOS 2G total=%s used=%s", optionalFloatText(got.SwapTotalMB), optionalFloatText(got.SwapUsedMB))
	}
	if got := darwin("", errors.New("sysctl failed")); got.SwapTotalMB != nil || got.SwapUsedMB != nil {
		t.Fatalf("unreadable macOS swap reported total=%s used=%s", optionalFloatText(got.SwapTotalMB), optionalFloatText(got.SwapUsedMB))
	}
	// A total below the used amount is a broken reading. The total is dropped, so
	// the node never sends a heartbeat the hub must refuse; the used swap stays.
	if got := darwin("total = 1.00G  used = 2.00G  free = 0.00M  (encrypted)\n", nil); got.SwapTotalMB != nil || !sameMemoryFloat(got.SwapUsedMB, 2048) {
		t.Fatalf("a total below used was reported: total=%s used=%s", optionalFloatText(got.SwapTotalMB), optionalFloatText(got.SwapUsedMB))
	}
}

func TestSwapTotalNodeSendsOnlyToAHubThatListsTheFeature(t *testing.T) {
	client := swapTotalBare(&HubHostMemory{FreePct: memoryFloat(50), SwapUsedMB: memoryFloat(512), SwapTotalMB: memoryFloat(2048), Source: "proc_meminfo"})
	for _, peer := range []*hubClientConnection{nil, swapTotalPeer(false)} {
		client.signalsPeer.Store(peer)
		payload := client.heartbeatEvent(t.Context()).Payload
		if strings.Contains(string(payload), "swap_total_mb") {
			t.Fatalf("sent to a hub that does not list the feature: %s", payload)
		}
		if !strings.Contains(string(payload), `"swap_used_mb":512`) {
			t.Fatalf("swap_used_mb dropped along with the total: %s", payload)
		}
	}
	client.signalsPeer.Store(swapTotalPeer(true))
	if payload := client.heartbeatEvent(t.Context()).Payload; !strings.Contains(string(payload), `"swap_total_mb":2048`) {
		t.Fatalf("not sent to a hub that lists the feature: %s", payload)
	}
	if !slices.Contains(hubFeaturesFrame().Features, hubFeatureHostMemorySwapTotal) {
		t.Fatalf("hub.features=%v lacks %s", hubFeaturesFrame().Features, hubFeatureHostMemorySwapTotal)
	}
}

func accepted(payload []byte) bool {
	_, ok := decodeHubHeartbeatPayload(payload)
	return ok
}

// swapTotalHeartbeat is a host_memory heartbeat with the given extra member
// appended inside the object ("" for none).
func swapTotalHeartbeat(extra string) []byte {
	return []byte(`{"status":"alive","host_memory":{"free_pct":50,"compressed_mb":null,"swap_used_mb":512,"psi_some_avg10":null,"source":"proc_meminfo"` + extra + `}}`)
}

func TestSwapTotalHubAcceptsAbsentAndRefusesBadValues(t *testing.T) {
	absent, ok := decodeHubHeartbeatPayload(swapTotalHeartbeat(""))
	if !ok || absent.HostMemory == nil || absent.HostMemory.SwapTotalMB != nil {
		t.Fatalf("absent swap_total_mb refused or invented: %+v ok=%t", absent.HostMemory, ok)
	}
	for name, payload := range map[string][]byte{
		"total equal to used": swapTotalHeartbeat(`,"swap_total_mb":512`),
		"total above used":    swapTotalHeartbeat(`,"swap_total_mb":2048`),
		"no swap at all":      []byte(`{"status":"alive","host_memory":{"free_pct":50,"swap_used_mb":0,"source":"proc_meminfo","swap_total_mb":0}}`),
	} {
		heartbeat, ok := decodeHubHeartbeatPayload(payload)
		if !ok || heartbeat.HostMemory == nil {
			t.Fatalf("%s refused: %s", name, payload)
		}
		roundTrip, err := json.Marshal(heartbeat)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := decodeHubHeartbeatPayload(roundTrip); !ok {
			t.Fatalf("%s did not round-trip: %s", name, roundTrip)
		}
	}
	if got, ok := decodeHubHeartbeatPayload(swapTotalHeartbeat(`,"swap_total_mb":2048`)); !ok || !sameMemoryFloat(got.HostMemory.SwapTotalMB, 2048) {
		t.Fatalf("total of 2048 not kept: %+v ok=%t", got.HostMemory, ok)
	}

	for name, extra := range map[string]string{
		"negative":        `,"swap_total_mb":-1`,
		"a string":        `,"swap_total_mb":"2048"`,
		"null":            `,"swap_total_mb":null`,
		"below swap used": `,"swap_total_mb":256`,
		"a boolean":       `,"swap_total_mb":true`,
		"an object":       `,"swap_total_mb":{}`,
	} {
		if payload := swapTotalHeartbeat(extra); accepted(payload) {
			t.Fatalf("%s was accepted: %s", name, payload)
		}
	}
	if (HubHostMemory{SwapTotalMB: memoryFloat(math.Inf(1)), Source: "proc_meminfo"}).valid() {
		t.Fatal("an infinite total was accepted")
	}

	base := HubHostMemory{SwapUsedMB: memoryFloat(512), Source: "proc_meminfo"}
	withTotal := cloneHubHostMemory(&base)
	withTotal.SwapTotalMB = memoryFloat(2048)
	if equalHubHostMemory(&base, withTotal) || !sameMemoryFloat(cloneHubHostMemory(withTotal).SwapTotalMB, 2048) {
		t.Fatal("the total is not kept by clone or compared by equal")
	}
}

// A node that reports the total shows it under memory in GET /v1/nodes; a node
// that does not omits the key rather than sending null.
func TestSwapTotalShownByNodesOnlyWhenReported(t *testing.T) {
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "memory-operator-token", "host-a": "memory-node-token-host-a"}})
	if err != nil {
		t.Fatal(err)
	}
	agent := &hubAgent{}
	hub.connect("host-a", "fixture", "fixture", agent, true)
	nodes := func() string {
		t.Helper()
		request := httptest.NewRequest(http.MethodGet, "/v1/nodes", nil)
		request.Header.Set(hubAuthorizationHeader, "Bearer memory-operator-token")
		response := httptest.NewRecorder()
		hub.Handler().ServeHTTP(response, request)
		if response.Code != http.StatusOK {
			t.Fatalf("nodes status=%d", response.Code)
		}
		return response.Body.String()
	}
	beat := func(extra string) {
		t.Helper()
		payload := []byte(`{"type":"event","kind":"heartbeat","payload":` + string(swapTotalHeartbeat(extra)) + `}`)
		hub.handleAgentMessage("host-a", "fixture", agent, payload)
	}
	beat(`,"swap_total_mb":2048`)
	if body := nodes(); !strings.Contains(body, `"swap_total_mb":2048`) {
		t.Fatalf("nodes omitted a reported total: %s", body)
	}
	beat("")
	if body := nodes(); strings.Contains(body, "swap_total_mb") || !strings.Contains(body, `"swap_used_mb":512`) {
		t.Fatalf("nodes showed a total that was not reported: %s", body)
	}
}

// The total is for display only: the same placement input with and without it
// gives the same decision and the same candidate scores.
func TestSwapTotalLeavesPlacementDecisionAndScoreUnchanged(t *testing.T) {
	hub := memoryPlacementHub(t, "host-a", "host-b")
	policy := memoryPlacementPolicy("host-a", "host-b")
	base := &HubHostMemory{FreePct: memoryFloat(50), SwapUsedMB: memoryFloat(1800), SwapInPerS: memoryFloat(0), Pressure: memoryFloat(.1), Source: "proc_meminfo"}
	withTotal := cloneHubHostMemory(base)
	withTotal.SwapTotalMB = memoryFloat(2048)
	var results [2]PlacementResult
	for i, memory := range []*HubHostMemory{base, withTotal} {
		hub.nodes["host-a"].hostMemory = memory
		results[i] = hub.makePlacement(policy, placementMetrics{}, "hub-only", time.Now())
	}
	if results[0].Decision != results[1].Decision || len(results[0].Candidates) != len(results[1].Candidates) {
		t.Fatalf("decision changed with the total: %+v vs %+v", results[0], results[1])
	}
	for i := range results[0].Candidates {
		left, right := results[0].Candidates[i], results[1].Candidates[i]
		if left.Machine != right.Machine || left.Score != right.Score || left.Reason != right.Reason || left.Connected != right.Connected {
			t.Fatalf("candidate changed with the total: %+v vs %+v", left, right)
		}
	}
}
