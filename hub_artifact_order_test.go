package panewire

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

func artifactHostsConfig(t *testing.T, contents string) string {
	t.Helper()
	file := filepath.Join(t.TempDir(), "hosts.toml")
	t.Setenv("FLEET_HOSTS_CONFIG", file)
	writeArtifactHostsConfig(t, file, contents)
	return file
}

func writeArtifactHostsConfig(t *testing.T, file, contents string) {
	t.Helper()
	if err := os.WriteFile(file, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func sendArtifactHeartbeat(t *testing.T, conn *websocket.Conn, client *HubClient) {
	t.Helper()
	if err := wsjson.Write(t.Context(), conn, map[string]any{
		"type": "event", "kind": "heartbeat",
		"payload": hubHeartbeatPayload{Status: "alive", Checks: map[string]HubCheckStatus{}, HostSignals: &HubHostSignals{Artifacts: client.artifactReports()}},
	}); err != nil {
		t.Fatal(err)
	}
}

func TestArtifactI5HubOrdersCapableNodeOnce(t *testing.T) {
	artifactHostsConfig(t, "")
	f := newArtifactFixture(t)
	now := time.Now()
	f.client.now = func() time.Time { return now }
	f.write(f.origin, "release", "first")
	head := f.commit("first")
	f.client.probeArtifacts(t.Context())
	if reports := f.client.artifactReports(); len(reports) != 1 || reports[0].RemoteHead != head || reports[0].InstalledHead != f.previous {
		t.Fatalf("first probe: %+v", reports)
	}
	f.write(f.origin, "release", "second")
	next := f.commit("second")
	now = now.Add(9 * time.Minute)
	f.client.probeArtifacts(t.Context())
	if got := f.client.artifactReports()[0].RemoteHead; got != head {
		t.Fatalf("early probe got %s", got)
	}
	now = now.Add(time.Minute)
	f.client.probeArtifacts(t.Context())
	if got := f.client.artifactReports()[0].RemoteHead; got != next {
		t.Fatalf("next probe got %s", got)
	}
	h, server := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	conn := t14Node(t, h, server, false)
	sendArtifactHeartbeat(t, conn, f.client)
	eventually(t, time.Second, "incapable node heartbeat", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return len(h.nodes["machine-a"].artifactReports) == 0
	})
	h.orderArtifacts()
	h.mu.Lock()
	if len(h.artifactOrders) != 0 {
		h.mu.Unlock()
		t.Fatal("ordered an incapable node")
	}
	h.mu.Unlock()

	if err := wsjson.Write(t.Context(), conn, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": f.client.helloCapabilities([]string{"spawn_v2"})}); err != nil {
		t.Fatal(err)
	}
	sendArtifactHeartbeat(t, conn, f.client)
	command := nodeCommandRead(t, conn)
	var ordered artifactInstallArgs
	if string(command["op"]) != `"artifact.install"` || json.Unmarshal(command["args"], &ordered) != nil || ordered != (artifactInstallArgs{Artifact: "rstack", Head: next}) {
		t.Fatalf("command: %v", command)
	}
	a := f.client.artifacts["rstack"]
	a.mu.Lock()
	busy := f.install(next)
	a.mu.Unlock()
	if busy.State != "refused:busy" {
		t.Fatalf("in-flight install: %+v", busy)
	}
	got := f.install(next)
	if got.State != "installed" {
		t.Fatalf("install: %+v", got)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": got})
	eventually(t, time.Second, "completed order", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		order := h.artifactOrders[hubArtifactOrderKey{"machine-a", "rstack"}]
		return order.head == next && !order.inFlight
	})
	sendArtifactHeartbeat(t, conn, f.client)
	eventually(t, time.Second, "installed head visible", func() bool {
		return h.Nodes()[0].Artifacts["rstack"] == next
	})
	h.orderArtifacts()
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.nodeCommands) > 0 || h.artifactOrders[hubArtifactOrderKey{"machine-a", "rstack"}].inFlight {
		t.Fatal("duplicated order")
	}
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", RemoteHead: head}})
	third := strings.Repeat("3", 40)
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", RemoteHead: third}})
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", RemoteHead: head}})
	if h.artifactTargets["rstack"].head != third {
		t.Fatal("a previously seen remote head became the target again")
	}
}

func TestArtifactI6Hold(t *testing.T) {
	config := artifactHostsConfig(t, "[artifacts.rstack]\nhold = true\n")
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "new")
	head := f.commit("release")
	f.client.probeArtifacts(t.Context())
	h, server := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	conn := t14Node(t, h, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": []string{artifactInstallCapability}}); err != nil {
		t.Fatal(err)
	}
	sendArtifactHeartbeat(t, conn, f.client)
	eventually(t, time.Second, "reports under hold", func() bool {
		return h.Nodes()[0].Artifacts["rstack"] == f.previous
	})
	h.orderArtifacts()
	h.mu.Lock()
	if len(h.artifactOrders) != 0 {
		h.mu.Unlock()
		t.Fatal("ordered while held")
	}
	h.mu.Unlock()
	writeArtifactHostsConfig(t, config, "[artifacts.rstack]\nhold = false\n")
	h.orderArtifacts()
	command := nodeCommandRead(t, conn)
	if !strings.Contains(string(command["args"]), head) {
		t.Fatalf("order after release: %v", command)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": f.install(head)})
}

func TestArtifactI7RolloutOncePerHead(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "new")
	got := f.install(f.commit("release"))
	if got.State != "installed" {
		t.Fatalf("install: %+v", got)
	}
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design", "beta-design", "operator-desk")
	var notices []hubJobEventPayload
	h.artifactNotify = func(event hubJobEventPayload) bool {
		notices = append(notices, event)
		return true
	}
	for _, machine := range []string{"machine-a", "machine-b"} {
		h.mu.Lock()
		h.observeArtifactsLocked(&hubNodeRecord{machineID: machine}, []artifactReport{got})
		h.mu.Unlock()
		h.deliverArtifactRollouts()
	}
	if len(notices) != 2 {
		t.Fatalf("expected two design lanes, got %+v", notices)
	}
	for i, lane := range []string{"alpha-design", "beta-design"} {
		event := notices[i]
		if event.EventID != "rstack-rollout-"+utf8PrefixWithin(got.InstalledHead, 7)+"-"+lane || event.OwnerLane != lane || event.NotifyType != "order" || event.Text != got.Notice {
			t.Fatalf("notice for %s: %+v", lane, event)
		}
	}
}

func TestArtifactI5DoesNotOrderThroughOperatorCommand(t *testing.T) {
	h, server := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	status, _, _ := t14HTTP(t, "POST", nodeCommandURL(server, "machine-a"), t14OperatorToken, map[string]any{
		"op": nodeCommandArtifactInstall, "args": artifactInstallArgs{"rstack", strings.Repeat("a", 40)},
	})
	if status != 400 {
		t.Fatalf("status: %d", status)
	}
}

func TestArtifactStatusView(t *testing.T) {
	f := newArtifactFixture(t)
	f.client.probeArtifacts(t.Context())
	var out strings.Builder
	renderHubStatus(&out, []HubNode{{MachineID: "machine-a", Artifacts: artifactInstalledHeads(f.client.artifactReports())}})
	if !strings.Contains(out.String(), `"rstack":"`+f.previous+`"`) {
		t.Fatal(out.String())
	}
}

func TestArtifactOrderRetriesAfterLostConnection(t *testing.T) {
	artifactHostsConfig(t, "")
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "new")
	head := f.commit("new")
	f.client.probeArtifacts(t.Context())
	h, server := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	connect := func() *websocket.Conn {
		conn := t14Node(t, h, server, false)
		if err := wsjson.Write(t.Context(), conn, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": []string{artifactInstallCapability}}); err != nil {
			t.Fatal(err)
		}
		sendArtifactHeartbeat(t, conn, f.client)
		return conn
	}
	conn := connect()
	nodeCommandRead(t, conn)
	_ = conn.CloseNow()
	eventually(t, time.Second, "settle lost command", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return !h.artifactOrders[hubArtifactOrderKey{"machine-a", "rstack"}].inFlight && h.nodes["machine-a"].agent == nil
	})
	conn = connect()
	command := nodeCommandRead(t, conn)
	if !strings.Contains(string(command["args"]), head) {
		t.Fatalf("retry: %v", command)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": f.install(head)})
}

func TestArtifactOrderRetriesUnsupportedConfigAfterCorrection(t *testing.T) {
	artifactHostsConfig(t, "")
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "target")
	head := f.commit("target")
	f.client.probeArtifacts(t.Context())
	saved := f.clone + "-fixture"
	if err := os.Rename(f.clone, saved); err != nil {
		t.Fatal(err)
	}
	h, server := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	conn := t14Node(t, h, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": []string{artifactInstallCapability}}); err != nil {
		t.Fatal(err)
	}
	sendArtifactHeartbeat(t, conn, f.client)
	command := nodeCommandRead(t, conn)
	refusal := f.install(head)
	if refusal.State != "refused:unsupported_config" {
		t.Fatalf("unsupported config report: %+v", refusal)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": refusal})
	key := hubArtifactOrderKey{"machine-a", "rstack"}
	eventually(t, time.Second, "hub processed refusal", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		reports := h.nodes[key.machine].artifactReports
		return len(reports) == 1 && reports[0].State == "refused:unsupported_config" && !h.artifactOrders[key].inFlight
	})

	if err := os.Rename(saved, f.clone); err != nil {
		t.Fatal(err)
	}
	sendArtifactHeartbeat(t, conn, f.client)
	command = nodeCommandRead(t, conn)
	var retry artifactInstallArgs
	if err := json.Unmarshal(command["args"], &retry); err != nil || retry != (artifactInstallArgs{Artifact: "rstack", Head: head}) {
		t.Fatalf("retry order: %v (%v)", command, err)
	}
	result := f.install(head)
	if result.State != "installed" || result.InstalledHead != head {
		t.Fatalf("corrected configuration did not install: %+v", result)
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": result})
	eventually(t, time.Second, "retry completed on the hub", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		order := h.artifactOrders[key]
		return order.head == head && !order.inFlight && h.nodes[key.machine].artifactReports[0].InstalledHead == head
	})
}

func TestArtifactCompletedRolloutDoesNotBackfillNewLane(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "new")
	report := f.install(f.commit("new"))
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	var lanes []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		lanes = append(lanes, event.OwnerLane)
		return true
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{report})
	h.mu.Unlock()
	h.deliverArtifactRollouts()
	h.reportRelayPath = r20LanesFile(t, `{"lanes":{"alpha-design":{"machine":"machine-b","pane":"w1:p1"},"beta-design":{"machine":"machine-b","pane":"w1:p2"}}}`)
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{report})
	h.mu.Unlock()
	h.deliverArtifactRollouts()
	if strings.Join(lanes, ",") != "alpha-design" {
		t.Fatalf("delivered to %v", lanes)
	}
}

func TestArtifactStatusShowsFailedRollback(t *testing.T) {
	f := newArtifactFixture(t)
	f.write(f.origin, "install.sh", "exit 5\n")
	head := f.commit("bad installer")
	f.client.artifacts["rstack"].spec.PostInstall = "sh install.sh; exit 5"
	report := f.install(head)
	h, _ := t14Hub(t)
	t.Cleanup(func() { h.Close() })
	h.nodes["machine-a"] = &hubNodeRecord{machineID: "machine-a", artifactReports: []artifactReport{report}}
	var out strings.Builder
	renderHubStatus(&out, h.Nodes())
	if !strings.Contains(out.String(), `"state":"rolled_back"`) || !strings.Contains(out.String(), `"rollback_rc":5`) {
		t.Fatal(out.String())
	}
}

func TestArtifactRolloutOwedUntilReceiversArrive(t *testing.T) {
	for _, tc := range []struct {
		name  string
		delay time.Duration
		want  string
	}{
		{"within", 23 * time.Hour, "alpha-design"},
		{"expired", 24*time.Hour + time.Second, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := spawnNotifyHubLanes(t, "")
			now := h.now().UTC()
			h.now = func() time.Time { return now }
			var lanes []string
			h.artifactNotify = func(event hubJobEventPayload) bool {
				lanes = append(lanes, event.OwnerLane)
				return true
			}
			h.mu.Lock()
			h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", State: "installed", InstalledHead: strings.Repeat("a", 40), At: now}})
			h.mu.Unlock()
			h.deliverArtifactRollouts()
			now = now.Add(tc.delay)
			h.reportRelayPath = r20LanesFile(t, `{"lanes":{"alpha-design":{"machine":"machine-b","pane":"w1:p1"}}}`)
			h.deliverArtifactRollouts()
			h.deliverArtifactRollouts()
			if got := strings.Join(lanes, ","); got != tc.want {
				t.Fatalf("delivered to %q, want %q", got, tc.want)
			}
		})
	}
}

func TestArtifactRolloutIncludesLaneRegisteredDuringDelivery(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	var lanes []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		lanes = append(lanes, event.OwnerLane)
		if event.OwnerLane == "alpha-design" {
			h.reportRelayPath = r20LanesFile(t, `{"lanes":{"alpha-design":{"machine":"machine-b","pane":"w1:p1"},"beta-design":{"machine":"machine-b","pane":"w1:p2"}}}`)
		}
		return true
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", State: "installed", InstalledHead: strings.Repeat("a", 40), At: h.now().UTC()}})
	h.mu.Unlock()
	h.deliverArtifactRollouts()
	h.deliverArtifactRollouts()
	if got := strings.Join(lanes, ","); got != "alpha-design,beta-design" {
		t.Fatalf("delivered to %q, want alpha-design,beta-design", got)
	}
}

func TestArtifactRolloutSuppressesOlderHead(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	now := h.now().UTC()
	newer, older := strings.Repeat("b", 40), strings.Repeat("a", 40)
	middle := strings.Repeat("c", 40)
	var ids []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		ids = append(ids, event.EventID)
		return true
	}
	observe := func(report artifactReport) {
		h.mu.Lock()
		h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{report})
		h.mu.Unlock()
	}
	observe(artifactReport{Artifact: "rstack", RemoteHead: older})
	observe(artifactReport{Artifact: "rstack", RemoteHead: middle})
	observe(artifactReport{Artifact: "rstack", RemoteHead: newer})
	observe(artifactReport{Artifact: "rstack", State: "installed", InstalledHead: newer, Previous: middle, At: now.Add(-time.Minute)})
	h.deliverArtifactRollouts()
	// An older order can finish late on a different node.
	observe(artifactReport{Artifact: "rstack", State: "installed", InstalledHead: older, At: now})
	h.deliverArtifactRollouts()
	if got := strings.Join(ids, ","); got != "rstack-rollout-bbbbbbb-alpha-design" {
		t.Fatalf("delivered %q, want only the newer head", got)
	}
}

func TestArtifactOrderRejectsMalformedNetworkResults(t *testing.T) {
	artifactHostsConfig(t, "")
	f := newArtifactFixture(t)
	f.write(f.origin, "release", "new")
	head := f.commit("new")
	f.client.probeArtifacts(t.Context())
	h, _, _ := spawnNotifyHubLanes(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	conn := t14Node(t, h, server, false)
	if err := wsjson.Write(t.Context(), conn, map[string]any{"type": "hello", "machine_id": "machine-a", "version": "test", "accepting": false, "capabilities": []string{artifactInstallCapability}}); err != nil {
		t.Fatal(err)
	}
	sendArtifactHeartbeat(t, conn, f.client)
	command := nodeCommandRead(t, conn)
	valid := artifactReport{Artifact: "rstack", InstalledHead: head, Previous: f.previous, State: "installed", Notice: "valid notice", At: h.now().UTC()}
	var id string
	if err := json.Unmarshal(command["request_id"], &id); err != nil {
		t.Fatal(err)
	}
	before := h.UnknownMessageCount()
	for i, mutate := range []func(*artifactReport){
		func(r *artifactReport) { r.Artifact = "another-artifact" },
		func(r *artifactReport) { r.InstalledHead = strings.Repeat("z", 40) },
		func(r *artifactReport) { r.State = "unknown" },
		func(r *artifactReport) { r.InstalledHead = strings.Repeat("d", 40) },
	} {
		report := valid
		mutate(&report)
		nodeCommandReplyTo(t, conn, command, map[string]any{"result": report})
		counted := waitUntil(time.Second, func() bool { return h.UnknownMessageCount() == before+uint64(i+1) })
		h.mu.Lock()
		order := h.artifactOrders[hubArtifactOrderKey{"machine-a", "rstack"}]
		reports := h.nodes["machine-a"].artifactReports
		unchanged := len(reports) == 1 && reports[0].InstalledHead == f.previous && h.nodeCommands[id] != nil && order.inFlight && len(h.artifactRollouts) == 0
		h.mu.Unlock()
		if !counted || !unchanged {
			t.Fatalf("invalid result %d changed command or artifact state (refused=%v, unchanged=%v)", i, counted, unchanged)
		}
	}
	nodeCommandReplyTo(t, conn, command, map[string]any{"result": valid})
	eventually(t, time.Second, "valid response updates installed head", func() bool {
		h.mu.Lock()
		defer h.mu.Unlock()
		return h.nodes["machine-a"].artifactReports[0].InstalledHead == head && len(h.artifactRollouts) == 1
	})
}

func TestArtifactRolloutDefersUnorderedRecoveredHead(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	now := h.now().UTC()
	var ids []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		ids = append(ids, event.EventID)
		return true
	}
	observe := func(state, previous, head, remote string) {
		h.mu.Lock()
		h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack",
			Previous: strings.Repeat(previous, 40), InstalledHead: strings.Repeat(head, 40),
			RemoteHead: strings.Repeat(remote, 40), State: state, At: now}})
		h.mu.Unlock()
	}
	observe("installed", "b", "c", "c")
	h.deliverArtifactRollouts()
	now = now.Add(time.Minute)
	observe("recovered", "0", "a", "")
	h.deliverArtifactRollouts()
	if got := strings.Join(ids, ","); got != "rstack-rollout-ccccccc-alpha-design" {
		t.Fatalf("late recovered ancestor was sent: %s", got)
	}
}

func TestArtifactRolloutUsesInstallAncestryDespiteCachedProbe(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	now := h.now().UTC()
	var ids []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		ids = append(ids, event.EventID)
		return true
	}
	observe := func(state, previous, head, remote string) {
		h.mu.Lock()
		h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack",
			Previous: strings.Repeat(previous, 40), InstalledHead: strings.Repeat(head, 40),
			RemoteHead: strings.Repeat(remote, 40), State: state, At: now}})
		h.mu.Unlock()
	}
	observe("ready", "", "", "c")
	observe("installed", "0", "a", "a")
	h.deliverArtifactRollouts()
	now = now.Add(time.Minute)
	observe("installed", "b", "c", "c")
	h.deliverArtifactRollouts()
	// An older installation can give the hub the missing A to B link later.
	observe("installed", "a", "b", "")
	h.deliverArtifactRollouts()
	h.deliverArtifactRollouts()
	if got := strings.Join(ids, ","); !strings.HasSuffix(got, "rstack-rollout-ccccccc-alpha-design") {
		t.Fatalf("descendant never sent: %s", got)
	}
}

func TestArtifactRolloutEnrollsLaneBeforeExpiry(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	now := h.now().UTC()
	h.now = func() time.Time { return now }
	var lanes []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		lanes = append(lanes, event.OwnerLane)
		return true
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", State: "installed", InstalledHead: strings.Repeat("a", 40), At: now}})
	h.mu.Unlock()
	h.deliverArtifactRollouts()
	// Make the handler record the registration while a delivery pass owns the worker slot.
	h.artifactPassMu.Lock()
	now = now.Add(24*time.Hour - time.Second)
	status, _, response := t14HTTP(t, "PUT", server.URL+"/v1/lanes/alpha-design", t14OperatorToken,
		hubLaneWriteRequest{Machine: "machine-b", Pane: "w1:p1"})
	h.artifactPassMu.Unlock()
	if status != 201 {
		t.Fatalf("register: %d %s", status, response)
	}
	now = now.Add(2 * time.Second)
	h.deliverArtifactRollouts()
	h.deliverArtifactRollouts()
	if got := strings.Join(lanes, ","); got != "alpha-design" {
		t.Fatalf("enrolled lane got %q", got)
	}
}

func TestArtifactRolloutAcrossSkippedInstalls(t *testing.T) {
	for _, tc := range []struct {
		name            string
		secondStartsAtB bool
	}{
		{"skipped_by_installing_node", false},
		{"intermediate_install_unreported", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newArtifactFixture(t)
			f.write(f.origin, "install.sh", "exit 0\n")
			a := f.commit("A")
			makeSecondClone := func() string {
				dir := t.TempDir()
				clone := filepath.Join(dir, "second")
				f.git(dir, "clone", f.origin, clone)
				return clone
			}
			var clone string
			if !tc.secondStartsAtB {
				clone = makeSecondClone()
			}
			f.write(f.origin, "release", "B")
			b := f.commit("B")
			if tc.secondStartsAtB {
				clone = makeSecondClone()
			}
			first := b
			if tc.secondStartsAtB {
				first = a
				// Order A from the first checkout while its origin still advertises A.
				f.git(f.origin, "reset", "--hard", a)
			}
			if r := f.install(first); r.State != "installed" {
				t.Fatalf("initial rollout: %+v", r)
			}
			if tc.secondStartsAtB {
				f.git(f.origin, "reset", "--hard", b)
			}
			f.write(f.origin, "release", "C")
			c := f.commit("C")
			h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
			var ids []string
			h.artifactNotify = func(event hubJobEventPayload) bool {
				ids = append(ids, event.EventID)
				return true
			}
			observe := func(client *HubClient) {
				raw, err := json.Marshal(client.artifactReports())
				if err != nil {
					t.Fatal(err)
				}
				h.mu.Lock()
				h.observeArtifactsLocked(&hubNodeRecord{}, decodeArtifactReports(raw))
				h.mu.Unlock()
				h.deliverArtifactRollouts()
			}
			observe(f.client)
			artifactTestStateDir(t)
			second := &HubClient{now: time.Now}
			spec := f.client.artifacts["rstack"].spec
			spec.Dir = clone
			second.initArtifacts(map[string]fleet.ArtifactInstall{"rstack": spec})
			if r := second.installArtifact(t.Context(), artifactInstallArgs{Artifact: "rstack", Head: c}); r.State != "installed" {
				t.Fatalf("skipping install: %+v", r)
			}
			observe(second)
			want := []string{"rstack-rollout-" + utf8PrefixWithin(first, 7) + "-alpha-design", "rstack-rollout-" + utf8PrefixWithin(c, 7) + "-alpha-design"}
			if strings.Join(ids, ",") != strings.Join(want, ",") {
				t.Fatalf("skipped history suppressed valid release: got %v, want %v", ids, want)
			}
		})
	}
}

func TestArtifactRolloutSettlementWaitsForPublishedRegistration(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	now := h.now().UTC()
	requested, published, resume := make(chan struct{}), make(chan struct{}), make(chan struct{})
	finished := make(chan struct{})
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	h.lanesWriteOps.rename = func(from, to string) error {
		if err := os.Rename(from, to); err != nil {
			return err
		}
		close(published)
		<-resume
		return nil
	}
	var armed atomic.Bool
	var clocks atomic.Int32
	h.now = func() time.Time {
		// The second check after alpha was notified is after the final route
		// snapshot. Publish beta before allowing settlement to proceed.
		if armed.Load() && clocks.Add(1) == 2 {
			close(requested)
			select {
			case <-published:
			case <-t.Context().Done():
			}
		}
		return now
	}
	var lanes []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		lanes = append(lanes, event.OwnerLane)
		if event.OwnerLane == "alpha-design" {
			armed.Store(true)
		}
		return true
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", State: "installed", InstalledHead: strings.Repeat("a", 40), At: now}})
	h.mu.Unlock()
	go func() {
		h.artifactPassMu.Lock()
		h.deliverArtifactRollouts()
		h.artifactPassMu.Unlock()
		close(finished)
	}()
	select {
	case <-requested:
	case <-time.After(3 * time.Second):
		t.Fatal("delivery did not reach settlement")
	}
	response := t14HTTPAsync(t, "PUT", server.URL+"/v1/lanes/beta-design", t14OperatorToken, hubLaneWriteRequest{Machine: "machine-b", Pane: "w1:p2"})
	select {
	case <-published:
	case <-time.After(3 * time.Second):
		t.Fatal("PUT did not publish the route")
	}
	// Prove that settlement cannot finish while publication still owns
	// the lanes lock. On the reviewed head it finishes in this window.
	_ = waitUntil(200*time.Millisecond, func() bool {
		select {
		case <-finished:
			return true
		default:
			return false
		}
	})
	close(resume)
	if result := t14Result(t, response); result.status != 201 {
		t.Fatalf("register beta: %d %s", result.status, result.body)
	}
	select {
	case <-finished:
	case <-time.After(3 * time.Second):
		t.Fatal("settlement did not finish")
	}
	h.artifactPassMu.Lock()
	h.deliverArtifactRollouts()
	h.artifactPassMu.Unlock()
	if got := strings.Join(lanes, ","); got != "alpha-design,beta-design" {
		t.Fatalf("published lane missed its notice: %q", got)
	}
}

func TestArtifactPreExpiryRegistrationRetriesFailedDelivery(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	now := h.now().UTC()
	h.now = func() time.Time { return now }
	attempts := 0
	h.artifactNotify = func(event hubJobEventPayload) bool {
		attempts++
		return attempts == 2 && event.OwnerLane == "alpha-design"
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{Artifact: "rstack", State: "installed", InstalledHead: strings.Repeat("a", 40), At: now}})
	h.mu.Unlock()
	h.artifactPassMu.Lock()
	now = now.Add(24*time.Hour - time.Second)
	status, _, response := t14HTTP(t, "PUT", server.URL+"/v1/lanes/alpha-design", t14OperatorToken,
		hubLaneWriteRequest{Machine: "machine-b", Pane: "w1:p1"})
	h.artifactPassMu.Unlock()
	if status != 201 {
		t.Fatalf("register: %d %s", status, response)
	}
	now = now.Add(2 * time.Second)
	h.deliverArtifactRollouts()
	h.deliverArtifactRollouts()
	h.deliverArtifactRollouts()
	if attempts != 2 {
		t.Fatalf("pre-expiry registration got %d delivery attempts, want 2", attempts)
	}
}

func TestArtifactEnrollmentWithoutDeliveryPolicy(t *testing.T) {
	h := &HubServer{inbox: &hubInbox{}}
	h.enrollArtifactLane("alpha-design", time.Now())
}

func TestArtifactRolloutRetentionUsesHubObservationClock(t *testing.T) {
	for _, tc := range []struct {
		name    string
		offset  time.Duration
		advance time.Duration
		want    bool
	}{
		{"ahead", 2 * time.Hour, 24*time.Hour + time.Second, false},
		{"behind", -2 * time.Hour, 23 * time.Hour, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, _, _ := spawnNotifyHubLanes(t, "")
			hubNow := h.now().UTC()
			h.now = func() time.Time { return hubNow }
			var lanes []string
			h.artifactNotify = func(event hubJobEventPayload) bool {
				lanes = append(lanes, event.OwnerLane)
				return true
			}
			h.mu.Lock()
			h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{
				Artifact:      "rstack",
				State:         "installed",
				InstalledHead: strings.Repeat("a", 40),
				At:            hubNow.Add(tc.offset),
			}})
			h.mu.Unlock()
			h.mu.Lock()
			admitted := len(h.artifactRollouts) == 1
			h.mu.Unlock()
			if !admitted {
				t.Fatal("report within retention by r.At was not admitted")
			}
			hubNow = hubNow.Add(tc.advance)
			h.reportRelayPath = r20LanesFile(t, `{"lanes":{"alpha-design":{"machine":"machine-b","pane":"w1:p1"}}}`)
			h.deliverArtifactRollouts()
			h.deliverArtifactRollouts()
			if got := len(lanes) != 0; got != tc.want {
				t.Fatalf("delivered=%v, want %v (lanes %v)", got, tc.want, lanes)
			}
		})
	}
}

func TestArtifactDeliverPassPrunesExpiredSeenAndParents(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "")
	hubNow := h.now().UTC()
	h.now = func() time.Time { return hubNow }
	head, parent := strings.Repeat("a", 40), strings.Repeat("b", 40)
	report := artifactReport{
		Artifact:      "rstack",
		State:         "installed",
		InstalledHead: head,
		Previous:      parent,
		At:            hubNow.Add(-25 * time.Hour),
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{report})
	h.mu.Unlock()
	key := hubArtifactRolloutKey{"rstack", head}
	h.mu.Lock()
	_, seen := h.artifactRolloutSeen[key]
	hasParent := h.artifactParents[key][parent]
	pending := len(h.artifactRollouts)
	h.mu.Unlock()
	if !seen || !hasParent || pending != 0 {
		t.Fatalf("before prune: seen=%v parent=%v rollouts=%d", seen, hasParent, pending)
	}
	hubNow = hubNow.Add(2*artifactRolloutRetention + time.Second)
	h.deliverArtifactRollouts()
	h.mu.Lock()
	seenCount, parentCount := len(h.artifactRolloutSeen), len(h.artifactParents)
	h.mu.Unlock()
	if seenCount != 0 || parentCount != 0 {
		t.Fatalf("after prune: seen=%d parents=%d", seenCount, parentCount)
	}
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{report})
	h.mu.Unlock()
	h.mu.Lock()
	rollouts := len(h.artifactRollouts)
	h.mu.Unlock()
	if rollouts != 0 {
		t.Fatalf("old head was re-admitted: %d rollouts", rollouts)
	}
}

func TestArtifactDeliverPassKeepsPendingSeenAndParents(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "")
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	hubNow := h.now().UTC()
	h.now = func() time.Time { return hubNow }
	h.artifactNotify = func(event hubJobEventPayload) bool { return false }
	head, parent := strings.Repeat("a", 40), strings.Repeat("b", 40)
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{
		Artifact:      "rstack",
		State:         "installed",
		InstalledHead: head,
		Previous:      parent,
		At:            hubNow,
	}})
	h.mu.Unlock()
	h.artifactPassMu.Lock()
	hubNow = hubNow.Add(time.Hour)
	status, _, response := t14HTTP(t, "PUT", server.URL+"/v1/lanes/alpha-design", t14OperatorToken,
		hubLaneWriteRequest{Machine: "machine-b", Pane: "w1:p1"})
	h.artifactPassMu.Unlock()
	if status != 201 {
		t.Fatalf("register: %d %s", status, response)
	}
	hubNow = hubNow.Add(2*artifactRolloutRetention + time.Second)
	h.deliverArtifactRollouts()
	key := hubArtifactRolloutKey{"rstack", head}
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, pending := h.artifactRollouts[key]; !pending {
		t.Fatal("pending rollout was settled")
	}
	if _, seen := h.artifactRolloutSeen[key]; !seen {
		t.Fatal("pending rollout seen entry was pruned")
	}
	if !h.artifactParents[key][parent] {
		t.Fatal("pending rollout parent entry was pruned")
	}
}

func TestArtifactDeliverSettlementDoesNotBlockOnLanesLock(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "alpha-design")
	var lanes []string
	h.artifactNotify = func(event hubJobEventPayload) bool {
		lanes = append(lanes, event.OwnerLane)
		return true
	}
	hubNow := h.now().UTC()
	h.now = func() time.Time { return hubNow }
	head := strings.Repeat("a", 40)
	lock, err := os.OpenFile(h.reportRelayPath+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = lock.Close()
		t.Fatal(err)
	}
	released := false
	release := func() {
		if released {
			return
		}
		released = true
		_ = syscall.Flock(int(lock.Fd()), syscall.LOCK_UN)
		_ = lock.Close()
	}
	defer release()
	h.mu.Lock()
	h.observeArtifactsLocked(&hubNodeRecord{}, []artifactReport{{
		Artifact:      "rstack",
		State:         "installed",
		InstalledHead: head,
		At:            hubNow,
	}})
	h.mu.Unlock()
	done := make(chan struct{})
	go func() {
		h.deliverArtifactRollouts()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(750 * time.Millisecond):
		release()
		t.Fatal("deliverArtifactRollouts blocked on a held lanes lock")
	}
	key := hubArtifactRolloutKey{"rstack", head}
	h.mu.Lock()
	pending := h.artifactRollouts[key] != nil
	h.mu.Unlock()
	if !pending {
		release()
		t.Fatal("rollout settled while the lanes lock was held")
	}
	if len(lanes) != 1 {
		release()
		t.Fatalf("delivered %v, want one attempt", lanes)
	}
	release()
	h.deliverArtifactRollouts()
	h.mu.Lock()
	pending = h.artifactRollouts[key] != nil
	h.mu.Unlock()
	if pending {
		t.Fatal("rollout stayed pending after the lanes lock was released")
	}
	if len(lanes) != 1 {
		t.Fatalf("delivered %v after retry, want no duplicate", lanes)
	}
}
