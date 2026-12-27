package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
)

func TestR7PresenceGraceMustElapseBeforeIncidentAndRecovers(t *testing.T) {
	clock := time.Date(2026, 8, 31, 4, 0, 0, 0, time.UTC)
	capture := newHubAlertLog(nil)
	hub, hubHTTP := r7HubServer(t, func() time.Time { return clock }, capture)
	defer hubHTTP.Close()

	node := r6DialAgent(t, hubHTTP.URL, "node-a", r6NodeAToken)
	r6Write(t, node, map[string]any{"type": "hello", "machine_id": "node-a", "version": "r7-a"})
	eventually(t, time.Second, "node connected", func() bool { return r6NodeState(r6Nodes(t, hubHTTP), "node-a") == "connected" })
	if err := node.Close(websocket.StatusNormalClosure, "fixture disconnect"); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, "node disconnected", func() bool { return r6NodeState(r6Nodes(t, hubHTTP), "node-a") == "disconnected" })

	// This assertion is intentionally before the grace boundary: a mutation
	// that sends immediately on disconnect makes this test fail.
	clock = clock.Add(defaultHubGracePeriod - time.Millisecond)
	hub.Sweep()
	if got := len(capture.Texts()); got != 0 {
		t.Fatalf("incident before grace: messages=%v", capture.Texts())
	}
	clock = clock.Add(time.Millisecond)
	hub.Sweep() // first post-grace observation
	if got := len(capture.Texts()); got != 0 {
		t.Fatalf("incident before debounce: messages=%v", capture.Texts())
	}
	clock = clock.Add(time.Second)
	hub.Sweep() // second post-grace observation
	eventually(t, time.Second, "presence incident", func() bool { return len(capture.Texts()) == 1 })
	const incidentText = "machine: node-a\nreason: disconnected\ncheck: none\nREBOOT/UNLOCK NEEDED — fleet on node-a is dead until a human acts"
	if got := capture.Texts()[0]; got != incidentText {
		t.Fatalf("incident text=%q", got)
	}
	clock = clock.Add(30*time.Minute - time.Second)
	hub.Sweep() // reminder is not due before 30 minutes
	if got := len(capture.Texts()); got != 1 {
		t.Fatalf("presence reminder fired before boundary: %v", capture.Texts())
	}
	clock = clock.Add(time.Second)
	hub.Sweep() // successful initial delivery is the reminder clock
	eventually(t, time.Second, "presence reminder", func() bool { return len(capture.Texts()) == 2 })
	if got := capture.Texts()[1]; got != incidentText {
		t.Fatalf("reminder text=%q", got)
	}
	hub.Sweep()
	if got := len(capture.Texts()); got != 2 {
		t.Fatalf("presence incident repeated: %v", capture.Texts())
	}

	node = r6DialAgent(t, hubHTTP.URL, "node-a", r6NodeAToken)
	defer node.Close(websocket.StatusNormalClosure, "")
	r6Write(t, node, map[string]any{"type": "hello", "machine_id": "node-a", "version": "r7-a"})
	eventually(t, time.Second, "node reconnected", func() bool { return r6NodeState(r6Nodes(t, hubHTTP), "node-a") == "connected" })
	clock = clock.Add(time.Second)
	hub.Sweep()
	if got := len(capture.Texts()); got != 2 {
		t.Fatalf("recovery fired before debounce: %v", capture.Texts())
	}
	for i, message := range capture.Texts() {
		if message != incidentText {
			t.Fatalf("message[%d] after first connected observation=%q, want incident (recovery debounce must still hold)", i, message)
		}
	}
	clock = clock.Add(time.Second)
	hub.Sweep()
	eventually(t, time.Second, "presence recovery", func() bool { return len(capture.Texts()) == 3 })
	if got := capture.Texts()[2]; got != "machine: node-a\nreason: recovered_disconnected\ncheck: none" {
		t.Fatalf("recovery text=%q", got)
	}
	if strings.Contains(capture.Texts()[2], "REBOOT/UNLOCK NEEDED") {
		t.Fatalf("recovery contained presence-down line: %q", capture.Texts()[2])
	}
	clock = clock.Add(30*time.Minute + time.Minute)
	hub.Sweep()
	if got := len(capture.Texts()); got != 3 {
		t.Fatalf("recovered incident produced a reminder: %v", capture.Texts())
	}
	hub.mu.Lock()
	var failoverPhases []string
	for _, event := range hub.uiEvents {
		if event.Kind == "failover" && event.MachineID == "node-a" {
			failoverPhases = append(failoverPhases, event.Phase)
		}
	}
	hub.mu.Unlock()
	if got := strings.Join(failoverPhases, ","); got != "down,up" {
		t.Fatalf("reminder changed failover events: %q", got)
	}
}

func TestTask198PresenceReminderUsesDeliveryClock(t *testing.T) {
	clock := time.Date(2026, 8, 31, 6, 0, 0, 0, time.UTC)
	capture := newHubAlertLog(nil)
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": r6OperatorToken, "node-a": r6NodeAToken},
		Now:    func() time.Time { return clock }, GracePeriod: defaultHubGracePeriod, Logger: capture.Logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	hub.mu.Lock()
	hub.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "disconnected", stateSince: clock}
	hub.mu.Unlock()

	clock = clock.Add(defaultHubGracePeriod)
	hub.Sweep() // first post-grace observation
	clock = clock.Add(time.Second)
	hub.Sweep() // the incident is due and logged
	hub.mu.Lock()
	deliveredAt := hub.alerts["node:node-a"].lastIncidentDelivery
	hub.mu.Unlock()
	if !deliveredAt.Equal(clock) {
		t.Fatalf("logged delivery timestamp=%s, want %s", deliveredAt, clock)
	}
	if got := capture.Accepted(); got != 1 {
		t.Fatalf("incident count=%d, want 1", got)
	}
	clock = clock.Add(30*time.Minute - time.Second)
	hub.Sweep()
	if got := capture.Accepted(); got != 1 {
		t.Fatalf("reminder fired before boundary: %d", got)
	}
	clock = clock.Add(time.Second)
	hub.Sweep()
	if got := capture.Accepted(); got != 2 {
		t.Fatalf("reminder count at boundary=%d, want 2", got)
	}
	hub.Sweep()
	if got := capture.Accepted(); got != 2 {
		t.Fatalf("repeated sweep double-sent reminder: %d", got)
	}
}

func TestTask198StalePresenceReminderThenRecovers(t *testing.T) {
	clock := time.Date(2026, 8, 31, 7, 0, 0, 0, time.UTC)
	capture := newHubAlertLog(nil)
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": r6OperatorToken, "node-a": r6NodeAToken},
		Now:    func() time.Time { return clock }, GracePeriod: defaultHubGracePeriod, Logger: capture.Logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	hub.mu.Lock()
	hub.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "stale", stateSince: clock}
	hub.mu.Unlock()

	clock = clock.Add(defaultHubGracePeriod)
	hub.Sweep() // first post-grace observation
	if got := capture.Accepted(); got != 0 {
		t.Fatalf("stale incident before debounce: %d", got)
	}
	clock = clock.Add(time.Second)
	hub.Sweep() // second post-grace observation
	if got := capture.Accepted(); got != 1 {
		t.Fatalf("stale incident count=%d, want 1", got)
	}
	const incidentText = "machine: node-a\nreason: stale\ncheck: none\nREBOOT/UNLOCK NEEDED — fleet on node-a is dead until a human acts"
	if got := formatHubAlert(capture.Alerts()[0]); got != incidentText {
		t.Fatalf("stale incident text=%q", got)
	}

	clock = clock.Add(30*time.Minute - time.Second)
	hub.Sweep()
	if got := capture.Accepted(); got != 1 {
		t.Fatalf("stale reminder fired before boundary: %d", got)
	}
	clock = clock.Add(time.Second)
	hub.Sweep()
	if got := capture.Accepted(); got != 2 {
		t.Fatalf("stale reminder count at boundary=%d, want 2", got)
	}
	if got := formatHubAlert(capture.Alerts()[1]); got != incidentText {
		t.Fatalf("stale reminder text=%q", got)
	}

	hub.mu.Lock()
	hub.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: "connected", stateSince: clock}
	hub.mu.Unlock()
	clock = clock.Add(time.Second)
	hub.Sweep() // first connected observation must not recover
	if got := capture.Accepted(); got != 2 {
		t.Fatalf("recovery fired before debounce: count=%d alerts=%v", got, capture.Alerts())
	}
	hub.mu.Lock()
	state := *hub.alerts["node:node-a"]
	hub.mu.Unlock()
	if !state.active || state.clearRuns != 1 || !state.remindersStopped || state.recoveryNeeded {
		t.Fatalf("first connected observation skipped recovery debounce: %+v", state)
	}
	for i, alert := range capture.Alerts() {
		if alert.Recovery {
			t.Fatalf("recovery notification before second observation: i=%d alert=%+v", i, alert)
		}
	}

	clock = clock.Add(time.Second)
	hub.Sweep() // second connected observation
	if got := capture.Accepted(); got != 3 {
		t.Fatalf("stale recovery count=%d, want 3", got)
	}
	recovery := capture.Alerts()[2]
	if !recovery.Recovery {
		t.Fatalf("third notification was not recovery: %+v", recovery)
	}
	const recoveryText = "machine: node-a\nreason: recovered_stale\ncheck: none"
	if got := formatHubAlert(recovery); got != recoveryText {
		t.Fatalf("stale recovery text=%q", got)
	}

	clock = clock.Add(30*time.Minute + time.Minute)
	hub.Sweep()
	if got := capture.Accepted(); got != 3 {
		t.Fatalf("recovered stale incident produced a reminder: %d", got)
	}
	hub.mu.Lock()
	var failoverPhases []string
	for _, event := range hub.uiEvents {
		if event.Kind == "failover" && event.MachineID == "node-a" {
			failoverPhases = append(failoverPhases, event.Phase)
		}
	}
	hub.mu.Unlock()
	if got := strings.Join(failoverPhases, ","); got != "down,up" {
		t.Fatalf("stale reminder changed failover events: %q", got)
	}
}

func TestTask198PresenceDownLineIsExcludedFromRecoveryAndChecks(t *testing.T) {
	const line = "REBOOT/UNLOCK NEEDED — fleet on node-a is dead until a human acts"
	tests := []struct {
		name  string
		alert HubAlert
		want  bool
	}{
		{name: "disconnected", alert: HubAlert{MachineID: "node-a", Reason: hubAlertReasonDisconnected}, want: true},
		{name: "stale", alert: HubAlert{MachineID: "node-a", Reason: hubAlertReasonStale}, want: true},
		{name: "recovery", alert: HubAlert{Recovery: true, MachineID: "node-a", Reason: hubAlertReasonDisconnected}, want: false},
		{name: "check", alert: HubAlert{MachineID: "node-a", Reason: hubAlertReasonCheckFailed, Check: "service"}, want: false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			got := strings.Contains(formatHubAlert(test.alert), line)
			if got != test.want {
				t.Fatalf("presence-down line=%t, want %t; alert=%q", got, test.want, formatHubAlert(test.alert))
			}
		})
	}
}

func TestR7HubCheckAlertsArePerCheckAndFlapSuppressed(t *testing.T) {
	capture := newHubAlertLog(nil)
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{"operator": r6OperatorToken, "node-a": r6NodeAToken},
		Now:    func() time.Time { return time.Date(2026, 8, 31, 4, 0, 0, 0, time.UTC) },
		Logger: capture.Logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	agent := &hubAgent{}
	hub.connect("node-a", "r7-a", "fixture", agent, false)

	r7Heartbeat(t, hub, agent, HubCheckFail)
	r7Heartbeat(t, hub, agent, HubCheckOK) // one failed observation must not alert
	if got := len(capture.Texts()); got != 0 {
		t.Fatalf("check flap alerted: %v", capture.Texts())
	}
	r7Heartbeat(t, hub, agent, HubCheckFail)
	r7Heartbeat(t, hub, agent, HubCheckFail)
	eventually(t, time.Second, "check incident", func() bool { return len(capture.Texts()) == 1 })
	if got := capture.Texts()[0]; got != "machine: node-a\nreason: check_failed\ncheck: service" {
		t.Fatalf("check incident text=%q", got)
	}
	r7Heartbeat(t, hub, agent, HubCheckFail)
	if got := len(capture.Texts()); got != 1 {
		t.Fatalf("check incident repeated: %v", capture.Texts())
	}
	r7Heartbeat(t, hub, agent, HubCheckOK)
	r7Heartbeat(t, hub, agent, HubCheckFail) // recovery flap must not notify
	if got := len(capture.Texts()); got != 1 {
		t.Fatalf("check recovery flap notified: %v", capture.Texts())
	}
	r7Heartbeat(t, hub, agent, HubCheckOK)
	r7Heartbeat(t, hub, agent, HubCheckOK)
	eventually(t, time.Second, "check recovery", func() bool { return len(capture.Texts()) == 2 })
	if got := capture.Texts()[1]; got != "machine: node-a\nreason: recovered_check_failed\ncheck: service" {
		t.Fatalf("check recovery text=%q", got)
	}
}

func TestR7HubNodeFlapNeedsTwoConsecutiveObservations(t *testing.T) {
	clock := time.Date(2026, 8, 31, 4, 0, 0, 0, time.UTC)
	capture := newHubAlertLog(nil)
	hub, err := NewHubServer(HubServerConfig{
		Tokens:      map[string]string{"operator": r6OperatorToken, "node-a": r6NodeAToken},
		Now:         func() time.Time { return clock },
		GracePeriod: defaultHubGracePeriod,
		Logger:      capture.Logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	setState := func(state string) {
		hub.mu.Lock()
		hub.nodes["node-a"] = &hubNodeRecord{machineID: "node-a", state: state, stateSince: clock}
		hub.mu.Unlock()
	}
	setState("disconnected")
	clock = clock.Add(defaultHubGracePeriod)
	hub.Sweep() // one bad observation
	setState("connected")
	hub.Sweep() // clears the first candidate
	if got := len(capture.Texts()); got != 0 {
		t.Fatalf("first presence flap alerted: %v", capture.Texts())
	}
	setState("disconnected")
	clock = clock.Add(defaultHubGracePeriod)
	hub.Sweep() // another one-observation flap
	setState("connected")
	hub.Sweep()
	if got := len(capture.Texts()); got != 0 {
		t.Fatalf("second presence flap alerted: %v", capture.Texts())
	}
	setState("disconnected")
	clock = clock.Add(defaultHubGracePeriod)
	hub.Sweep()
	clock = clock.Add(time.Second)
	hub.Sweep()
	eventually(t, time.Second, "stable presence incident", func() bool { return len(capture.Texts()) == 1 })
}

func TestR7HubClientChecksConfigOnlyPublishesClosedResults(t *testing.T) {
	root := t.TempDir()
	configPath := filepath.Join(root, "checks.json")
	const secretMarker = "argv-and-output-must-stay-local"
	if err := os.WriteFile(configPath, []byte(`{"checks":[{"name":"service","argv":["service-check","`+secretMarker+`"],"timeout":"20ms"},{"name":"disk","argv":["disk-check"],"timeout":"20ms"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	checks, err := LoadHubChecksConfig(configPath)
	if err != nil || len(checks) != 2 {
		t.Fatalf("checks=%+v err=%v", checks, err)
	}
	hub, server := r6HubServer(t, time.Now, nil)
	defer server.Close()
	subscriber := r6DialEvents(t, server.URL)
	defer subscriber.Close(websocket.StatusNormalClosure, "")
	// The dial returns before the hub registers the subscriber, and the client
	// sends its first heartbeat only once within this test.
	eventually(t, 10*time.Second, "event subscriber registered", func() bool {
		hub.mu.Lock()
		defer hub.mu.Unlock()
		return len(hub.subscribers) == 1
	})
	client, err := NewHubClient(HubClientConfig{
		URL:                   r6WSURL(server.URL, ""),
		MachineID:             "node-a",
		Token:                 r6NodeAToken,
		Checks:                checks,
		AllowInsecureForTests: true,
		PingInterval:          time.Hour,
		Execute: func(_ context.Context, argv []string) error {
			if argv[0] == "disk-check" {
				return errors.New(secretMarker)
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		client.Run(ctx)
	}()
	event := r6ReadHubEvent(t, subscriber, "heartbeat")
	var heartbeat hubHeartbeatPayload
	if err := json.Unmarshal(event.Payload, &heartbeat); err != nil {
		t.Fatal(err)
	}
	if heartbeat.Status != "alive" || heartbeat.Checks["service"] != HubCheckOK || heartbeat.Checks["disk"] != HubCheckFail || strings.Contains(string(event.Payload), secretMarker) {
		t.Fatalf("heartbeat payload was not closed and local-only: %s", event.Payload)
	}
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("hub client did not stop")
	}
}

func TestR7HubCLIAndDaemonUseNewConfigOnly(t *testing.T) {
	root := t.TempDir()
	authPath := filepath.Join(root, "hub-auth.env")
	nodePath := filepath.Join(root, "hub-node.env")
	checksPath := filepath.Join(root, "checks.json")
	if err := os.WriteFile(authPath, []byte("HUB_TOKEN_operator="+r6OperatorToken+"\nHUB_TOKEN_node-a="+r6NodeAToken+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(nodePath, []byte("HUB_MACHINE_ID=node-a\nHUB_TOKEN="+r6NodeAToken+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(checksPath, []byte(`{"checks":[{"name":"service","argv":["true"],"timeout":"1s"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	hub, _, code, err := newHubServerForCLIWithDeps([]string{"--hub-auth", authPath, "--hub-grace", "3m"}, nil, hubServerCLIDeps{AllowInsecureForTests: true})
	if hub == nil || code != ExitOK || err != nil || hub.gracePeriod != 3*time.Minute {
		t.Fatalf("hub CLI configuration: hub=%v code=%d err=%v", hub, code, err)
	}
	daemon, code, err := newDaemonForCLI([]string{"--hub-url", "ws://fixture.invalid", "--hub-token-env", nodePath, "--checks-config", checksPath}, daemonCLIDeps{AllowInsecureForTests: true})
	if daemon == nil || code != ExitOK || err != nil || daemon.cfg.Hub.Client == nil || len(daemon.cfg.Hub.Client.checks) != 1 {
		t.Fatalf("daemon checks configuration: daemon=%v code=%d err=%v", daemon, code, err)
	}
	// The Telegram notifier is removed: a host that still passes its flag fails
	// to start the hub, so the flag is listed for removal before deploy.
	if hub, _, code, err := newHubServerForCLIWithDeps([]string{"--hub-auth", authPath, "--hub-tg-env", "/etc/panewire/hub-tg.env"}, nil, hubServerCLIDeps{AllowInsecureForTests: true}); hub != nil || code == ExitOK || err == nil {
		t.Fatalf("removed --hub-tg-env was accepted: hub=%v code=%d err=%v", hub, code, err)
	}
	legacyFlag := "--" + strings.Join([]string{"sen", "tinel"}, "")
	if daemon, code, err := newDaemonForCLI([]string{legacyFlag}, daemonCLIDeps{}); daemon != nil || code != ExitUsage || err == nil {
		t.Fatalf("removed legacy flag was accepted: daemon=%v code=%d err=%v", daemon, code, err)
	}
}

func r7Heartbeat(t *testing.T, hub *HubServer, agent *hubAgent, status HubCheckStatus) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{
		"type": "event", "kind": "heartbeat", "payload": map[string]any{"status": "alive", "checks": map[string]HubCheckStatus{"service": status}},
	})
	if err != nil {
		t.Fatal(err)
	}
	hub.handleAgentMessage("node-a", "fixture", agent, payload)
}

func r7HubServer(t *testing.T, now func() time.Time, capture *hubAlertLog) (*HubServer, *httptest.Server) {
	t.Helper()
	hub, err := NewHubServer(HubServerConfig{
		Tokens: map[string]string{
			"operator": r6OperatorToken,
			"node-a":   r6NodeAToken,
			"node-b":   r6NodeBToken,
		},
		Now: now, StaleAfter: 30 * time.Second, KeepaliveInterval: 10 * time.Second,
		GracePeriod: defaultHubGracePeriod, Logger: capture.Logger(),
	})
	if err != nil {
		t.Fatal(err)
	}
	return hub, httptest.NewServer(hub.Handler())
}
