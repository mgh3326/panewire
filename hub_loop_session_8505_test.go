package panewire

import (
	"testing"
	"time"
)

func TestNodeLoopPairSameSocketRecoveryStartsNewLiveWindow(t *testing.T) {
	start := time.Date(2026, 12, 5, 10, 43, 0, 0, time.UTC)
	now := start
	const machine = settleClockMachine
	hub := loopLedgerTestHub(t, &now, nil)
	client := &HubClient{now: func() time.Time { return now }, statePublish: true}
	agent := &hubAgent{}
	setNodeSession(hub, now, "connected")
	hub.mu.Lock()
	record := hub.nodes[machine]
	record.agent = agent
	hub.mu.Unlock()

	tickPair := func() {
		client.nodeLoopTick(nodeHubCloseSettle)
		client.nodeLoopTick(nodeQuotaMeasure)
	}
	report := func() {
		hub.observeNodeLoops(machine, client.nodeLoopsForHeartbeat(), now)
	}
	tickPair()
	report()

	// The loops keep ticking while the hub receives neither a keepalive
	// nor a heartbeat. Simulate the stale transition on the original socket.
	now = start.Add(30 * time.Second)
	hub.mu.Lock()
	record.state, record.stateSince = "stale", now
	hub.mu.Unlock()
	for i := 1; i <= 7; i++ {
		now = start.Add(time.Duration(i) * 30 * time.Second)
		client.nodeLoopTick(nodeHubCloseSettle)
		if i%2 == 0 {
			client.nodeLoopTick(nodeQuotaMeasure)
		}
	}
	if hits := hub.nodeLoopNoticeHits(now); len(hits) != 0 {
		t.Fatalf("loop hits while session was stale: %+v", hits)
	}

	// A pong restores presence before a new heartbeat delivers the ticks.
	hub.handleAgentMessage(machine, "", agent, []byte(`{"type":"pong"}`))
	if hits := hub.nodeLoopNoticeHits(now); len(hits) != 0 {
		t.Fatalf("loop hits on first pong after same-socket recovery: %+v", hits)
	}

	// A genuine stall in the recovered session still alarms on its own
	// threshold even as that session continues to report.
	recovered := now
	tickPair()
	report()
	now = recovered.Add(91 * time.Second)
	report()
	hits := hub.nodeLoopNoticeHits(now)
	if !hasNodeStaleHit(hits, machine, loopMechanism(nodeHubCloseSettle)) ||
		hasNodeStaleHit(hits, machine, loopMechanism(nodeQuotaMeasure)) {
		t.Fatalf("loop hits 91s after recovery = %+v, want only hub_close_settle", hits)
	}
	now = recovered.Add(181 * time.Second)
	report()
	hits = hub.nodeLoopNoticeHits(now)
	if !hasNodeStaleHit(hits, machine, loopMechanism(nodeHubCloseSettle)) ||
		!hasNodeStaleHit(hits, machine, loopMechanism(nodeQuotaMeasure)) {
		t.Fatalf("loop hits 181s after recovery = %+v, want both mechanisms", hits)
	}
}
