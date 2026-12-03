package panewire

import (
	"strings"
	"testing"
	"time"
)

const settleClockMachine = "machine-a"

// setNodeSession records the machine's hub session as the hub's registration
// holds it: connected since at, or ended (disconnected).
func setNodeSession(hub *HubServer, at time.Time, state string) {
	hub.mu.Lock()
	defer hub.mu.Unlock()
	hub.nodes[settleClockMachine] = &hubNodeRecord{machineID: settleClockMachine, connectedSince: at, state: state, stateSince: at, lastPing: at, lastHeartbeat: at}
}

// observeSettleTick delivers one heartbeat from epoch carrying a hub_close_settle
// row whose loop ticked at the moment of receipt (age 0).
func observeSettleTick(hub *HubServer, epoch string, at time.Time) {
	hub.observeNodeLoops(settleClockMachine, &hubNodeLoopsPayload{
		Date:  loopDateOf(at),
		Epoch: epoch,
		Rows:  []hubNodeLoopRow{{Mechanism: string(nodeHubCloseSettle), IntervalS: 30, AgeS: 0, Ticks: 1}},
	}, at)
}

// settleNoticeHit reports whether the hub's notice check raises a stale
// (last_tick) hit for the machine's hub_close_settle row at now.
func settleNoticeHit(hub *HubServer, now time.Time) bool {
	for _, hit := range hub.nodeLoopNoticeHits(now) {
		if hit.Machine == settleClockMachine && hit.Mechanism == loopMechanism(nodeHubCloseSettle) && strings.Contains(hit.Reason, "last_tick") {
			return true
		}
	}
	return false
}

// hk 8194: a node restart or a hub-session reconnect must not read as a stale
// hub_close_settle loop. hub_close_settle ticks every 30 s, so three intervals
// are 90 s. Each scenario runs on its own hub.

func TestHubCloseSettleReconnectOnSameEpochNoStaleNotice(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "connected")
	observeSettleTick(hub, "epoch-1", t0)
	// The session drops at t0+10s (write timeout) and reconnects at t0+100s.
	setNodeSession(hub, t0.Add(10*time.Second), "disconnected")
	if settleNoticeHit(hub, t0.Add(150*time.Second)) {
		t.Fatal("stale hub_close_settle hit while the session is down")
	}
	setNodeSession(hub, t0.Add(100*time.Second), "connected")
	if settleNoticeHit(hub, t0.Add(160*time.Second)) {
		t.Fatal("stale hub_close_settle hit 60s after reconnect, before any fresh report")
	}
	observeSettleTick(hub, "epoch-1", t0.Add(170*time.Second))
	if settleNoticeHit(hub, t0.Add(175*time.Second)) {
		t.Fatal("stale hub_close_settle hit after the loop ticked again on the live session")
	}
}

func TestHubCloseSettleNodeRestartNewEpochNoStaleNotice(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 1, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "connected")
	observeSettleTick(hub, "epoch-1", t0)
	// The old process dies at t0+10s. The new process connects at t0+60s and
	// has not reported its epoch yet.
	setNodeSession(hub, t0.Add(10*time.Second), "disconnected")
	setNodeSession(hub, t0.Add(60*time.Second), "connected")
	if settleNoticeHit(hub, t0.Add(120*time.Second)) {
		t.Fatal("stale hub_close_settle hit 60s after restart, before the new epoch reported")
	}
	observeSettleTick(hub, "epoch-2", t0.Add(120*time.Second))
	if settleNoticeHit(hub, t0.Add(125*time.Second)) {
		t.Fatal("stale hub_close_settle hit after the new epoch reported")
	}
}

func TestHubCloseSettleSteadyLiveSessionNeverAlarms(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 4, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "connected")
	// Ten minutes of 30 s ticks in one long-lived epoch: the clock must follow
	// each tick, not the epoch's first sight.
	for i := 0; i <= 20; i++ {
		at := t0.Add(time.Duration(i) * 30 * time.Second)
		observeSettleTick(hub, "epoch-1", at)
		if settleNoticeHit(hub, at.Add(5*time.Second)) {
			t.Fatalf("stale hub_close_settle hit on a ticking loop at +%s", at.Sub(t0))
		}
	}
}

func TestHubCloseSettleLiveSessionStoppedTickingAlarms(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 5, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "connected")
	observeSettleTick(hub, "epoch-1", t0)
	if settleNoticeHit(hub, t0.Add(89*time.Second)) {
		t.Fatal("hit before three intervals of a live session")
	}
	if !settleNoticeHit(hub, t0.Add(91*time.Second)) {
		t.Fatal("no stale hit after three intervals of silence on a live session")
	}
}

func TestHubCloseSettleStoppedAfterReconnectAlarms(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 6, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "disconnected")
	setNodeSession(hub, t0.Add(5*time.Second), "connected")
	observeSettleTick(hub, "epoch-1", t0.Add(10*time.Second))
	if !settleNoticeHit(hub, t0.Add(10*time.Second+91*time.Second)) {
		t.Fatal("no stale hit after the loop stopped following a reconnect")
	}
}

// TestHubCloseSettleLongGapReconnectStartsClockAtReconnect: after a gap longer
// than the stale window, the clock starts at the reconnect, not at the last
// tick before the gap.
func TestHubCloseSettleLongGapReconnectStartsClockAtReconnect(t *testing.T) {
	t0 := time.Date(2026, 12, 3, 7, 0, 0, 0, time.UTC)
	now := t0
	hub := loopLedgerTestHub(t, &now, nil)
	setNodeSession(hub, t0, "connected")
	observeSettleTick(hub, "epoch-1", t0)
	setNodeSession(hub, t0.Add(200*time.Second), "disconnected")
	setNodeSession(hub, t0.Add(300*time.Second), "connected")
	if settleNoticeHit(hub, t0.Add(380*time.Second)) {
		t.Fatal("stale hit 80s after a reconnect that followed a long gap")
	}
	if !settleNoticeHit(hub, t0.Add(391*time.Second)) {
		t.Fatal("no stale hit once 91s passed on the reconnected session without a tick")
	}
}
