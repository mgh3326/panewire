package panewire

// hk 10310: a delivered wake line is not an unknown ack. A wake line has a
// fixed transport id and no relay row, so the node's relay.delivered for it
// matches no window; the hub must drop it without reading hk, not page the
// whole lane.event history and count an unknown message.

import (
	"net/http"
	"strings"
	"testing"
	"time"
)

// t10310Unknown reads the hub's unknown-message count.
func t10310Unknown(h *HubServer) uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unknownMessages
}

// t10310Ack sends the node's id-less relay.delivered for jobID from host-a and
// returns the hk relay-event reads and the unknown messages it caused.
func t10310Ack(t *testing.T, h *HubServer, fake *fakeHandoffkeep, agent *hubAgent, pane, jobID string) (reads int, unknown uint64) {
	t.Helper()
	readsBefore := fake.count(http.MethodGet, "/v1/relay/events")
	unknownBefore := t10310Unknown(h)
	t650Send(t, h, "host-a", agent, "relay.delivered", relayAckPayload{JobID: jobID, Pane: pane})
	return fake.count(http.MethodGet, "/v1/relay/events") - readsBefore, t10310Unknown(h) - unknownBefore
}

// t10310NextRelay pops the next relay.inject queued for agent.
func t10310NextRelay(t *testing.T, agent *hubAgent) hubRelayInjectEvent {
	t.Helper()
	select {
	case directive := <-agent.relays:
		return directive
	case <-time.After(2 * time.Second):
		t.Fatal("no relay.inject was queued for host-a")
	}
	return hubRelayInjectEvent{}
}

// (1) The inbox wake line's ack reads nothing from hk and counts nothing.
func TestT10310InboxWakeAckReadsNothing(t *testing.T) {
	rig := newT3602Rig(t, "default")
	got := rig.fileQuiet(t, t3602Event(t3602Design, "decision", "ESC hk 10310: which order do we ship?"), rig.agent)
	t3602OneWake(t, got, "w1:design", t3602Wake(t3602Design, 1, "decision"))
	if want := wakeLineTransportID(t3602Design, "inbox-wake"); got[0].JobID != want {
		t.Fatalf("wake job_id=%q, want the lane's fixed inbox-wake id %q", got[0].JobID, want)
	}
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", got[0].JobID)
	if reads != 0 || unknown != 0 {
		t.Fatalf("inbox wake ack ran %d relay-event reads and counted %d unknown messages, want 0 and 0", reads, unknown)
	}
}

// (2) The drain wake line's ack reads nothing from hk and counts nothing.
func TestT10310DrainWakeAckReadsNothing(t *testing.T) {
	tasks := []t4473Task{
		{ID: 1, Project: "handoffkeep", State: "backlog"},
		{ID: 2, Project: "handoffkeep", State: "backlog"},
	}
	rig, _ := t4473Rig(t, tasks)
	t4473SetInFlight(rig, t4473Lane, 1)
	t4473Sweep(rig)
	t4473SetInFlight(rig, t4473Lane, 0)
	t4473Sweep(rig)
	directive := t10310NextRelay(t, rig.agent)
	if want := wakeLineTransportID(t4473Lane, "drain-wake"); directive.JobID != want || !strings.HasPrefix(directive.Text, "2 backlog") {
		t.Fatalf("drain line job_id=%q text=%q, want the fixed drain-wake id and the 2-backlog line", directive.JobID, directive.Text)
	}
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, t4473Pane, directive.JobID)
	if reads != 0 || unknown != 0 {
		t.Fatalf("drain wake ack ran %d relay-event reads and counted %d unknown messages, want 0 and 0", reads, unknown)
	}
}

// (3) The entry is not consumed: a second ack for the same lane's wake line
// behaves the same as the first.
func TestT10310WakeLineAckIsNotConsumed(t *testing.T) {
	rig := newT3602Rig(t, "default")
	got := rig.fileQuiet(t, t3602Event(t3602Design, "decision", "ESC hk 10310: second ack"), rig.agent)
	t3602OneWake(t, got, "w1:design", t3602Wake(t3602Design, 1, "decision"))
	for i := range 2 {
		reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", got[0].JobID)
		if reads != 0 || unknown != 0 {
			t.Fatalf("ack %d of the same wake line ran %d reads and counted %d unknown, want 0 and 0", i+1, reads, unknown)
		}
	}
}

// (4) An ordinary id-less lane.event ack keeps today's path: a row that exists
// is marked delivered, and one that does not exist is a WARN and an unknown.
func TestT10310IdlessLaneEventAckKeepsTodaysPath(t *testing.T) {
	rig := t989Start(t, "w1:pA")
	jobID := laneEventTransportID(t989Lane, "t10310-row")
	rig.fake.seedUndelivered(handoffkeepRelayEvent{ID: 910, Kind: "lane.event", JobID: jobID, Epoch: 1, OwnerLane: t989Lane, Machine: "host-a", PaneID: "w1:pA", EventID: "t10310-row"})
	reads, unknown := t10310Ack(t, rig.hub, rig.fake, rig.dest, "w1:pA", jobID)
	if reads != 1 || unknown != 0 {
		t.Fatalf("existing row ack ran %d reads and counted %d unknown, want 1 and 0", reads, unknown)
	}
	if row := rig.row(910); row.DeliveredAt == "" {
		t.Fatal("an id-less ack for an existing lane.event row left it undelivered")
	}
	missing := laneEventTransportID(t989Lane, "t10310-missing")
	reads, unknown = t10310Ack(t, rig.hub, rig.fake, rig.dest, "w1:pA", missing)
	if reads != 1 || unknown != 1 {
		t.Fatalf("missing row ack ran %d reads and counted %d unknown, want 1 and 1", reads, unknown)
	}
	if !strings.Contains(rig.logs.String(), "resolved to no durable row") {
		t.Fatalf("missing row ack logged no WARN: %s", rig.logs.String())
	}
}

// (5) An entry last queued more than 24 hours ago takes today's path, and
// recording a new entry removes the expired one.
func TestT10310WakeLineAckExpiresAfterADay(t *testing.T) {
	rig := newT3602Rig(t, "default")
	got := rig.fileQuiet(t, t3602Event(t3602Design, "decision", "ESC hk 10310: expiry"), rig.agent)
	t3602OneWake(t, got, "w1:design", t3602Wake(t3602Design, 1, "decision"))
	rig.clock.advance(wakeLineAckTTL + time.Second)
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", got[0].JobID)
	if reads != 1 || unknown != 1 {
		t.Fatalf("expired wake line ack ran %d reads and counted %d unknown, want today's path: 1 and 1", reads, unknown)
	}
	rig.h.rememberWakeLine(wakeLineTransportID("other-design", "drain-wake"))
	rig.h.wakeLinesMu.Lock()
	_, kept := rig.h.wakeLines[got[0].JobID]
	rig.h.wakeLinesMu.Unlock()
	if kept {
		t.Fatal("recording a new wake line did not remove the expired entry")
	}
}

// (6) A wake id acked before this hub process queued any wake line takes
// today's path.
func TestT10310WakeIDAckedBeforeAnyQueueTakesTodaysPath(t *testing.T) {
	rig := newT3602Rig(t, "default")
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", wakeLineTransportID(t3602Design, "inbox-wake"))
	if reads != 1 || unknown != 1 {
		t.Fatalf("wake id acked before any queue ran %d reads and counted %d unknown, want today's path: 1 and 1", reads, unknown)
	}
}

// (7) A producer's lane.event whose event_id is "inbox-wake" owns a row whose
// transport id is the lane's old wake id. A wake line queued for that lane
// must not make that row's id-less ack vanish: the row still closes.
func TestT10310ProducerRowNamedLikeAWakeLineIsStillClosed(t *testing.T) {
	rig := newT3602Rig(t, "default")
	producerJob := laneEventTransportID(t3602Design, "inbox-wake")
	rig.fake.seedUndelivered(handoffkeepRelayEvent{ID: 920, Kind: "lane.event", JobID: producerJob, Epoch: 1, OwnerLane: t3602Design, Machine: "host-a", PaneID: "w1:design", EventID: "inbox-wake"})
	got := rig.fileQuiet(t, t3602Event(t3602Design, "decision", "ESC hk 10310: a wake line for the same lane"), rig.agent)
	t3602OneWake(t, got, "w1:design", t3602Wake(t3602Design, 1, "decision"))
	t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", producerJob)
	if rig.fake.deliveredToFor(920) == "" {
		t.Fatal("an id-less ack for a producer row named like a wake line left the row undelivered")
	}
}

// (8) A wake line whose enqueue is refused is not remembered, and a refused
// attempt does not refresh the time of an earlier successful queue.
func TestT10310RefusedEnqueueIsNotRemembered(t *testing.T) {
	rig := newT3602Rig(t, "default")
	refused := &hubAgent{relays: make(chan hubRelayInjectEvent)}
	line := hubRelayInjectEvent{Type: "relay.inject", JobID: wakeLineTransportID(t3602Design, "inbox-wake"), Pane: "w1:design", Text: "[inbox] x"}
	if rig.h.queueWakeLine(refused, line) {
		t.Fatal("an unbuffered relay with no reader accepted a line")
	}
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", line.JobID)
	if reads != 1 || unknown != 1 {
		t.Fatalf("ack for a never-queued wake line ran %d reads and counted %d unknown, want today's path: 1 and 1", reads, unknown)
	}
}

// (9) A refused attempt after a successful queue leaves the successful time
// alone: the entry expires 24h after the successful queue, not after the retry.
func TestT10310RefusedRetryDoesNotExtendTheEntry(t *testing.T) {
	rig := newT3602Rig(t, "default")
	got := rig.fileQuiet(t, t3602Event(t3602Design, "decision", "ESC hk 10310: retry"), rig.agent)
	t3602OneWake(t, got, "w1:design", t3602Wake(t3602Design, 1, "decision"))
	rig.clock.advance(wakeLineAckTTL - time.Hour)
	refused := &hubAgent{relays: make(chan hubRelayInjectEvent)}
	if rig.h.queueWakeLine(refused, got[0]) {
		t.Fatal("an unbuffered relay with no reader accepted a line")
	}
	rig.clock.advance(2 * time.Hour)
	reads, unknown := t10310Ack(t, rig.h, rig.fake, rig.agent, "w1:design", got[0].JobID)
	if reads != 1 || unknown != 1 {
		t.Fatalf("ack 25h after the last successful queue ran %d reads and counted %d unknown, want today's path: 1 and 1", reads, unknown)
	}
}

// (10) During a rollout a hub built before the wake key change still sends the
// old transport id. A node on the new build must still hand that wake line to
// the lane's session, and the desk's no-pane line with the old id must not
// match.
func TestT10310SessionWakeMatchesTheOldTransportIDDuringRollout(t *testing.T) {
	const lane = "routing-policy"
	lanes := []string{lane}
	oldWake := hubOutboundMessage{Type: "relay.inject", JobID: laneEventTransportID(lane, "inbox-wake"), Text: "[inbox] routing-policy: 3 unread (most urgent: order) | panewire inbox list --lane routing-policy --unread"}
	if got := wakeLaneIn(oldWake, lanes); got != lane {
		t.Fatalf("wakeLaneIn(old id, exact wake text) = %q, want %q", got, lane)
	}
	deskLine := hubOutboundMessage{Type: "relay.inject", JobID: laneEventTransportID(lane, "inbox-wake"), Text: "[inbox] routing-policy: 3 unread (most urgent: order) | no pane: desk takes it | panewire inbox list --lane routing-policy --unread"}
	if got := wakeLaneIn(deskLine, lanes); got != "" {
		t.Fatalf("wakeLaneIn(old id, desk no-pane line) = %q, want empty", got)
	}
}
