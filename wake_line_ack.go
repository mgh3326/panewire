package panewire

import "time"

// A wake line is the `[inbox] <lane>: N unread` line from inbox_wake.go or the
// drain line from hub_drain_wake.go. Each is injected with a fixed transport
// id (laneEventTransportID(lane, "inbox-wake") or (lane, "drain-wake")) and no
// relay row, by design. The node still acknowledges it with relay.delivered,
// but that ack matches no live window, and the late path would page the whole
// lane.event history of hk to find a row that does not exist. The hub
// remembers the id of each wake line it queues, and drops such an ack here
// without a read. See docs/r20-relay-persistence.md.

// wakeLineAckTTL is how long after its last queue a wake line's id is still
// remembered. A wake line acked later takes the late path, as an unknown id.
const wakeLineAckTTL = 24 * time.Hour

// queueWakeLine records the transport id of a wake line, then queues the line
// on agent. The record is made first because the node's ack can arrive as soon
// as the line is written. The entry is not consumed by an ack: every wake line
// of a lane shares one id.
func (h *HubServer) queueWakeLine(agent *hubAgent, event hubRelayInjectEvent) bool {
	h.rememberWakeLine(event.JobID)
	return agent.queueRelay(event)
}

// rememberWakeLine stores transportID with the current time and removes every
// entry queued more than wakeLineAckTTL ago, so the map stays bounded by the
// lanes woken in a day.
func (h *HubServer) rememberWakeLine(transportID string) {
	now := h.now()
	h.wakeLinesMu.Lock()
	defer h.wakeLinesMu.Unlock()
	if h.wakeLines == nil {
		h.wakeLines = make(map[string]time.Time)
	}
	for id, queued := range h.wakeLines {
		if now.Sub(queued) > wakeLineAckTTL {
			delete(h.wakeLines, id)
		}
	}
	h.wakeLines[transportID] = now
}

// isWakeLineAck reports whether an ack carries no durable row id and names a
// wake line this hub queued within wakeLineAckTTL. Such an ack has no row to
// close and nothing to read, so the caller drops it.
func (h *HubServer) isWakeLineAck(ack relayAckPayload) bool {
	if ack.OriginalEventID >= 1 {
		return false
	}
	now := h.now()
	h.wakeLinesMu.Lock()
	defer h.wakeLinesMu.Unlock()
	queued, ok := h.wakeLines[ack.JobID]
	return ok && now.Sub(queued) <= wakeLineAckTTL
}
