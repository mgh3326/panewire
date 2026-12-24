package panewire

import "time"

// A wake line is the `[inbox] <lane>: N unread` line from inbox_wake.go or the
// drain line from hub_drain_wake.go. Each is injected with a fixed transport
// id (wakeLineTransportID, one per lane and kind) and no
// relay row, by design. The node still acknowledges it with relay.delivered,
// but that ack matches no live window, and the late path would page the whole
// lane.event history of hk to find a row that does not exist. The hub
// remembers the id of each wake line it queues, and drops such an ack here
// without a read. See docs/r20-relay-persistence.md.

// wakeLineAckTTL is how long after its last queue a wake line's id is still
// remembered. A wake line acked later takes the late path, as an unknown id.
const wakeLineAckTTL = 24 * time.Hour

// wakeLineTransportID is the transport id of a wake line of kind ("inbox-wake"
// or "drain-wake") for lane. Its event id carries a control byte, and
// validLaneEventID refuses every control byte, so no producer's lane.event can
// own this id: a producer row named "inbox-wake" keeps its own id (hk 10310).
func wakeLineTransportID(lane, kind string) string {
	return laneEventTransportID(lane, "\x01"+kind)
}

// queueWakeLine records the transport id of a wake line, then queues the line
// on agent. The record is made first because the node's ack can arrive as soon
// as the line is written. A refused enqueue puts the entry back as it was, so
// neither a never-queued line nor a retry refreshes what was queued before. The
// entry is not consumed by an ack: every wake line of a lane shares one id.
func (h *HubServer) queueWakeLine(agent *hubAgent, event hubRelayInjectEvent) bool {
	restore := h.rememberWakeLine(event.JobID)
	if agent.queueRelay(event) {
		return true
	}
	restore()
	return false
}

// rememberWakeLine stores transportID with the current time and removes every
// entry queued more than wakeLineAckTTL ago, so the map stays bounded by the
// lanes woken in a day. It returns the function that puts the entry back as it
// was before this call.
func (h *HubServer) rememberWakeLine(transportID string) (restore func()) {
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
	prev, had := h.wakeLines[transportID]
	h.wakeLines[transportID] = now
	return func() {
		h.wakeLinesMu.Lock()
		defer h.wakeLinesMu.Unlock()
		if had {
			h.wakeLines[transportID] = prev
		} else {
			delete(h.wakeLines, transportID)
		}
	}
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
