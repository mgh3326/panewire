package panewire

import (
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The hub's side of capability probes (hk 7574, docs/placement.md#capability-probes).
// A node's failed report, while it is at most capabilityProbeMaxAge old, puts a
// probe_failed token in that node's placement reason, and placement then counts
// the capability as missing for the host. A change between pass and fail files
// one info event to defaultCapabilityProbeLane.

// capabilityProbeMaxAge is how old a report may be and still count. An older
// report is unknown: placement keeps the declared tag, so a node whose probes
// stop running is not refused for a capability that was never shown to fail.
// Two hours is four passes of capabilityProbeEvery.
const capabilityProbeMaxAge = 2 * time.Hour

// defaultCapabilityProbeLane is the lane that receives a probe state change.
const defaultCapabilityProbeLane = "panewire-design"

const (
	capabilityProbePass = "pass"
	capabilityProbeFail = "fail"
)

// capabilityProbeFlip is one report whose state changed and is to be announced.
type capabilityProbeFlip struct {
	machine string
	report  HubCapabilityProbe
	state   string
}

// capabilityProbeStateOf is a report's state for the notice dedupe.
func capabilityProbeStateOf(report HubCapabilityProbe) string {
	if report.OK {
		return capabilityProbePass
	}
	return capabilityProbeFail
}

// hubProbeReport is a node's report as the hub holds it: the report, and the
// hub's time of first receipt of this exact result. The receipt time, not the
// node's clock alone, ages the report (capabilityProbeEffectiveTime).
type hubProbeReport struct {
	report HubCapabilityProbe
	seen   time.Time
}

// capabilityProbeEffectiveTime is the time a report is aged from: the earlier of
// the node's probe time and the hub's receipt. A node clock ahead of the hub
// cannot push a failure's expiry past two hours from when the hub first received
// it, and a resend of the same result keeps its first receipt time.
func capabilityProbeEffectiveTime(entry hubProbeReport) time.Time {
	if entry.seen.Before(entry.report.At) {
		return entry.seen
	}
	return entry.report.At
}

// observeCapabilityProbesLocked merges a node's probe reports and answers the
// state changes to announce. Each report replaces the last result for its
// capability. A capability the node does not list keeps its last result until
// it ages out, so removing a probe is not a recovery: a failing capability stays
// refused for its two hours. A nil list is no news and changes nothing. A
// capability seen for the first time is announced only when it fails, since a
// passing probe is the normal state. After that, every change is announced once
// and a repeat of the same state is not. The caller holds h.mu.
func (h *HubServer) observeCapabilityProbesLocked(record *hubNodeRecord, reports []HubCapabilityProbe, received time.Time) []capabilityProbeFlip {
	if reports == nil {
		return nil
	}
	next := make(map[string]hubProbeReport, len(record.capabilityProbes)+len(reports))
	for name, entry := range record.capabilityProbes {
		if received.Sub(capabilityProbeEffectiveTime(entry)) <= capabilityProbeMaxAge {
			next[name] = entry
		}
	}
	incoming := make(map[string]HubCapabilityProbe, len(reports))
	for _, report := range reports {
		incoming[report.Capability] = report
		entry := hubProbeReport{report: report, seen: received}
		// The same result sent again keeps the receipt time it first had.
		if prev, ok := record.capabilityProbes[report.Capability]; ok && sameProbeResult(prev.report, report) {
			entry.seen = prev.seen
		}
		next[report.Capability] = entry
	}
	record.capabilityProbes = next
	if h.capabilityProbeSeen == nil {
		h.capabilityProbeSeen = map[string]string{}
	}
	var flips []capabilityProbeFlip
	for _, name := range slices.Sorted(maps.Keys(incoming)) {
		report := incoming[name]
		state := capabilityProbeStateOf(report)
		key := record.machineID + "\x00" + name
		last, seen := h.capabilityProbeSeen[key]
		if seen && last == state {
			continue
		}
		h.capabilityProbeSeen[key] = state
		h.placementCache = placementCache{}
		if seen || state == capabilityProbeFail {
			flips = append(flips, capabilityProbeFlip{machine: record.machineID, report: report, state: state})
		}
	}
	return flips
}

// noticeCapabilityProbeFlips files one info event per state change. It runs with
// h.mu released, because the relay takes that lock. The event id carries the
// probe time, so the relay keeps every change and no two are merged.
func (h *HubServer) noticeCapabilityProbeFlips(flips []capabilityProbeFlip) {
	for _, flip := range flips {
		at := flip.report.At.UTC()
		text := fmt.Sprintf("[panewire] CAPABILITY_PROBE host=%s capability=%s state=%s rc=%d at=%s",
			flip.machine, flip.report.Capability, flip.state, flip.report.RC, at.Format(time.RFC3339))
		eventID := fmt.Sprintf("capability-probe:%s:%s:%s:%d", flip.machine, flip.report.Capability, flip.state, at.Unix())
		event := hubJobEventPayload{
			EventID: eventID, JobID: laneEventTransportID(defaultCapabilityProbeLane, eventID), OwnerLane: defaultCapabilityProbeLane,
			NotifyType: "info", Text: utf8PrefixWithin(text, laneEventTextLimit), Host: "hub", Epoch: 1,
		}
		if h.capabilityProbeNotify != nil {
			h.capabilityProbeNotify(event)
			continue
		}
		if result := h.relayLaneEventContext(h.closeCtx, event, nil); result.ID == 0 {
			h.logger.Warn("capability probe notice not relayed", "host", flip.machine, "capability", flip.report.Capability, "state", flip.state)
		}
	}
}

// capabilityProbeReasonsLocked is one probe_failed token for each capability
// whose latest report on this node failed and is at most capabilityProbeMaxAge
// old by capabilityProbeEffectiveTime. A passing or stale report adds nothing.
// The caller holds h.mu.
func capabilityProbeReasonsLocked(record *hubNodeRecord, now time.Time) []string {
	if record == nil {
		return nil
	}
	var out []string
	for _, name := range slices.Sorted(maps.Keys(record.capabilityProbes)) {
		entry := record.capabilityProbes[name]
		report := entry.report
		if report.OK || now.Sub(capabilityProbeEffectiveTime(entry)) > capabilityProbeMaxAge {
			continue
		}
		out = append(out, fleet.ProbeFailedToken(report.Capability, report.RC, report.At))
	}
	return out
}

// sameProbeResult reports whether two reports carry the same result.
func sameProbeResult(a, b HubCapabilityProbe) bool {
	return a.Capability == b.Capability && a.OK == b.OK && a.RC == b.RC && a.At.Equal(b.At)
}
