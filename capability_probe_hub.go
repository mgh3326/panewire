package panewire

import (
	"fmt"
	"maps"
	"slices"
	"strings"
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
const capabilityProbeMaxAge = fleet.ProbeMaxAge

// defaultCapabilityProbeLane is the lane that receives a probe state change.
const defaultCapabilityProbeLane = "panewire-design"

const (
	capabilityProbePass = "pass"
	capabilityProbeFail = "fail"
)

// capabilityProbeFlip is one report whose state changed and is to be announced.
// It leaves the outbox only once the relay has durably accepted its event.
type capabilityProbeFlip struct {
	machine string
	report  HubCapabilityProbe
	state   string
}

// capabilityProbeOutboxLimit bounds the announcements waiting on the relay. A
// transition beyond it drops the oldest, with a warning, so a long inbox outage
// cannot grow the hub without limit.
const capabilityProbeOutboxLimit = 256

// eventID names one state change. It carries the probe time, so a later change
// to the same state is a new event, and a retry of this one is the same event.
func (f capabilityProbeFlip) eventID() string {
	return fmt.Sprintf("capability-probe:%s:%s:%s:%d", f.machine, f.report.Capability, f.state, f.report.At.UTC().Unix())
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

// capabilityProbeEffectiveTime is the time a report is aged from: the hub's
// receipt of this exact result. The node's clock plays no part, so a node clock
// ahead or behind cannot shorten or extend a failure's two hours. A new result
// resets it (sameProbeResult compares the probe time), and a resend keeps the
// first receipt, so a silent node expires two hours after its last new result.
func capabilityProbeEffectiveTime(entry hubProbeReport) time.Time {
	return entry.seen
}

// observeCapabilityProbesLocked merges a node's probe reports and queues the
// state changes to announce. Each report replaces the last result for its
// capability. A capability the node does not list keeps its last result until
// it ages out, so removing a probe is not a recovery: a failing capability stays
// refused for its two hours. A nil list is no news and changes nothing. A
// capability seen for the first time is announced only when it fails, since a
// passing probe is the normal state. After that, every change is announced once
// and a repeat of the same state is not. The caller holds h.mu.
func (h *HubServer) observeCapabilityProbesLocked(record *hubNodeRecord, reports []HubCapabilityProbe, received time.Time) {
	if reports == nil {
		return
	}
	next := make(map[string]hubProbeReport, len(record.capabilityProbes)+len(reports))
	for name, entry := range record.capabilityProbes {
		if received.Sub(capabilityProbeEffectiveTime(entry)) <= capabilityProbeMaxAge {
			next[name] = entry
			continue
		}
		// An aged-out report is unknown, so its announced state is forgotten: a
		// failure that comes back after it is a new transition and is announced.
		delete(h.capabilityProbeSeen, record.machineID+"\x00"+name)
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
			h.queueCapabilityProbeFlipLocked(capabilityProbeFlip{machine: record.machineID, report: report, state: state})
		}
	}
}

// queueCapabilityProbeFlipLocked adds a state change to the outbox, dropping the
// oldest when it is full. The caller holds h.mu.
func (h *HubServer) queueCapabilityProbeFlipLocked(flip capabilityProbeFlip) {
	if len(h.capabilityProbeOutbox) >= capabilityProbeOutboxLimit {
		h.logger.Warn("capability probe notice outbox full; dropping the oldest", "host", h.capabilityProbeOutbox[0].machine, "capability", h.capabilityProbeOutbox[0].report.Capability)
		h.capabilityProbeOutbox = h.capabilityProbeOutbox[1:]
	}
	h.capabilityProbeOutbox = append(h.capabilityProbeOutbox, flip)
}

// startCapabilityProbeNotices runs one delivery pass in the background, so a
// heartbeat never waits on the relay. A pass already running takes the queued
// changes too, and a change queued after it has started is delivered by the next
// heartbeat's pass.
func (h *HubServer) startCapabilityProbeNotices() {
	if !h.capabilityProbeNoticeMu.TryLock() {
		return
	}
	go func() {
		defer h.capabilityProbeNoticeMu.Unlock()
		h.deliverCapabilityProbeOutbox()
	}()
}

// noticeCapabilityProbeFlips delivers the queued state changes now, and waits for
// the pass to finish. The heartbeat uses startCapabilityProbeNotices instead.
func (h *HubServer) noticeCapabilityProbeFlips() {
	h.capabilityProbeNoticeMu.Lock()
	defer h.capabilityProbeNoticeMu.Unlock()
	h.deliverCapabilityProbeOutbox()
}

// deliverCapabilityProbeOutbox delivers the queued state changes, oldest first.
// An event leaves the outbox only once the relay accepts it durably; a refused
// one stops the pass, and the next pass retries it under the same event id. The
// caller holds capabilityProbeNoticeMu, and not h.mu: the relay takes that lock.
func (h *HubServer) deliverCapabilityProbeOutbox() {
	h.mu.Lock()
	pending := slices.Clone(h.capabilityProbeOutbox)
	h.mu.Unlock()
	for _, flip := range pending {
		eventID := flip.eventID()
		event := hubJobEventPayload{
			EventID: eventID, JobID: laneEventTransportID(defaultCapabilityProbeLane, eventID), OwnerLane: defaultCapabilityProbeLane,
			NotifyType: "info", Text: utf8PrefixWithin(capabilityProbeNoticeText(flip), laneEventTextLimit), Host: "hub", Epoch: 1,
		}
		if !h.deliverCapabilityProbeEvent(event) {
			h.logger.Warn("capability probe notice not relayed; retrying on the next heartbeat", "host", flip.machine, "capability", flip.report.Capability, "state", flip.state)
			return
		}
		h.mu.Lock()
		h.capabilityProbeOutbox = slices.DeleteFunc(h.capabilityProbeOutbox, func(queued capabilityProbeFlip) bool {
			return queued.eventID() == eventID
		})
		h.mu.Unlock()
	}
}

// deliverCapabilityProbeEvent reports whether the relay durably accepted the event.
func (h *HubServer) deliverCapabilityProbeEvent(event hubJobEventPayload) bool {
	if h.capabilityProbeNotify != nil {
		return h.capabilityProbeNotify(event)
	}
	return h.relayLaneEventContext(h.closeCtx, event, nil).ID != 0
}

// capabilityProbeNoticeText names the host, capability, state, rc and time.
func capabilityProbeNoticeText(flip capabilityProbeFlip) string {
	return fmt.Sprintf("[panewire] CAPABILITY_PROBE host=%s capability=%s state=%s rc=%d at=%s",
		flip.machine, flip.report.Capability, flip.state, flip.report.RC, flip.report.At.UTC().Format(time.RFC3339))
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

// probeOnlyCandidates are the nodes outside the policy's machines that report
// probes, connected or not. They are views for the capability check only: each
// carries fleet.ProbeOnlyToken, and a fresh failure adds its probe_failed token.
// Connected says whether the node is connected now, and no more: the view never
// claims connectivity it cannot prove. A node whose probes pass still gets a
// view, so the fleet's entry for it is refreshed each cycle and never freezes at
// an old failure. A node that disconnects keeps its fresh failure, because the
// host is the one that cannot re-prove the capability. The policy decisions
// (makePlacement, makeTaggedPlacement) are made before these are added and never
// see them. The caller does not hold h.mu.
func (h *HubServer) probeOnlyCandidates(policy PlacementPolicy, now time.Time) []PlacementCandidate {
	policyMachines := append([]string{policy.LocalMachine}, policy.SpillTargets...)
	h.mu.Lock()
	defer h.mu.Unlock()
	var out []PlacementCandidate
	for _, machine := range slices.Sorted(maps.Keys(h.nodes)) {
		record := h.nodes[machine]
		if slices.Contains(policyMachines, machine) || record == nil || len(record.capabilityProbes) == 0 {
			continue
		}
		connected := record.agent != nil && record.state == "connected"
		reasons := capabilityProbeReasonsLocked(record, now)
		out = append(out, PlacementCandidate{Machine: machine, Connected: connected, Reason: strings.Join(append([]string{fleet.ProbeOnlyToken}, reasons...), ",")})
	}
	return out
}

// sameProbeResult reports whether two reports carry the same result.
func sameProbeResult(a, b HubCapabilityProbe) bool {
	return a.Capability == b.Capability && a.OK == b.OK && a.RC == b.RC && a.At.Equal(b.At)
}
