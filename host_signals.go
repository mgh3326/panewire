package panewire

import (
	"context"
	"encoding/json"
	"runtime"
	"slices"
	"strings"
	"time"
)

// Host signals are the placement inputs a node reports on its heartbeat
// (docs/placement.md). A node sends them only to a hub that advertised
// hubFeatureHostSignals: an older hub rejects a heartbeat with an unknown field,
// and with it the node's liveness and job state.

const (
	hubFeatureHostSignals          = "host_signals"
	hubFeatureLaunchProof          = "launch_proof_reason"
	hubFeatureLaunchFaultSuccessor = "launch_fault_successor_v1"

	powerSourceAC      = "ac"
	powerSourceBattery = "battery"
	// powerSourceUnknown is what the operator views show for a node with no
	// report inside placementPowerReportMaxAge (docs/placement.md "Laptop power").
	powerSourceUnknown = "unknown"

	// placementReasonOnBattery and placementReasonPowerUnknown are wrapped in
	// not_accepting(...), the text placement consumers refuse a host on.
	placementReasonOnBattery    = "on_battery"
	placementReasonPowerUnknown = "power_unknown"

	// placementPowerReportMaxAge is how long a listed laptop may go without a
	// power report before it is refused.
	placementPowerReportMaxAge = 3 * time.Minute

	hostSignalsTimeout = 5 * time.Second
)

// HubHostSignals is the heartbeat's host_signals object. A node sends each part
// on its own: the power source only on macOS, the capability probes only when
// its [local] table configures some (capability_probe.go).
type HubHostSignals struct {
	PowerSource string `json:"power_source,omitempty"`
	// CapabilityProbes is the node's latest probe reports. A nil list means the
	// node sent none, and the hub keeps what it had.
	CapabilityProbes []HubCapabilityProbe `json:"capability_probes,omitempty"`
	Artifacts        []artifactReport     `json:"artifacts,omitempty"`
}

// hubFeaturesEvent tells a node what its hub understands. An older node drops
// the unknown type.
type hubFeaturesEvent struct {
	Type     string   `json:"type"`
	Features []string `json:"features"`
}

// decodeHubHostSignals reads the object leniently, unlike the rest of the
// heartbeat: an unknown name is a newer node's signal and an invalid value is one
// lost signal, and neither may cost the hub the node's liveness and job state.
// Each part is read on its own, so a bad power source does not drop the probes.
func decodeHubHostSignals(raw json.RawMessage) *HubHostSignals {
	var fields map[string]json.RawMessage
	if json.Unmarshal(raw, &fields) != nil {
		return nil
	}
	var signals HubHostSignals
	var power string
	if json.Unmarshal(fields["power_source"], &power) == nil && (power == powerSourceAC || power == powerSourceBattery) {
		signals.PowerSource = power
	}
	signals.CapabilityProbes = decodeHubCapabilityProbes(fields["capability_probes"])
	signals.Artifacts = decodeArtifactReports(fields["artifacts"])
	if signals.PowerSource == "" && signals.CapabilityProbes == nil && signals.Artifacts == nil {
		return nil
	}
	return &signals
}

// collectHubHostSignals answers nil when there is nothing to report. Only macOS
// reports power: the laptops the policy can list are Macs.
func collectHubHostSignals(ctx context.Context) *HubHostSignals {
	if runtime.GOOS != "darwin" {
		return nil
	}
	return collectDarwinHostSignals(ctx, runHubMeasurement)
}

func collectDarwinHostSignals(ctx context.Context, run func(context.Context, ...string) ([]byte, error)) *HubHostSignals {
	ctx, cancel := context.WithTimeout(ctx, hostSignalsTimeout)
	defer cancel()
	// launchd's PATH may not hold pmset, so the absolute path goes first.
	output, err := run(ctx, "/usr/bin/pmset", "-g", "batt")
	if err != nil {
		if output, err = run(ctx, "pmset", "-g", "batt"); err != nil {
			return nil
		}
	}
	power := parsePmsetPowerSource(string(output))
	if power == "" {
		return nil
	}
	return &HubHostSignals{PowerSource: power}
}

// parsePmsetPowerSource reads the first line of `pmset -g batt`. Only mains
// counts as ac: a UPS is a battery. Anything unrecognized reports nothing, which a
// listed laptop turns into power_unknown rather than a guess.
func parsePmsetPowerSource(output string) string {
	first, _, _ := strings.Cut(output, "\n")
	switch {
	case strings.Contains(first, "'AC Power'"):
		return powerSourceAC
	case strings.Contains(first, "'Battery Power'"), strings.Contains(first, "'UPS Power'"):
		return powerSourceBattery
	}
	return ""
}

// placementPowerRefusal names why a connected listed laptop may not take new
// work, or answers "". A host not in policy.Laptops is never refused for power,
// whatever it reports. allowOnBattery is the operator's battery spawn switch
// (battery_spawn.go): it lifts on_battery and nothing else.
func placementPowerRefusal(policy PlacementPolicy, machine string, record *hubNodeRecord, now time.Time, allowOnBattery bool) string {
	if record == nil || !slices.Contains(policy.Laptops, machine) {
		return ""
	}
	switch {
	case powerReportStale(record, now):
		return placementReasonPowerUnknown
	case record.powerSource == powerSourceBattery && !allowOnBattery:
		return placementReasonOnBattery
	}
	return ""
}

// powerReportStale reports whether a node has gone placementPowerReportMaxAge
// without a power report, counted from the later of its last report and its
// connect. The connect covers the first report, which takes a heartbeat to ask
// for and another to carry.
func powerReportStale(record *hubNodeRecord, now time.Time) bool {
	last := record.powerAt
	if record.connectedSince.After(last) {
		last = record.connectedSince
	}
	return now.Sub(last) > placementPowerReportMaxAge
}

// hubPowerView is one node's power as the operator views show it: what the node
// reports, the battery spawn switch, and the refusal placement applies now.
type hubPowerView struct {
	Laptop         bool
	PowerSource    string    // ac, battery or unknown
	ReportedAt     time.Time // zero when the node never reported
	AllowOnBattery bool
	Refusal        string // "" when placement does not refuse for power
}

// powerReportedAt is a node's last power report for a view: nil when the node
// never reported, so the field is omitted.
func powerReportedAt(at time.Time) *time.Time {
	if at.IsZero() {
		return nil
	}
	utc := at.UTC()
	return &utc
}

// powerViewLocked reads a node's power view. The caller holds h.mu. Placement
// applies a refusal only to a connected node, so the view does too.
func (h *HubServer) powerViewLocked(policy PlacementPolicy, machine string, record *hubNodeRecord, now time.Time) hubPowerView {
	view := hubPowerView{Laptop: slices.Contains(policy.Laptops, machine), PowerSource: powerSourceUnknown, AllowOnBattery: h.batterySpawnAllowedLocked(machine)}
	if record == nil {
		return view
	}
	view.ReportedAt = record.powerAt
	if record.powerSource != "" && !powerReportStale(record, now) {
		view.PowerSource = record.powerSource
	}
	if record.agent != nil && record.state == "connected" {
		view.Refusal = placementPowerRefusal(policy, machine, record, now, view.AllowOnBattery)
	}
	return view
}

// observeHostSignalsLocked records a heartbeat's signals. A changed power source,
// or a report that ends a stale period, can change the placement answer, so it
// drops the cached one. A change is logged: that line is how an operator confirms
// a laptop reports before listing it.
func (h *HubServer) observeHostSignalsLocked(record *hubNodeRecord, signals *HubHostSignals, received time.Time) {
	if signals == nil {
		return
	}
	if signals.PowerSource != "" {
		if received.Sub(record.powerAt) > placementPowerReportMaxAge {
			h.placementCache = placementCache{}
		}
		if record.powerSource != signals.PowerSource {
			h.placementCache = placementCache{}
			h.logger.Info("host power source", "machine", record.machineID, "power_source", signals.PowerSource)
		}
		record.powerSource, record.powerAt = signals.PowerSource, received
	}
	h.observeCapabilityProbesLocked(record, signals.CapabilityProbes, received)
}

// queueFeatures tells a node once per connection what this hub understands. It
// writes the frame at once, through the connection's writer lock, so a frame
// the caller writes next (the pong to a ping) cannot overtake it. A failed write
// leaves the frame unsent, and the next heartbeat or ping retries it.
func (agent *hubAgent) queueFeatures() {
	// A fixture agent has no connection to write to.
	if agent == nil || agent.conn == nil || agent.featuresSent.Load() {
		return
	}
	if err := agent.writeJSON(hubFeaturesFrame()); err == nil {
		agent.featuresSent.Store(true)
	}
}

// hubFeaturesFrame is the hub.features frame this hub sends.
func hubFeaturesFrame() hubFeaturesEvent {
	return hubFeaturesEvent{Type: "hub.features", Features: []string{hubFeatureHostSignals, hubFeatureReadiness, hubFeatureLaneEventPane, hubFeatureLaneEventPriority, hubFeatureLaneEventLong, hubFeaturePaneCaptureDoc, hubFeatureHostActivity, hubFeatureCheckoutPull, hubFeatureLaunchProof, hubFeatureLaunchFaultSuccessor, hubFeatureEndedPanes, hubFeatureCheckoutSparse, hubFeatureCheckoutBranch, hubFeatureNodeLoops, hubFeatureFinalLost, hubFeatureSpawnStageSubmit, hubFeatureSpawnStageCheckout, hubFeatureWorktreeListDetail, hubFeatureWorktreeListFailureDetail, hubFeatureRelayUncertainBatch, hubFeatureResultID, hubFeatureCloseStatusCompleted, hubFeatureHostDisk, hubFeatureHostMemorySwapTotal}}
}

// hostSignalsForHeartbeat collects the signals when this connection's hub
// accepts them. The probe reports ride along whatever the platform reports, so a
// node with no power source (every host but a Mac) still sends them.
func (client *HubClient) hostSignalsForHeartbeat(ctx context.Context) *HubHostSignals {
	if peer := client.signalsPeer.Load(); peer == nil || !peer.acceptsSignals.Load() {
		return nil
	}
	collect := client.hostSignalsCollector
	if collect == nil {
		collect = collectHubHostSignals
	}
	signals := collect(ctx)
	if probes := client.capabilityProbeReports(); len(probes) > 0 {
		if signals == nil {
			signals = &HubHostSignals{}
		}
		signals.CapabilityProbes = probes
	}
	if reports := client.artifactReports(); len(reports) > 0 {
		if signals == nil {
			signals = &HubHostSignals{}
		}
		signals.Artifacts = reports
	}
	return signals
}
