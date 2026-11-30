package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os/exec"
	"slices"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Capability probes (hk 7574, docs/placement.md#capability-probes). A node runs
// each command in its [local.capability_probes] table at start and every
// capabilityProbeEvery, and reports each result on its heartbeat as
// host_signals.capability_probes. Exit status 0 means the capability works. The
// probe's output is never sent: the node log keeps the first
// capabilityProbeLogBytes of a failing probe's output, and nothing more.

const (
	capabilityProbeEvery = 30 * time.Minute
	// capabilityProbeLogBytes bounds the output a failing probe leaves in the node log.
	capabilityProbeLogBytes = 512
	// capabilityProbeOutputLimit bounds the output a probe is read for at all.
	capabilityProbeOutputLimit = 4 << 10
	// capabilityProbeWaitDelay lets a probe's pipes close after its shell exits,
	// so a background child cannot hold the pass open.
	capabilityProbeWaitDelay = 2 * time.Second
	// capabilityProbeNoStatus is the rc of a probe with no exit status: it timed
	// out, could not start, or was killed by a signal.
	capabilityProbeNoStatus = -1
)

// capabilityProbeTimeout bounds one probe command (the default 60 s). It is a
// variable so a test can shorten it.
var capabilityProbeTimeout = 60 * time.Second

// HubCapabilityProbe is one probe report: the capability, whether its probe
// passed, the exit status, and when the probe ran (the node's clock). The hub
// ages a report by At, so a node whose probes stop running goes unknown.
type HubCapabilityProbe struct {
	Capability string    `json:"capability"`
	OK         bool      `json:"ok"`
	RC         int       `json:"rc"`
	At         time.Time `json:"at"`
}

// capabilityProbeRunner runs one probe command and answers its exit status and
// its leading output.
type capabilityProbeRunner func(ctx context.Context, command string) (int, string)

// validHubCapabilityProbe reports whether a wire report names a capability in
// the tag form and carries a time. A report without a time cannot be aged.
func validHubCapabilityProbe(p HubCapabilityProbe) bool {
	return placementTagPattern.MatchString(p.Capability) && !p.At.IsZero()
}

// hubCapabilityProbeWire is a report as a node sends it. OK and RC are pointers,
// so a field that is missing or null is visible, and not read as a failure
// with status 0.
type hubCapabilityProbeWire struct {
	Capability string    `json:"capability"`
	OK         *bool     `json:"ok"`
	RC         *int      `json:"rc"`
	At         time.Time `json:"at"`
}

// decodeHubCapabilityProbes reads the probe list leniently, like the rest of
// host_signals: an entry that is not a valid report is dropped alone. A report
// needs its ok and rc fields, and ok must agree with rc (ok is exit status 0).
// A list with no valid entry reads as absent (nil), so the hub keeps its last
// reports.
func decodeHubCapabilityProbes(raw json.RawMessage) []HubCapabilityProbe {
	var entries []json.RawMessage
	if len(raw) == 0 || json.Unmarshal(raw, &entries) != nil {
		return nil
	}
	var out []HubCapabilityProbe
	for _, entry := range entries {
		var wire hubCapabilityProbeWire
		if json.Unmarshal(entry, &wire) != nil || wire.OK == nil || wire.RC == nil || *wire.OK != (*wire.RC == 0) {
			continue
		}
		p := HubCapabilityProbe{Capability: wire.Capability, OK: *wire.OK, RC: *wire.RC, At: wire.At}
		if validHubCapabilityProbe(p) {
			out = append(out, p)
		}
	}
	return out
}

// capabilityProbeCommands is the node's probe table, read from its hosts config
// on each pass, so an edit applies at the next pass. The fixture seam
// probeConfig replaces it.
func (client *HubClient) capabilityProbeCommands() map[string]string {
	if client.probeConfig != nil {
		return client.probeConfig()
	}
	return fleet.CapabilityProbes()
}

func (client *HubClient) capabilityProbeRunnerFor() capabilityProbeRunner {
	if client.probeRun != nil {
		return client.probeRun
	}
	return runCapabilityProbeCommand
}

// runCapabilityProbes runs one pass at start and one every capabilityProbeEvery
// until ctx ends. A pass runs its probes one at a time, so a slow probe delays
// only the next pass.
func (client *HubClient) runCapabilityProbes(ctx context.Context) {
	ticks := client.probeTicks
	if ticks == nil {
		ticker := time.NewTicker(capabilityProbeEvery)
		defer ticker.Stop()
		ticks = ticker.C
	}
	client.runCapabilityProbePass(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			client.runCapabilityProbePass(ctx)
		}
	}
}

// runCapabilityProbePass runs every configured probe and replaces the reports
// the heartbeat sends. A probe that fails is logged once per pass, with its
// output cut to capabilityProbeLogBytes; the report itself carries no output.
func (client *HubClient) runCapabilityProbePass(ctx context.Context) {
	commands := client.capabilityProbeCommands()
	reports := make([]HubCapabilityProbe, 0, len(commands))
	run := client.capabilityProbeRunnerFor()
	for _, name := range slices.Sorted(maps.Keys(commands)) {
		if ctx.Err() != nil {
			return
		}
		at := client.nowUTC()
		rc, output := run(ctx, commands[name])
		ok := rc == 0
		reports = append(reports, HubCapabilityProbe{Capability: name, OK: ok, RC: rc, At: at})
		if !ok {
			client.warnMessage(fmt.Sprintf("capability probe failed capability=%s rc=%d output=%q", name, rc, utf8PrefixWithin(output, capabilityProbeLogBytes)))
		}
	}
	client.probeMu.Lock()
	client.probeReports = reports
	client.probeMu.Unlock()
}

// capabilityProbeReports is the latest pass's reports for the heartbeat, nil
// when the node has none to send.
func (client *HubClient) capabilityProbeReports() []HubCapabilityProbe {
	client.probeMu.Lock()
	defer client.probeMu.Unlock()
	if len(client.probeReports) == 0 {
		return nil
	}
	return slices.Clone(client.probeReports)
}

// runCapabilityProbeCommand runs command under /bin/sh and answers its exit
// status with the leading output. A command that outlives capabilityProbeTimeout
// answers capabilityProbeNoStatus.
func runCapabilityProbeCommand(ctx context.Context, command string) (int, string) {
	ctx, cancel := context.WithTimeout(ctx, capabilityProbeTimeout)
	defer cancel()
	var output capabilityProbeOutput
	cmd := exec.CommandContext(ctx, "/bin/sh", "-c", command)
	// The probe runs in its own process group, which the timeout kills whole, so
	// a child the shell started cannot outlive the pass (node_checkout_proc_unix.go).
	nodeSetProcessGroup(cmd)
	// One writer for both streams: exec then calls it from one goroutine at a time.
	cmd.Stdout, cmd.Stderr = &output, &output
	cmd.WaitDelay = capabilityProbeWaitDelay
	err := cmd.Run()
	var exitErr *exec.ExitError
	switch {
	case err == nil || errors.Is(err, exec.ErrWaitDelay):
		// ErrWaitDelay: the shell exited 0 but a child kept the pipes open.
		return 0, output.String()
	case errors.As(err, &exitErr) && ctx.Err() == nil:
		return exitErr.ExitCode(), output.String()
	}
	return capabilityProbeNoStatus, output.String()
}

// capabilityProbeOutput keeps a probe's first capabilityProbeOutputLimit bytes
// and discards the rest. Write reports every byte taken, so exec never fails
// on the bound.
type capabilityProbeOutput struct {
	buf bytes.Buffer
}

func (o *capabilityProbeOutput) Write(p []byte) (int, error) {
	if room := capabilityProbeOutputLimit - o.buf.Len(); room > 0 {
		o.buf.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

func (o *capabilityProbeOutput) String() string { return o.buf.String() }
