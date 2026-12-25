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
// capabilityProbeEvery, and reports each capability's latest answer on its
// heartbeat as host_signals.capability_probes. An answer is an exit status other
// than capabilityProbeNoAnswer: 0 means the capability works, anything else that
// it does not. A probe that gives no answer keeps the report it had, and is run
// again every capabilityProbeStreakEvery until it answers (hk 10590). The probe's
// output is never sent: the node log keeps the first capabilityProbeLogBytes of a
// failing probe's output, and nothing more.

const (
	capabilityProbeEvery = 30 * time.Minute
	// capabilityProbeStreakEvery is how often a capability in a no-answer streak is
	// probed again, until it answers. Only the capabilities in a streak run on it.
	capabilityProbeStreakEvery = 5 * time.Minute
	// capabilityProbeStreakBound is how long a no-answer streak runs before the
	// node reports the capability failed. It is shorter than the hub's two-hour
	// fleet.ProbeMaxAge on purpose, so a kept failure never ages out into unknown
	// while the probe stays silent: each silent run past the bound sends the
	// failure again with its own time, which the hub reads as a new result.
	capabilityProbeStreakBound = time.Hour
	// capabilityProbeLogBytes bounds the output a failing probe leaves in the node log.
	capabilityProbeLogBytes = 512
	// capabilityProbeOutputLimit bounds the output a probe is read for at all.
	capabilityProbeOutputLimit = 4 << 10
	// capabilityProbeWaitDelay lets a probe's pipes close after its shell exits,
	// so a background child cannot hold the pass open.
	capabilityProbeWaitDelay = 2 * time.Second
	// capabilityProbeNoAnswer is the exit status of a probe that could not tell
	// (EX_TEMPFAIL). It is no answer, not a failure.
	capabilityProbeNoAnswer = 75
	// capabilityProbeNoStatus is the rc of a probe with no exit status: it timed
	// out, could not start, or was killed by a signal. It is no answer too.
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

// capabilityProbeState is one capability's state on this node. report is what
// the heartbeat sends for it, nil while it has none. streak is set while the
// probe gives no answer. command is the text the state belongs to, so a changed
// command starts over.
type capabilityProbeState struct {
	command string
	report  *HubCapabilityProbe
	streak  *capabilityProbeStreak
}

// capabilityProbeStreak is a run of no answers since the probe last answered.
type capabilityProbeStreak struct {
	since     time.Time // the time of the first no answer
	noAnswers int
	failed    bool // the bound has passed, and the failure is being reported
}

// capabilityProbeRun is one finished probe run, settled once its pass completes.
type capabilityProbeRun struct {
	name    string
	command string
	rc      int
	output  string
	at      time.Time
}

// capabilityProbeAnswered reports whether an exit status is an answer. Status 75
// and no status are not: the probe could not tell.
func capabilityProbeAnswered(rc int) bool {
	return rc != capabilityProbeNoAnswer && rc != capabilityProbeNoStatus
}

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

// runCapabilityProbes runs one pass at start, one pass every capabilityProbeEvery,
// and one streak pass every capabilityProbeStreakEvery, until ctx ends. A streak
// pass runs only the capabilities in a no-answer streak. Every run is on this
// goroutine, one at a time, so a slow probe delays only the runs after it.
func (client *HubClient) runCapabilityProbes(ctx context.Context) {
	ticks := client.probeTicks
	if ticks == nil {
		ticker := time.NewTicker(capabilityProbeEvery)
		defer ticker.Stop()
		ticks = ticker.C
	}
	streakTicks := client.probeStreakTicks
	if streakTicks == nil {
		ticker := time.NewTicker(capabilityProbeStreakEvery)
		defer ticker.Stop()
		streakTicks = ticker.C
	}
	client.runCapabilityProbePass(ctx)
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticks:
			client.runCapabilityProbePass(ctx)
		case <-streakTicks:
			client.runCapabilityStreakPass(ctx)
		}
	}
}

// runCapabilityProbePass runs every configured probe and settles the results.
func (client *HubClient) runCapabilityProbePass(ctx context.Context) {
	client.runCapabilityProbeRuns(ctx, false)
}

// runCapabilityStreakPass runs only the probes of the capabilities in a
// no-answer streak, and settles the results.
func (client *HubClient) runCapabilityStreakPass(ctx context.Context) {
	client.runCapabilityProbeRuns(ctx, true)
}

// runCapabilityProbeRuns runs the due probes in name order, then settles their
// results together. A pass cut off because the node is stopping changes nothing
// and logs nothing: its runs are settled only once every probe it set out to run
// has run.
func (client *HubClient) runCapabilityProbeRuns(ctx context.Context, streakOnly bool) {
	commands := client.capabilityProbeCommands()
	run := client.capabilityProbeRunnerFor()
	var runs []capabilityProbeRun
	for _, name := range slices.Sorted(maps.Keys(commands)) {
		if ctx.Err() != nil {
			return
		}
		command := commands[name]
		if streakOnly {
			if state := client.probeStates[name]; state == nil || state.command != command || state.streak == nil {
				continue
			}
		}
		at := client.nowUTC()
		rc, output := run(ctx, command)
		if ctx.Err() != nil {
			return
		}
		runs = append(runs, capabilityProbeRun{name: name, command: command, rc: rc, output: output, at: at})
	}
	client.settleCapabilityProbes(commands, runs)
}

// settleCapabilityProbes drops the state of each capability the table no longer
// lists, or lists with another command, then folds each run into its
// capability's state, and publishes the reports the heartbeat sends. Only the
// probe goroutine calls it, so probeStates needs no lock.
func (client *HubClient) settleCapabilityProbes(commands map[string]string, runs []capabilityProbeRun) {
	if client.probeStates == nil {
		client.probeStates = map[string]*capabilityProbeState{}
	}
	for name, state := range client.probeStates {
		if command, ok := commands[name]; !ok || command != state.command {
			delete(client.probeStates, name)
		}
	}
	for _, run := range runs {
		state := client.probeStates[run.name]
		if state == nil {
			state = &capabilityProbeState{command: run.command}
			client.probeStates[run.name] = state
		}
		client.settleCapabilityProbe(state, run)
	}
	var reports []HubCapabilityProbe
	for _, name := range slices.Sorted(maps.Keys(client.probeStates)) {
		if report := client.probeStates[name].report; report != nil {
			reports = append(reports, *report)
		}
	}
	client.probeMu.Lock()
	client.probeReports = reports
	client.probeMu.Unlock()
}

// settleCapabilityProbe folds one run into its capability's state. An answer
// replaces the report at once, pass or fail, and ends any streak. A no answer
// starts a streak and leaves the report as it is, until the streak is
// capabilityProbeStreakBound old. From then on each further no answer reports a
// failure with its own rc and time, until an answer comes.
func (client *HubClient) settleCapabilityProbe(state *capabilityProbeState, run capabilityProbeRun) {
	if capabilityProbeAnswered(run.rc) {
		ok := run.rc == 0
		if streak := state.streak; streak != nil {
			client.infoMessage(fmt.Sprintf("capability probe answered after a no-answer streak capability=%s length=%s no_answers=%d ok=%t", run.name, run.at.Sub(streak.since), streak.noAnswers, ok))
			state.streak = nil
		}
		state.report = &HubCapabilityProbe{Capability: run.name, OK: ok, RC: run.rc, At: run.at}
		if !ok {
			client.warnMessage(fmt.Sprintf("capability probe failed capability=%s rc=%d output=%q", run.name, run.rc, utf8PrefixWithin(run.output, capabilityProbeLogBytes)))
		}
		return
	}
	if state.streak == nil {
		state.streak = &capabilityProbeStreak{since: run.at}
		client.warnMessage(fmt.Sprintf("capability probe gave no answer capability=%s rc=%d output=%q; probing again every %s until it answers", run.name, run.rc, utf8PrefixWithin(run.output, capabilityProbeLogBytes), capabilityProbeStreakEvery))
	}
	streak := state.streak
	streak.noAnswers++
	if run.at.Sub(streak.since) < capabilityProbeStreakBound {
		return
	}
	if !streak.failed {
		streak.failed = true
		client.warnMessage(fmt.Sprintf("capability probe gave no answer for %s; reporting it failed capability=%s rc=%d", capabilityProbeStreakBound, run.name, run.rc))
	}
	state.report = &HubCapabilityProbe{Capability: run.name, OK: false, RC: run.rc, At: run.at}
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
