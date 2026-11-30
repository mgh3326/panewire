package fleet

import (
	"io"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Capability probes (hk 7574, docs/placement.md#capability-probes) let a node
// prove that a capability it declares still works. The node runs each command in
// its [local.capability_probes] table; rc 0 means usable. The hub carries a
// failed probe in the host's placement reason as a probe_failed token, and
// placement then counts that capability as missing for the host. A host whose
// probe passes, or has no report, keeps its declared tag.

// CapabilityProbeFailed is the placement-reason prefix of a failed probe.
const CapabilityProbeFailed = "probe_failed:"

// ProbeMaxAge is how old a probe report may be and still count. The hub ages
// its reports by it, and a probe-only load entry older than it is ignored, so a
// host whose probe stopped being published ends with its last failure in the
// past rather than in the fleet state's host list.
const ProbeMaxAge = 2 * time.Hour

// ProbeOnlyToken marks a host view that carries probe state only: a connected
// node outside the placement policy's machines. Such a view is read for its probe
// failures and is never a host the placement answer reports on (reportedHostView).
const ProbeOnlyToken = "probe_only"

// reportedHostView is the hub's view of a host, if the hub reported one for
// placement: a probe-only view does not count, so the host keeps the answer it
// has without one (awake unless it is wakeable and asleep).
func reportedHostView(hub map[string]HostView, name string) (HostView, bool) {
	hv, ok := hub[name]
	return hv, ok && !hv.ProbeOnly
}

// ProbeFailedToken is the placement-reason token for a failed probe: the
// capability, the exit status and the time the probe ran. The hub writes it and
// placement reads it, so both sides use this one form.
func ProbeFailedToken(capability string, rc int, at time.Time) string {
	return CapabilityProbeFailed + probeFailedDetail(capability, rc, at)
}

// probeTokenUnderscore stands for "_" inside a token's capability name. A tag
// may contain "_", and a literal not_accepting in a placement reason reads as a
// host-wide refusal (placement's acceptance checks match the reason's text), so
// the token never spells one. The trace shows the decoded name.
const probeTokenUnderscore = "%5F"

func probeFailedDetail(capability string, rc int, at time.Time) string {
	name := strings.ReplaceAll(capability, "_", probeTokenUnderscore)
	return name + " rc=" + strconv.Itoa(rc) + " at=" + at.UTC().Format(time.RFC3339)
}

// probeFailures reads the probe_failed tokens of a placement reason. It maps
// each capability to the token's detail (the capability, rc and time), the
// text the trace shows after the prefix.
func probeFailures(reason string) map[string]string {
	var out map[string]string
	for _, tok := range strings.Split(reason, ",") {
		detail, ok := strings.CutPrefix(tok, CapabilityProbeFailed)
		if !ok {
			continue
		}
		encoded, _, _ := strings.Cut(detail, " ")
		if encoded == "" {
			continue
		}
		name := strings.ReplaceAll(encoded, probeTokenUnderscore, "_")
		if out == nil {
			out = map[string]string{}
		}
		out[name] = name + strings.TrimPrefix(detail, encoded)
	}
	return out
}

// probeFailedTokens lists the probe_failed token of each missing capability the
// host declares but whose probe failed. An undeclared capability is missing for
// its own reason and gets no token.
func probeFailedTokens(cfg map[string]any, missing []string, failed map[string]string) []string {
	caps := hostCaps(cfg)
	var out []string
	for _, m := range missing {
		if detail := failed[m]; detail != "" && slices.Contains(caps, m) {
			out = append(out, CapabilityProbeFailed+detail)
		}
	}
	return out
}

// capsOutcome is the placement outcome for a host missing required caps. When a
// probe failed a missing capability it is the probe_failed token(s); otherwise
// it is the legacy wording the caller passes in.
func capsOutcome(legacy string, cfg map[string]any, missing []string, failed map[string]string) string {
	if tokens := probeFailedTokens(cfg, missing, failed); len(tokens) > 0 {
		return strings.Join(tokens, ";")
	}
	return legacy
}

// CapabilityProbes reads [local.capability_probes] from this node's hosts config:
// each capability name to the shell command that proves it. A missing or
// unreadable config means no probes, so the declared tags stand.
func CapabilityProbes() map[string]string {
	c, err := LoadConfig(configPath(io.Discard))
	if err != nil {
		return nil
	}
	return capabilityProbesOf(c.Local)
}

// capabilityProbesOf reads the probe table of a [local] section. validHostFit
// has already refused a malformed table at load, so a value that is not a
// nonempty string is skipped rather than run.
func capabilityProbesOf(local map[string]any) map[string]string {
	table, _ := local["capability_probes"].(map[string]any)
	var out map[string]string
	for name, v := range table {
		command, ok := v.(string)
		if !ok || strings.TrimSpace(command) == "" {
			continue
		}
		if out == nil {
			out = map[string]string{}
		}
		out[name] = command
	}
	return out
}
