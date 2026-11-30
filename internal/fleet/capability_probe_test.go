package fleet

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// A declared capability whose probe failed counts as missing for that host, with
// the probe_failed detail in the placement trace. A passing or unreported
// capability is unchanged, and a host with no probes behaves as before (hk 7574).
func TestCapabilityProbeFailureMakesADeclaredCapMissing(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	reason := "available," + ProbeFailedToken("unity", 68, at)
	failed := probeFailures(reason)
	cfg := map[string]any{"tags": []any{"unity", "macos"}}

	if got := missingCaps(cfg, []string{"unity"}, failed); !reflect.DeepEqual(got, []string{"unity"}) {
		t.Fatalf("missing=%v, want the failed unity", got)
	}
	if got := missingCaps(cfg, []string{"macos"}, failed); len(got) != 0 {
		t.Fatalf("missing=%v for a capability whose probe passed or was never run", got)
	}
	want := "probe_failed:unity rc=68 at=2026-11-30T09:00:00Z"
	if got := capsOutcome("missing_tags:unity", cfg, []string{"unity"}, failed); got != want {
		t.Fatalf("outcome=%q, want %q", got, want)
	}
	if tokens := probeFailedTokens(cfg, []string{"unity"}, failed); !reflect.DeepEqual(tokens, []string{want}) {
		t.Fatalf("tokens=%v", tokens)
	}
	// The same failure on a host that does not declare the capability is missing
	// for its own reason, with no probe wording.
	undeclared := map[string]any{"tags": []any{"macos"}}
	if got := capsOutcome("missing_tags:unity", undeclared, []string{"unity"}, failed); got != "missing_tags:unity" {
		t.Fatalf("undeclared outcome=%q, want the legacy wording", got)
	}
	// Back-compatible: a host with no probe reports is judged on its declared tags.
	if got := missingCaps(cfg, []string{"unity"}, nil); len(got) != 0 {
		t.Fatalf("no reports: missing=%v, want the declared tag to stand", got)
	}
	if got := capsOutcome("missing_tags:unity", cfg, []string{"unity"}, nil); got != "missing_tags:unity" {
		t.Fatalf("no reports: outcome=%q", got)
	}
}

// The trace row names the probe that refused the host.
func TestCapabilityProbeShowsInThePlacementTrace(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	cfg := map[string]any{"tags": []any{"unity"}}
	trace := hostTrace{host: selHost{name: "mac-personal", cfg: cfg, probeFailed: probeFailures(ProbeFailedToken("unity", 68, at))}, missing: []string{"unity"}, outcome: "probe_failed:unity rc=68 at=2026-11-30T09:00:00Z"}
	row := trace.record()
	if row["caps_match"] != false {
		t.Fatalf("caps_match=%v, want false", row["caps_match"])
	}
	if got := row["probe_failed"]; !reflect.DeepEqual(got, []string{"probe_failed:unity rc=68 at=2026-11-30T09:00:00Z"}) {
		t.Fatalf("probe_failed=%v", got)
	}
}

// A capability named like a refusal must not spell one in the reason: the token
// stays out of the not_accepting vocabulary, and the trace shows the real name.
func TestCapabilityProbeTokenNeverReadsAsARefusal(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	token := ProbeFailedToken("not_accepting", 68, at)
	if strings.Contains(token, "not_accepting") {
		t.Fatalf("token %q spells a refusal", token)
	}
	failed := probeFailures("available," + token)
	if failed["not_accepting"] != "not_accepting rc=68 at=2026-11-30T09:00:00Z" {
		t.Fatalf("failures=%v", failed)
	}
	cfg := map[string]any{"tags": []any{"not_accepting"}}
	if got := capsOutcome("missing_tags:not_accepting", cfg, []string{"not_accepting"}, failed); got != "probe_failed:not_accepting rc=68 at=2026-11-30T09:00:00Z" {
		t.Fatalf("outcome=%q", got)
	}
}

// A token the hub wrote must read back to the same capability, and a reason
// without one reads as no failures.
func TestProbeFailuresReadsOnlyTheProbeTokens(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	got := probeFailures("available,not_accepting(on_battery)," + ProbeFailedToken("unity", 68, at) + "," + ProbeFailedToken("gpu", -1, at))
	if got["unity"] != "unity rc=68 at=2026-11-30T09:00:00Z" || got["gpu"] != "gpu rc=-1 at=2026-11-30T09:00:00Z" || len(got) != 2 {
		t.Fatalf("failures=%v", got)
	}
	if probeFailures("available,not_accepting(on_battery)") != nil {
		t.Fatal("a reason with no probe token must read as no failures")
	}
}

// capability_probes is read from [local] only, and each entry must name a
// tag-form capability and carry a nonempty command.
func TestCapabilityProbeConfigIsValidatedOnLocalOnly(t *testing.T) {
	valid := map[string]any{"capability_probes": map[string]any{"unity": "/usr/bin/true"}}
	if err := validHostFit(valid, "local"); err != nil {
		t.Fatalf("valid probe table refused: %v", err)
	}
	for _, tc := range []struct {
		name string
		key  string
		h    map[string]any
	}{
		{"not a table", "local", map[string]any{"capability_probes": "unity"}},
		{"empty command", "local", map[string]any{"capability_probes": map[string]any{"unity": "  "}}},
		{"non-string command", "local", map[string]any{"capability_probes": map[string]any{"unity": 1}}},
		{"invalid name", "local", map[string]any{"capability_probes": map[string]any{"Unity Pro": "true"}}},
		{"under a hosts table", "hosts.mac-work", valid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := validHostFit(tc.h, tc.key); err == nil {
				t.Fatalf("%s accepted", tc.name)
			}
		})
	}
}

// The node reads only the commands that are nonempty strings; a malformed entry
// is never run.
func TestCapabilityProbesOfReadsOnlyRunnableEntries(t *testing.T) {
	got := capabilityProbesOf(map[string]any{"capability_probes": map[string]any{"unity": "/usr/bin/true", "gpu": "", "xcode": 3}})
	if !reflect.DeepEqual(got, map[string]string{"unity": "/usr/bin/true"}) {
		t.Fatalf("probes=%v", got)
	}
	if capabilityProbesOf(map[string]any{}) != nil {
		t.Fatal("no table must read as no probes")
	}
}

// A probe-only view is read for its probe failure, and it never counts as a host
// the placement answer reports on. A configured host outside the policy's
// machines with a fresh failed unity probe is refused for --tags unity.
func TestCapabilityProbeOnlyViewRefusesTheTagAndNothingElse(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	raw := `{"decision":null,"candidates":[{"machine":"far","connected":true,"reason":"probe_only,` + ProbeFailedToken("unity", 68, at) + `"}]}`
	views, err := parseHubHosts(raw)
	if err != nil || len(views) != 1 || !views[0].ProbeOnly {
		t.Fatalf("views=%+v err=%v", views, err)
	}
	hub := map[string]HostView{}
	for _, v := range views {
		hub[v.Name] = v
	}
	if _, reported := reportedHostView(hub, "far"); reported {
		t.Fatal("a probe-only view counted as a reported host")
	}
	cfg := map[string]any{"tags": []any{"unity"}}
	failed := probeFailures(hub["far"].Reason)
	if got := missingCaps(cfg, []string{"unity"}, failed); !reflect.DeepEqual(got, []string{"unity"}) {
		t.Fatalf("missing=%v, want the failed unity refused", got)
	}
	if got := capsOutcome("missing_tags:unity", cfg, []string{"unity"}, failed); got != "probe_failed:unity rc=68 at=2026-11-30T09:00:00Z" {
		t.Fatalf("outcome=%q", got)
	}
}
