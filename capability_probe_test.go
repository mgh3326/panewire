package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Capability probes (hk 7574): a node reports each probe's exit status; a failed,
// fresh report reaches placement as a probe_failed token and refuses nothing
// else; a passing, stale or missing report adds no token; a state change is
// announced once per change.

// A probe that passes and one that fails each report ok and rc. A probe that
// outlives its timeout gives no answer, so on its first run it has no report to
// send and is left out of the list (hk 10590). The timeout is shortened, and the
// sleep is the probe itself, so the timeout is what ends it, not a fixed wait in
// the test.
func TestCapabilityProbePassFailAndTimeoutReportTheirStatus(t *testing.T) {
	previous := capabilityProbeTimeout
	capabilityProbeTimeout = 200 * time.Millisecond
	t.Cleanup(func() { capabilityProbeTimeout = previous })
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	client := &HubClient{
		probeConfig: func() map[string]string {
			return map[string]string{"pass": "exit 0", "fail": "echo no-unity; exit 3", "slow": "sleep 5"}
		},
		now: func() time.Time { return at },
	}
	client.runCapabilityProbePass(t.Context())
	got := client.capabilityProbeReports()
	want := []struct {
		capability string
		ok         bool
		rc         int
	}{
		{"fail", false, 3},
		{"pass", true, 0},
	}
	if len(got) != len(want) {
		t.Fatalf("reports=%+v, want %d", got, len(want))
	}
	for i, w := range want {
		if got[i].Capability != w.capability || got[i].OK != w.ok || got[i].RC != w.rc || !got[i].At.Equal(at) {
			t.Fatalf("report %d = %+v, want %+v at %s", i, got[i], w, at)
		}
	}
}

// A probe whose shell waits on a child leaves no child behind at its timeout:
// the timeout kills the probe's process group, not only its shell (hk 7574).
func TestCapabilityProbeTimeoutKillsItsChildren(t *testing.T) {
	previous := capabilityProbeTimeout
	capabilityProbeTimeout = 500 * time.Millisecond
	t.Cleanup(func() { capabilityProbeTimeout = previous })
	pidFile := filepath.Join(t.TempDir(), "child.pid")
	command := "sleep 30 & echo $! > '" + pidFile + "'; wait"
	if rc, _ := runCapabilityProbeCommand(t.Context(), command); rc != capabilityProbeNoStatus {
		t.Fatalf("rc=%d, want a timeout with no status", rc)
	}
	raw, err := os.ReadFile(pidFile)
	if err != nil {
		t.Fatalf("the probe never started its child: %v", err)
	}
	pid := strings.TrimSpace(string(raw))
	eventually(t, 5*time.Second, "the probe's child to be gone", func() bool {
		out, _ := exec.Command("ps", "-o", "stat=", "-p", pid).Output()
		state := strings.TrimSpace(string(out))
		return state == "" || strings.HasPrefix(state, "Z")
	})
}

// The probe's output is never sent: a failing probe's report carries rc and
// time only, and the node log keeps the output cut to capabilityProbeLogBytes.
func TestCapabilityProbeOutputStaysOnTheNode(t *testing.T) {
	var logged []string
	client := &HubClient{
		probeConfig: func() map[string]string { return map[string]string{"unity": "x"} },
		probeRun: func(context.Context, string) (int, string) {
			return 68, strings.Repeat("secret-looking-output ", 200)
		},
		warn: func(line string) { logged = append(logged, line) },
	}
	client.runCapabilityProbePass(t.Context())
	payload, err := json.Marshal(client.capabilityProbeReports())
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payload), "secret-looking-output") {
		t.Fatalf("report carried output: %s", payload)
	}
	if len(logged) != 1 || len(logged[0]) > capabilityProbeLogBytes+200 {
		t.Fatalf("log=%q, want one bounded line", logged)
	}
}

// The reports ride the heartbeat whatever the platform reports, and a node with
// no probes sends no probe field at all.
func TestCapabilityProbeReportsRideTheHeartbeat(t *testing.T) {
	at := time.Date(2026, 11, 30, 9, 0, 0, 0, time.UTC)
	client := &HubClient{
		jobsInboxRoot: t.TempDir(), assignedJobs: map[string]uint64{}, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{},
		hostLoadCollector:    func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, errors.New("unavailable") },
		hostMemoryCollector:  func(context.Context) (*HubHostMemory, error) { return nil, errors.New("unavailable") },
		hostSignalsCollector: func(context.Context) *HubHostSignals { return nil },
	}
	advertised := &hubClientConnection{}
	advertised.acceptsSignals.Store(true)
	client.signalsPeer.Store(advertised)
	if payload := client.heartbeatEvent(t.Context()).Payload; strings.Contains(string(payload), "host_signals") {
		t.Fatalf("a node with no probes sent host_signals: %s", payload)
	}
	client.probeReports = []HubCapabilityProbe{{Capability: "unity", OK: false, RC: 68, At: at}}
	payload := string(client.heartbeatEvent(t.Context()).Payload)
	if want := `"host_signals":{"capability_probes":[{"capability":"unity","ok":false,"rc":68,"at":"2026-11-30T09:00:00Z"}]}`; !strings.Contains(payload, want) {
		t.Fatalf("payload=%s, want %s", payload, want)
	}
}

// A bad entry costs only itself, and a bad power source costs only the power.
func TestCapabilityProbeWireDecodesLeniently(t *testing.T) {
	raw := json.RawMessage(`{"power_source":"weird","capability_probes":[` +
		`{"capability":"unity","ok":false,"rc":68,"at":"2026-11-30T09:00:00Z"},` +
		`{"capability":"Not Valid","ok":true,"rc":0,"at":"2026-11-30T09:00:00Z"},` +
		`{"capability":"gpu","ok":true,"rc":0},"junk"],"newer_field":1}`)
	got := decodeHubHostSignals(raw)
	if got == nil || got.PowerSource != "" || len(got.CapabilityProbes) != 1 || got.CapabilityProbes[0].Capability != "unity" || got.CapabilityProbes[0].RC != 68 {
		t.Fatalf("decoded=%+v", got)
	}
	if decodeHubHostSignals(json.RawMessage(`{"power_source":"weird"}`)) != nil {
		t.Fatal("a signal with nothing usable must decode to nil")
	}
}

// A report with no ok or rc, a null, or an ok that disagrees with rc is not a
// report: it is dropped, so it cannot clear or set a failure.
func TestCapabilityProbeWireNeedsExplicitStatus(t *testing.T) {
	at := `"at":"2026-11-30T09:00:00Z"`
	raw := json.RawMessage(`[` +
		`{"capability":"unity",` + at + `},` +
		`{"capability":"unity","ok":true,"rc":3,` + at + `},` +
		`{"capability":"gpu","ok":null,"rc":null,` + at + `},` +
		`{"capability":"xcode","ok":false,"rc":68,` + at + `}]`)
	got := decodeHubCapabilityProbes(raw)
	if len(got) != 1 || got[0].Capability != "xcode" || got[0].OK || got[0].RC != 68 {
		t.Fatalf("decoded=%+v, want only the consistent xcode report", got)
	}
}

// The hub puts a probe_failed token in the node's placement reason only for a
// failed report at most two hours old. The host stays accepting either way: the
// token names a capability, it does not refuse the host.
func TestCapabilityProbeFailedReportReachesPlacementAsAToken(t *testing.T) {
	for _, tc := range []struct {
		name  string
		ok    bool
		age   time.Duration
		noRep bool
		token bool
	}{
		{name: "failed and fresh", age: time.Minute, token: true},
		{name: "failed exactly two hours old", age: capabilityProbeMaxAge, token: true},
		{name: "failed and older than two hours", age: capabilityProbeMaxAge + time.Minute},
		{name: "passing and fresh", ok: true, age: time.Minute},
		{name: "no report", noRep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hub, policy, now := powerTestHub(t)
			at := now.Add(-tc.age)
			if !tc.noRep {
				hub.nodes["mac-work"].capabilityProbes = map[string]hubProbeReport{
					"unity": {report: HubCapabilityProbe{Capability: "unity", OK: tc.ok, RC: 68, At: at}, seen: at},
				}
			}
			candidate := powerReason(t, hub, policy, now, "mac-work")
			if !candidate.accepting {
				t.Fatalf("a probe token refused the host: %+v", candidate)
			}
			want := fleet.ProbeFailedToken("unity", 68, at)
			if !tc.token {
				if strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
					t.Fatalf("reason=%q carries a probe token it should not", candidate.Reason)
				}
				return
			}
			if !strings.Contains(candidate.Reason, want) {
				t.Fatalf("reason=%q, want %q", candidate.Reason, want)
			}
		})
	}
}

// A capability named like a refusal does not refuse the host: placement's
// acceptance and usability checks still pass it for work that does not need it.
func TestCapabilityProbeNamedLikeARefusalDoesNotRefuseTheHost(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	hub.nodes["mac-work"].capabilityProbes = map[string]hubProbeReport{
		"not_accepting": {report: HubCapabilityProbe{Capability: "not_accepting", OK: false, RC: 68, At: now.Add(-time.Minute)}, seen: now},
	}
	candidate := powerReason(t, hub, policy, now, "mac-work")
	if !candidate.accepting || !placementUsable(candidate, policy, "hub-only") {
		t.Fatalf("a probe named not_accepting refused the host: reason=%q", candidate.Reason)
	}
	if !strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("reason=%q lost the probe token", candidate.Reason)
	}
}

// The hub ages a failure from its own receipt when the node's clock is ahead, and
// a resend of the same result does not extend it: two hours from first receipt.
func TestCapabilityProbeLifetimeIsFromFirstReceipt(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	failing := func(at time.Time) []HubCapabilityProbe {
		return []HubCapabilityProbe{{Capability: "unity", OK: false, RC: 68, At: at}}
	}
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: failing(now.AddDate(1, 0, 0))}, now)
	hub.mu.Unlock()
	if candidate := powerReason(t, hub, policy, now, "mac-work"); !strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("a failure from a clock a year ahead is not shown at receipt: %q", candidate.Reason)
	}
	// The same result resent an hour later keeps its first receipt.
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: failing(now.AddDate(1, 0, 0))}, now.Add(time.Hour))
	hub.mu.Unlock()
	later := now.Add(capabilityProbeMaxAge + time.Minute)
	if candidate := powerReason(t, hub, policy, now, "mac-work"); !strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("setup: reason=%q", candidate.Reason)
	}
	if candidate := powerReason(t, hub, policy, later, "mac-work"); strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("a resent result extended the failure past two hours from first receipt: %q", candidate.Reason)
	}
}

// Removing a probe from the node's table, or sending a list without its
// capability, does not clear a failure the hub has: the capability keeps its last
// result until it ages out, and a fresh report for it replaces that result.
func TestCapabilityProbeRemovingAProbeKeepsItsFailure(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	beat := func(at time.Time, reports ...HubCapabilityProbe) {
		t.Helper()
		hub.mu.Lock()
		hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: reports}, at)
		hub.mu.Unlock()
	}
	beat(now, HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: now}, HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: now})
	beat(now.Add(10*time.Minute), HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: now.Add(10 * time.Minute)})
	if candidate := powerReason(t, hub, policy, now.Add(10*time.Minute), "mac-work"); !strings.Contains(candidate.Reason, fleet.ProbeFailedToken("unity", 68, now)) {
		t.Fatalf("removing unity from the list cleared its failure: %q", candidate.Reason)
	}
	if candidate := powerReason(t, hub, policy, now.Add(capabilityProbeMaxAge+time.Minute), "mac-work"); strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("a removed probe's failure outlived its two hours: %q", candidate.Reason)
	}
}

// A state change whose relay refuses is kept, and the next heartbeat delivers it
// under the same event id, so a transient inbox failure loses no notice.
func TestCapabilityProbeNoticeSurvivesARelayFailure(t *testing.T) {
	hub, _, now := powerTestHub(t)
	var attempts, delivered []string
	accept := false
	hub.capabilityProbeNotify = func(event hubJobEventPayload) bool {
		if !accept {
			attempts = append(attempts, event.EventID)
			return false
		}
		delivered = append(delivered, event.EventID)
		return true
	}
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: []HubCapabilityProbe{{Capability: "unity", OK: false, RC: 68, At: now}}}, now)
	hub.mu.Unlock()
	hub.noticeCapabilityProbeFlips()
	hub.noticeCapabilityProbeFlips()
	accept = true
	hub.noticeCapabilityProbeFlips()
	hub.noticeCapabilityProbeFlips()
	if len(attempts) != 2 || attempts[0] != attempts[1] {
		t.Fatalf("attempts=%v, want the same event id retried", attempts)
	}
	if len(delivered) != 1 || delivered[0] != attempts[0] {
		t.Fatalf("delivered=%v, want the retried event once", delivered)
	}
	if len(hub.capabilityProbeOutbox) != 0 {
		t.Fatalf("outbox=%d after a durable receipt", len(hub.capabilityProbeOutbox))
	}
}

// A node whose clock runs three hours behind still shows a fresh failure: the
// hub ages it from its own receipt, not from the node's probe time.
func TestCapabilityProbeNodeClockBehindStillRefuses(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: []HubCapabilityProbe{{Capability: "unity", OK: false, RC: 68, At: now.Add(-3 * time.Hour)}}}, now)
	hub.mu.Unlock()
	candidate := powerReason(t, hub, policy, now, "mac-work")
	if !strings.Contains(candidate.Reason, fleet.ProbeFailedToken("unity", 68, now.Add(-3*time.Hour))) {
		t.Fatalf("a failure from a clock three hours behind is not shown at receipt: %q", candidate.Reason)
	}
}

// A failed report is announced on its first failure and on each change, and not
// again while the state holds. A first pass is not announced at all, and a
// heartbeat with no probe list changes nothing.
func TestCapabilityProbeNoticesOnlyStateChanges(t *testing.T) {
	hub, _, now := powerTestHub(t, "mac-work")
	var events []hubJobEventPayload
	hub.capabilityProbeNotify = func(event hubJobEventPayload) bool { events = append(events, event); return true }
	beat := func(machine string, ok bool, rc int) {
		t.Helper()
		hub.mu.Lock()
		hub.observeHostSignalsLocked(hub.nodes[machine], &HubHostSignals{CapabilityProbes: []HubCapabilityProbe{{Capability: "unity", OK: ok, RC: rc, At: now}}}, now)
		hub.mu.Unlock()
		hub.noticeCapabilityProbeFlips()
	}
	for _, step := range []struct {
		name    string
		machine string
		ok      bool
		rc      int
		total   int
	}{
		{"first pass is not announced", "mac-work", true, 0, 0},
		{"pass to fail is announced", "mac-work", false, 68, 1},
		{"repeated fail is not announced", "mac-work", false, 68, 1},
		{"fail to pass is announced", "mac-work", true, 0, 2},
		{"repeated pass is not announced", "mac-work", true, 0, 2},
		{"another node's first fail is announced", "desktop", false, 3, 3},
		{"and fail to pass again is announced", "mac-work", false, 68, 4},
	} {
		beat(step.machine, step.ok, step.rc)
		if len(events) != step.total {
			t.Fatalf("%s: %d notices, want %d", step.name, len(events), step.total)
		}
	}
	first := events[0]
	if first.OwnerLane != defaultCapabilityProbeLane || first.NotifyType != "info" || !strings.Contains(first.Text, "host=mac-work capability=unity state=fail rc=68") {
		t.Fatalf("notice=%+v", first)
	}
	// A heartbeat that sends no probe list keeps the last reports, so the failed
	// token still stands.
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{PowerSource: powerSourceAC}, now)
	kept := hub.nodes["mac-work"].capabilityProbes["unity"].report
	hub.mu.Unlock()
	if kept.OK || kept.RC != 68 {
		t.Fatalf("a heartbeat without probes changed the report: %+v", kept)
	}
}

// A probed host outside the policy's machines is a probe-only view: its failure
// reaches the fleet's capability check, and the policy decision never picks it.
func TestCapabilityProbeOutsidePolicyIsAProbeOnlyView(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	hub.connect("far", "test", "fixture", &hubAgent{}, true)
	far := hub.nodes["far"]
	far.connectedSince = now.Add(-time.Hour)
	at := now.Add(-time.Minute)
	far.capabilityProbes = map[string]hubProbeReport{
		"unity": {report: HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: at}, seen: now},
	}
	views := hub.probeOnlyCandidates(policy, now)
	if len(views) != 1 || views[0].Machine != "far" || !views[0].Connected ||
		!strings.Contains(views[0].Reason, fleet.ProbeOnlyToken) || !strings.Contains(views[0].Reason, fleet.ProbeFailedToken("unity", 68, at)) {
		t.Fatalf("probe-only views=%+v", views)
	}
	decision := hub.makePlacement(policy, placementMetrics{}, "hub-only", now)
	if decision.Decision == "far" {
		t.Fatalf("the policy decision picked the probe-only host")
	}
	for _, c := range decision.Candidates {
		if c.Machine == "far" {
			t.Fatalf("the policy decision carried the probe-only host: %+v", c)
		}
	}
	hub.placementPolicy = policy
	hub.now = func() time.Time { return now }
	result := hub.placement(t.Context(), "worker", "", "unity")
	if result.Decision == "far" {
		t.Fatalf("the tagged decision picked the probe-only host")
	}
	carried := false
	for _, c := range result.Candidates {
		if c.Machine == "far" && strings.Contains(c.Reason, fleet.ProbeFailedToken("unity", 68, at)) {
			carried = true
		}
	}
	if !carried {
		t.Fatalf("the placement answer did not carry the probe-only failure: %+v", result.Candidates)
	}
}

// A probed node outside the policy keeps a probe-only view while its probes pass,
// so the fleet's entry for it is refreshed each cycle and does not freeze at an
// old failure.
func TestCapabilityProbeOnlyViewStaysWhileAProbePasses(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	hub.connect("far", "test", "fixture", &hubAgent{}, true)
	hub.nodes["far"].capabilityProbes = map[string]hubProbeReport{
		"unity": {report: HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: now}, seen: now},
	}
	views := hub.probeOnlyCandidates(policy, now)
	if len(views) != 1 || views[0].Machine != "far" || views[0].Reason != fleet.ProbeOnlyToken {
		t.Fatalf("probe-only views=%+v, want far with the bare probe_only token", views)
	}
}

// A notice relay that blocks does not hold the heartbeat: the delivery runs in
// the background, and the heartbeat returns at once.
func TestCapabilityProbeNoticeDoesNotBlockTheHeartbeat(t *testing.T) {
	hub, _, now := powerTestHub(t)
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	reached := make(chan struct{}, 1)
	hub.capabilityProbeNotify = func(hubJobEventPayload) bool {
		select {
		case reached <- struct{}{}:
		default:
		}
		<-release
		return true
	}
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: []HubCapabilityProbe{{Capability: "unity", OK: false, RC: 68, At: now}}}, now)
	hub.mu.Unlock()
	returned := make(chan struct{})
	go func() {
		hub.startCapabilityProbeNotices()
		close(returned)
	}()
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("a heartbeat waited on the notice relay")
	}
	eventually(t, 5*time.Second, "the notice to reach the relay", func() bool {
		select {
		case <-reached:
			return true
		default:
			return false
		}
	})
}

// A probed node outside the policy that disconnects keeps its fresh failure in
// its view, marked not connected: the host is the one that cannot re-prove the
// capability, so the tag is still refused for it.
func TestCapabilityProbeOnlyViewCoversADisconnectedNode(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	hub.connect("far", "test", "fixture", &hubAgent{}, true)
	far := hub.nodes["far"]
	far.agent, far.state = nil, "disconnected"
	at := now.Add(-time.Minute)
	far.capabilityProbes = map[string]hubProbeReport{
		"unity": {report: HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: at}, seen: now},
	}
	views := hub.probeOnlyCandidates(policy, now)
	if len(views) != 1 || views[0].Machine != "far" || views[0].Connected || !strings.Contains(views[0].Reason, fleet.ProbeFailedToken("unity", 68, at)) {
		t.Fatalf("disconnected probe-only views=%+v", views)
	}
}

// A failure that ages out and comes back is a new transition: it is announced
// again, while a repeat of the same failure inside its window is not.
func TestCapabilityProbeFailureAfterExpiryIsAnnouncedAgain(t *testing.T) {
	hub, _, now := powerTestHub(t)
	var events []hubJobEventPayload
	hub.capabilityProbeNotify = func(event hubJobEventPayload) bool { events = append(events, event); return true }
	beat := func(at time.Time, reports ...HubCapabilityProbe) {
		t.Helper()
		hub.mu.Lock()
		hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: reports}, at)
		hub.mu.Unlock()
		hub.noticeCapabilityProbeFlips()
	}
	fail := func(at time.Time) HubCapabilityProbe {
		return HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: at}
	}
	beat(now, fail(now))
	beat(now.Add(time.Minute), fail(now))
	if len(events) != 1 {
		t.Fatalf("notices=%d after a failure and its repeat, want 1", len(events))
	}
	// Two hours on, the node reports another probe only: unity has aged out.
	later := now.Add(capabilityProbeMaxAge + time.Hour)
	beat(later, HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: later})
	beat(later.Add(time.Minute), fail(later.Add(time.Minute)))
	if len(events) != 2 {
		t.Fatalf("notices=%d after the failure came back, want 2", len(events))
	}
}

// probeFixtureStart is the fixture clock's first reading.
var probeFixtureStart = time.Date(2026, 12, 25, 9, 0, 0, 0, time.UTC)

// probeFixture is a node client whose table, exit statuses and clock are the
// test's own. Its probes run on the calling goroutine, one pass at a time.
type probeFixture struct {
	t      *testing.T
	client *HubClient
	clock  time.Time
	table  map[string]string
	rc     map[string]int // the exit status each command returns
	output string
	warns  []string
	infos  []string
}

func newProbeFixture(t *testing.T, table map[string]string) *probeFixture {
	t.Helper()
	f := &probeFixture{t: t, clock: probeFixtureStart, table: table, rc: map[string]int{}}
	f.client = &HubClient{
		probeConfig: func() map[string]string { return f.table },
		probeRun:    f.runProbe,
		now:         func() time.Time { return f.clock },
		warn:        func(line string) { f.warns = append(f.warns, line) },
		info:        func(line string) { f.infos = append(f.infos, line) },
	}
	return f
}

func (f *probeFixture) runProbe(_ context.Context, command string) (int, string) {
	return f.rc[command], f.output
}

func (f *probeFixture) pass() {
	f.t.Helper()
	f.client.runCapabilityProbePass(f.t.Context())
}

// probeFixtureAt is the fixture clock's reading the given number of minutes after its start.
func probeFixtureAt(minutes int) time.Time {
	return probeFixtureStart.Add(time.Duration(minutes) * time.Minute)
}

// requireReports fails unless the reports are exactly want, in order.
func requireReports(t *testing.T, got []HubCapabilityProbe, want ...HubCapabilityProbe) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("reports=%+v, want %+v", got, want)
	}
	for i := range want {
		if got[i].Capability != want[i].Capability || got[i].OK != want[i].OK || got[i].RC != want[i].RC || !got[i].At.Equal(want[i].At) {
			t.Fatalf("reports=%+v, want %+v", got, want)
		}
	}
}

// An answer that passes, then no answers (75 and -1): the report is still the
// first pass, with its own time (hk 10590).
func TestCapabilityProbeNoAnswerKeepsTheLastAnswer(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 0
	f.pass()
	f.clock = probeFixtureAt(30)
	f.rc["probe unity"] = -1
	f.pass()
	f.clock = probeFixtureAt(60)
	f.rc["probe unity"] = 75
	f.pass()
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: probeFixtureAt(0)})
}

// A failing answer, then no answer: the report stays the failure with its own
// rc and time.
func TestCapabilityProbeNoAnswerKeepsAFailure(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 68
	f.pass()
	f.clock = probeFixtureAt(30)
	f.rc["probe unity"] = -1
	f.pass()
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: probeFixtureAt(0)})
}

// A probe with no answer on its first run has no report: the capability is left
// out, and with no other capability the list is nil.
func TestCapabilityProbeNoAnswerOnTheFirstRunSendsNoReport(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 75
	f.pass()
	if got := f.client.capabilityProbeReports(); got != nil {
		t.Fatalf("reports=%+v, want none", got)
	}
}

// An answer refuses at once: a passing report followed by a failing answer is
// the failure in that same pass.
func TestCapabilityProbeAnswerReplacesAtOnce(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 0
	f.pass()
	f.clock = probeFixtureAt(30)
	f.rc["probe unity"] = 68
	f.pass()
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: probeFixtureAt(30)})
}

// A probe silent from its first run keeps no report for 55 minutes, and at the
// hour reports a failure with that run's rc and time. Each further no answer sends
// the failure again with its own time. An answer ends the streak at once, and a
// second streak starts its own hour.
func TestCapabilityProbeStreakBecomesAFailureAtOneHour(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	silent := func(minutes, rc int) {
		f.clock = probeFixtureAt(minutes)
		f.rc["probe unity"] = rc
		f.pass()
	}
	silent(0, 75)
	silent(55, 75)
	requireReports(t, f.client.capabilityProbeReports())
	silent(60, 75)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 75, At: probeFixtureAt(60)})
	silent(65, -1)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: -1, At: probeFixtureAt(65)})
	silent(70, 0)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: probeFixtureAt(70)})
	silent(75, 75)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: probeFixtureAt(70)})
	silent(130, 75)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: probeFixtureAt(70)})
	silent(135, 75)
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 75, At: probeFixtureAt(135)})
}

// The 5-minute tick runs only the capabilities in a no-answer streak, and an
// answer ends the streak: the next 5-minute tick runs nothing, and the 30-minute
// pass runs every probe. The ticks are fake. Each probe reports its run before
// the next tick is taken, so the runs come in the order of the ticks.
func TestCapabilityProbeStreakTicksRunOnlyTheStreak(t *testing.T) {
	var aRC atomic.Int32
	aRC.Store(75)
	ran := make(chan string, 16)
	probeTicks := make(chan time.Time)
	streakTicks := make(chan time.Time)
	client := &HubClient{
		probeConfig: func() map[string]string { return map[string]string{"a": "probe a", "b": "probe b"} },
		probeRun: func(_ context.Context, command string) (int, string) {
			rc := 0
			if command == "probe a" {
				rc = int(aRC.Load())
			}
			ran <- command
			return rc, ""
		},
		now:              func() time.Time { return probeFixtureStart },
		probeTicks:       probeTicks,
		probeStreakTicks: streakTicks,
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go client.runCapabilityProbes(ctx)
	expectRuns := func(want ...string) {
		t.Helper()
		for _, w := range want {
			select {
			case got := <-ran:
				if got != w {
					t.Fatalf("ran %q, want %q", got, w)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("no probe ran, want %q", w)
			}
		}
	}
	expectRuns("probe a", "probe b") // the start pass runs both; A gives no answer and starts a streak
	streakTicks <- probeFixtureStart
	expectRuns("probe a") // the 5-minute tick runs A alone
	aRC.Store(0)
	streakTicks <- probeFixtureStart
	expectRuns("probe a")            // A answers, which ends its streak
	streakTicks <- probeFixtureStart // nothing is in a streak now, so this tick runs nothing
	probeTicks <- probeFixtureStart
	expectRuns("probe a", "probe b") // the 30-minute pass runs both
}

// A probe removed from the table, or given another command, loses its kept report
// and its streak at the next pass. A new streak starts its own hour.
func TestCapabilityProbeRemovedOrChangedProbeLosesItsState(t *testing.T) {
	t.Run("removed", func(t *testing.T) {
		f := newProbeFixture(t, map[string]string{"unity": "probe unity", "gpu": "probe gpu"})
		f.rc["probe unity"] = 75
		f.rc["probe gpu"] = 0
		f.pass()
		f.clock = probeFixtureAt(30)
		delete(f.table, "unity")
		f.pass()
		requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: probeFixtureAt(30)})
		f.clock = probeFixtureAt(35)
		f.table["unity"] = "probe unity"
		f.pass()
		f.clock = probeFixtureAt(60)
		f.pass()
		requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: probeFixtureAt(60)})
		f.clock = probeFixtureAt(95)
		f.pass()
		requireReports(t, f.client.capabilityProbeReports(),
			HubCapabilityProbe{Capability: "gpu", OK: true, RC: 0, At: probeFixtureAt(95)},
			HubCapabilityProbe{Capability: "unity", OK: false, RC: 75, At: probeFixtureAt(95)})
	})
	t.Run("changed command", func(t *testing.T) {
		f := newProbeFixture(t, map[string]string{"unity": "probe unity 1"})
		f.rc["probe unity 1"] = 68
		f.rc["probe unity 2"] = 75
		f.pass()
		f.clock = probeFixtureAt(30)
		f.table["unity"] = "probe unity 2"
		f.pass()
		requireReports(t, f.client.capabilityProbeReports())
		f.clock = probeFixtureAt(60)
		f.pass()
		requireReports(t, f.client.capabilityProbeReports())
		f.clock = probeFixtureAt(90)
		f.pass()
		requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 75, At: probeFixtureAt(90)})
	})
}

// A pass whose context ends while a probe runs changes nothing and logs nothing,
// whether that probe answers or not. A later answer then finds no streak to end.
func TestCapabilityProbeCutPassChangesNothing(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 68
	f.pass()
	warned := len(f.warns)
	for _, rc := range []int{0, 75} {
		ctx, cancel := context.WithCancel(f.t.Context())
		f.clock = probeFixtureAt(30)
		f.client.probeRun = func(context.Context, string) (int, string) {
			cancel()
			return rc, "cut"
		}
		f.client.runCapabilityProbePass(ctx)
		cancel()
		requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: false, RC: 68, At: probeFixtureAt(0)})
		if len(f.warns) != warned || len(f.infos) != 0 {
			t.Fatalf("rc %d in a cut pass logged warns=%q infos=%q", rc, f.warns[warned:], f.infos)
		}
	}
	f.client.probeRun = f.runProbe
	f.clock = probeFixtureAt(60)
	f.rc["probe unity"] = 0
	f.pass()
	requireReports(t, f.client.capabilityProbeReports(), HubCapabilityProbe{Capability: "unity", OK: true, RC: 0, At: probeFixtureAt(60)})
	if len(f.infos) != 0 {
		t.Fatalf("a cut no-answer run started a streak that the answer ended: infos=%q", f.infos)
	}
}

// Thirteen no answers, five minutes apart, from the first at the start to the
// thirteenth an hour on, log two WARN lines: the streak's start, and its failure at
// the bound. The answer that ends the streak logs one INFO line.
func TestCapabilityProbeStreakLogsItsStartBoundAndEnd(t *testing.T) {
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.rc["probe unity"] = 75
	f.output = "licensing client timed out"
	for k := range 13 {
		f.clock = probeFixtureAt(5 * k)
		f.pass()
	}
	if len(f.warns) != 2 || len(f.infos) != 0 {
		t.Fatalf("warns=%q infos=%q, want two warns and no info", f.warns, f.infos)
	}
	f.clock = probeFixtureAt(65)
	f.rc["probe unity"] = 0
	f.pass()
	if len(f.warns) != 2 || len(f.infos) != 1 || !strings.Contains(f.infos[0], "capability=unity") || !strings.Contains(f.infos[0], "ok=true") {
		t.Fatalf("warns=%q infos=%q, want two warns and one info for unity ok=true", f.warns, f.infos)
	}
}

// A passing report, then the kept report resent by a node that gives no answer:
// the hub queues no announcement and gives no probe_failed reason.
func TestCapabilityProbeKeptReportResentIsNotAnnounced(t *testing.T) {
	hub, policy, now := powerTestHub(t)
	f := newProbeFixture(t, map[string]string{"unity": "probe unity"})
	f.clock = now
	f.rc["probe unity"] = 0
	f.pass()
	first := f.client.capabilityProbeReports()
	f.clock = now.Add(30 * time.Minute)
	f.rc["probe unity"] = -1
	f.pass()
	resent := f.client.capabilityProbeReports()
	var events []hubJobEventPayload
	hub.capabilityProbeNotify = func(event hubJobEventPayload) bool { events = append(events, event); return true }
	hub.mu.Lock()
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: first}, now)
	hub.observeHostSignalsLocked(hub.nodes["mac-work"], &HubHostSignals{CapabilityProbes: resent}, now.Add(30*time.Minute))
	hub.mu.Unlock()
	hub.noticeCapabilityProbeFlips()
	if len(events) != 0 || len(hub.capabilityProbeOutbox) != 0 {
		t.Fatalf("a resent pass queued %d announcements, outbox=%d", len(events), len(hub.capabilityProbeOutbox))
	}
	if candidate := powerReason(t, hub, policy, now.Add(30*time.Minute), "mac-work"); strings.Contains(candidate.Reason, fleet.CapabilityProbeFailed) {
		t.Fatalf("reason=%q carries a probe_failed token for a passing probe", candidate.Reason)
	}
}
