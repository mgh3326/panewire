package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/hkcred"
)

const readinessHerdrStatus = `pi: not installed (/Users/someone/.pi/agent/extensions/herdr-agent-state.ts)
omp: current (v10) (/Users/someone/.omp/agent/extensions/herdr-omp-agent-state.ts)
claude: current (v11) (/Users/someone/.claude/hooks/herdr-agent-state.sh)
codex: outdated (v8) (/Users/someone/.codex/herdr-agent-state.sh)
devin: not installed (/Users/someone/.config/devin/herdr-agent-state.sh)
antigravity-cli: current (v4) (/Users/someone/.gemini/config/hooks/herdr-agent-state.sh)
`

// readinessFakes answers the probe from a table: which binaries exist and what
// they print. The outputs carry text a report must never repeat.
func readinessFakes(installed map[string]string) nodeReadinessDeps {
	return nodeReadinessDeps{
		lookPath: func(name string) (string, error) {
			if _, ok := installed[name]; ok {
				return "/opt/fake/bin/" + name, nil
			}
			return "", errors.New("not found")
		},
		run: func(_ context.Context, name string, args ...string) ([]byte, error) {
			if name == "herdr" {
				return []byte(readinessHerdrStatus), nil
			}
			base := filepath.Base(name)
			out, ok := installed[base]
			if !ok {
				return nil, errors.New("not found")
			}
			return []byte(out), nil
		},
		listDir:     func(string) []string { return nil },
		envReadable: func(string) bool { return true },
	}
}

func readinessClient(t *testing.T, spawnJSON string, deps nodeReadinessDeps) *HubClient {
	t.Helper()
	path := filepath.Join(t.TempDir(), "spawn.json")
	if spawnJSON != "" {
		if err := os.WriteFile(path, []byte(spawnJSON), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	return &HubClient{spawnConfigPath: path, readinessDeps: deps, now: func() time.Time { return now }, assignedJobs: map[string]uint64{}, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{}}
}

func TestCollectReadinessFromFakes(t *testing.T) {
	workRoot := t.TempDir()
	client := readinessClient(t, `{"cwd_map":{"panewire":"/srv/secret-place/panewire","other":"/srv/other"},"workspace":"workers","herdr_session":"main","enabled":true,"work_root":"`+workRoot+`","handoffkeep_env":"/home/someone/secret.env"}`, readinessFakes(map[string]string{
		"claude": "2.1.5 (Claude Code) token=SECRET-TOKEN\nthe screen reads: trust this folder?",
		"codex":  "codex-cli 0.166.0",
		"go":     "go version go1.26.1 darwin/arm64",
		"bun":    "1.2.3",
	}))
	client.noteQuotaAccount("claude", "claude:0123456789abcdef")
	client.noteQuotaAccount("codex", "") // pacelever refresh failed
	client.readiness.dialogs = map[string]dialogMark{"codex": {marker: fleet.DialogCodexHooksReview, at: client.nowUTC().Add(-time.Minute)}}
	report := client.collectReadiness(t.Context())

	claude, codex, omp := report.Harnesses["claude"], report.Harnesses["codex"], report.Harnesses["omp"]
	if !claude.Installed || claude.Version != "2.1.5" || !claude.HerdrIntegration || claude.Login != fleet.ReadinessLoginPresent || claude.Account != "claude:0123456789abcdef" || claude.Dialog != "" {
		t.Errorf("claude=%+v", claude)
	}
	if !codex.Installed || codex.Version != "0.166.0" || codex.HerdrIntegration || codex.Login != fleet.ReadinessLoginMissing || codex.Dialog != fleet.DialogCodexHooksReview {
		t.Errorf("codex=%+v", codex)
	}
	if omp.Installed || omp.Login != fleet.ReadinessLoginUnknown || !report.Harnesses["cmd"].Installed {
		t.Errorf("omp=%+v cmd=%+v", omp, report.Harnesses["cmd"])
	}
	if report.Toolchains["go"] != "1.26.1" || report.Toolchains["bun"] != "1.2.3" || len(report.Toolchains) != 2 {
		t.Errorf("toolchains=%v", report.Toolchains)
	}
	if strings.Join(report.Repos, ",") != "other,panewire" || !report.Brief.HandoffkeepEnv {
		t.Errorf("repos=%v brief=%+v", report.Repos, report.Brief)
	}
	if report.Config != (fleet.ReadinessConfig{Source: fleet.ReadinessConfigFile, Workspace: "workers", HerdrSession: fleet.ReadinessConfigCustom, WorkRoot: true}) {
		t.Errorf("config=%+v", report.Config)
	}
	for _, kind := range fleet.ReadinessKinds {
		if _, ok := report.Harnesses[kind]; !ok {
			t.Errorf("kind %s missing from the report", kind)
		}
	}

	// What the node reads must not travel: no credential, no path, no file
	// contents, no screen text.
	encoded := readinessJSON(report)
	for _, leak := range []string{"SECRET", "secret", "screen", "trust this", "/srv", "/home", "/Users", "someone", workRoot, "hooks/herdr", "token="} {
		if strings.Contains(encoded, leak) {
			t.Errorf("the report carries %q: %s", leak, encoded)
		}
	}
	if sanitized, _ := json.Marshal(sanitizeReadiness(*report)); string(sanitized) != encoded {
		t.Errorf("the hub would change a well-formed report:\nnode: %s\nhub:  %s", encoded, sanitized)
	}
}

func TestCollectReadinessBriefNeedsAReadableEnv(t *testing.T) {
	deps := readinessFakes(nil)
	deps.envReadable = func(string) bool { return false }
	client := readinessClient(t, `{"cwd_map":{},"workspace":"w","herdr_session":"s","enabled":true,"handoffkeep_env":"/x/env"}`, deps)
	if report := client.collectReadiness(t.Context()); report.Brief.HandoffkeepEnv {
		t.Fatal("an unreadable env reported as readable")
	}
	client = readinessClient(t, `{"cwd_map":{},"workspace":"w","herdr_session":"s","enabled":true}`, readinessFakes(nil))
	if report := client.collectReadiness(t.Context()); report.Brief.HandoffkeepEnv {
		t.Fatal("no handoffkeep_env reported as readable")
	}
}

func TestCollectReadinessWithARefusedSpawnConfigOffersNothing(t *testing.T) {
	client := readinessClient(t, `{"cwd_map":{"a":"/x"},"workspace":"w","herdr_session":"s","enabled":false}`, readinessFakes(nil))
	report := client.collectReadiness(t.Context())
	if len(report.Repos) != 0 || report.Brief.HandoffkeepEnv || report.Config.Source != fleet.ReadinessConfigFile {
		t.Fatalf("report=%+v", report)
	}
}

// spawn.json is optional at its default path: the node runs on defaults and
// reports the effective config.
func TestSpawnConfigOptionalAtTheDefaultPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	workRoot := filepath.Join(home, "work")
	if err := os.MkdirAll(filepath.Join(workRoot, "panewire"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(workRoot, "not a repo key"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(t.TempDir(), filepath.Join(workRoot, "linked")); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{spawnConfigPath: defaultHubSpawnConfigPath(""), spawnConfigDefault: true, readinessDeps: readinessFakes(nil)}
	config, defaults, err := client.resolveHubSpawnConfig()
	if err != nil || !defaults || config.Workspace != "workers" || config.HERDRSession != "default" || config.WorkRoot != workRoot || config.HandoffkeepEnv != hkcred.PathIn(home) || !config.Enabled {
		t.Fatalf("config=%+v defaults=%t err=%v", config, defaults, err)
	}
	client.readinessDeps.listDir = func(dir string) []string {
		entries, _ := os.ReadDir(dir)
		var names []string
		for _, entry := range entries {
			names = append(names, entry.Name())
		}
		return names
	}
	report := client.collectReadiness(t.Context())
	if report.Config.Source != fleet.ReadinessConfigDefault || !report.Config.WorkRoot || strings.Join(report.Repos, ",") != "panewire" {
		t.Fatalf("report=%+v", report)
	}
	if strings.Contains(readinessJSON(report), home) {
		t.Fatalf("the report carries the home path: %s", readinessJSON(report))
	}
	// A node on defaults finds a repo under its work root; a symlink or a
	// missing directory is unmapped.
	for key, want := range map[string]bool{"panewire": true, "missing": false, "linked": false, "Bad Key": false} {
		message := hubOutboundMessage{RequestID: t14RequestID(200), CWDKey: key, BriefInline: "b", WaitSeconds: 1}
		client.spawnEngine = func(_ context.Context, dir fleet.LaunchDir, _, _, _, _ string, _ time.Time, _ []string) (*hubSpawnOutput, fleet.Execution) {
			cwd := dir.Path
			if cwd != filepath.Join(workRoot, "panewire") {
				t.Errorf("engine cwd=%s", cwd)
			}
			return &hubSpawnOutput{}, fleet.Execution{}
		}
		result := client.runHubSpawn(t.Context(), message)
		if unmapped := result.Error == "cwd_unmapped"; unmapped == want {
			t.Errorf("%s: result=%+v", key, result)
		}
	}
	// An explicitly configured path that is missing stays a refusal.
	explicit := &HubClient{spawnConfigPath: filepath.Join(t.TempDir(), "missing.json")}
	if _, _, err := explicit.resolveHubSpawnConfig(); err == nil || !strings.Contains(err.Error(), "config_missing") {
		t.Fatalf("explicit missing path: %v", err)
	}
	// A present but invalid file is never replaced by defaults.
	bad := filepath.Join(t.TempDir(), "spawn.json")
	if err := os.WriteFile(bad, []byte(`{"enabled":false}`), 0o600); err != nil {
		t.Fatal(err)
	}
	invalid := &HubClient{spawnConfigPath: bad, spawnConfigDefault: true}
	if _, defaults, err := invalid.resolveHubSpawnConfig(); err == nil || defaults {
		t.Fatalf("invalid file: defaults=%t err=%v", defaults, err)
	}
}

func heartbeatReadiness(t *testing.T, client *HubClient) *fleet.Readiness {
	t.Helper()
	var payload struct {
		Readiness *fleet.Readiness `json:"readiness"`
	}
	if err := json.Unmarshal(client.heartbeatEvent(t.Context()).Payload, &payload); err != nil {
		t.Fatal(err)
	}
	return payload.Readiness
}

func readinessHeartbeatClient(t *testing.T, collector func(context.Context) *fleet.Readiness) (*HubClient, *hubClientConnection, *time.Time) {
	t.Helper()
	now := time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC)
	client := &HubClient{
		jobsInboxRoot: t.TempDir(), assignedJobs: map[string]uint64{}, completedJobs: map[string]uint64{}, completedReports: map[string]struct{}{},
		hostLoadCollector:   func(context.Context) (HubHostLoad, error) { return HubHostLoad{}, errors.New("unavailable") },
		hostMemoryCollector: func(context.Context) (*HubHostMemory, error) { return nil, errors.New("unavailable") },
		readinessCollector:  collector,
	}
	client.now = func() time.Time { return now }
	peer := &hubClientConnection{}
	client.signalsPeer.Store(peer)
	return client, peer, &now
}

// The handshake: readiness goes only to a hub that advertised it, is probed in
// the background, is not re-sent while unchanged, and is re-sent on a new
// connection and after the resend interval.
func TestReadinessHeartbeatHandshakeAndCadence(t *testing.T) {
	var probes atomic.Int32
	collector := func(context.Context) *fleet.Readiness {
		probes.Add(1)
		return &fleet.Readiness{CheckedAt: time.Date(2026, 11, 4, 12, 0, 0, 0, time.UTC), Harnesses: map[string]fleet.HarnessReadiness{}}
	}
	client, peer, now := readinessHeartbeatClient(t, collector)
	if heartbeatReadiness(t, client) != nil || probes.Load() != 0 {
		t.Fatal("readiness sent (or probed) before the hub advertised it")
	}
	peer.acceptsReadiness.Store(true)
	if heartbeatReadiness(t, client) != nil {
		t.Fatal("the first heartbeat waited for a probe instead of sending nothing")
	}
	eventually(t, 5*time.Second, "background probe", func() bool {
		client.readiness.mu.Lock()
		defer client.readiness.mu.Unlock()
		return client.readiness.cached != nil
	})
	if heartbeatReadiness(t, client) == nil {
		t.Fatal("the cached report was not sent")
	}
	if heartbeatReadiness(t, client) != nil {
		t.Fatal("an unchanged report was re-sent at once")
	}
	*now = now.Add(nodeReadinessResend)
	if heartbeatReadiness(t, client) == nil {
		t.Fatal("not re-sent after the resend interval")
	}
	if probes.Load() != 1 {
		t.Fatalf("probes=%d: the slow interval has not passed", probes.Load())
	}
	// A new connection starts over.
	next := &hubClientConnection{}
	next.acceptsReadiness.Store(true)
	client.signalsPeer.Store(next)
	if heartbeatReadiness(t, client) == nil {
		t.Fatal("a new connection was not sent the report")
	}
	// A hub that never advertised gets nothing, whatever was sent before.
	old := &hubClientConnection{}
	client.signalsPeer.Store(old)
	if heartbeatReadiness(t, client) != nil {
		t.Fatal("sent readiness to a connection that did not advertise it")
	}
}

// Refresh: on the slow interval, and after a failed launch; never after a
// successful one that changed nothing.
func TestReadinessRefreshesOnIntervalAndAfterAFailedLaunch(t *testing.T) {
	var probes atomic.Int32
	collector := func(context.Context) *fleet.Readiness {
		probes.Add(1)
		return &fleet.Readiness{CheckedAt: time.Now(), Harnesses: map[string]fleet.HarnessReadiness{}}
	}
	client, peer, now := readinessHeartbeatClient(t, collector)
	peer.acceptsReadiness.Store(true)
	waitProbes := func(want int32) {
		t.Helper()
		eventually(t, 5*time.Second, "probe count", func() bool {
			client.readiness.mu.Lock()
			defer client.readiness.mu.Unlock()
			return probes.Load() == want && !client.readiness.refreshing
		})
	}
	heartbeatReadiness(t, client)
	waitProbes(1)
	heartbeatReadiness(t, client)
	*now = now.Add(time.Minute)
	heartbeatReadiness(t, client)
	if probes.Load() != 1 {
		t.Fatalf("refreshed before the slow interval: %d", probes.Load())
	}
	client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", "opus"}}, hubSpawnResult{RC: 0})
	heartbeatReadiness(t, client)
	if probes.Load() != 1 {
		t.Fatalf("a successful launch forced a refresh: %d", probes.Load())
	}
	client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", "opus"}}, hubSpawnResult{RC: 2, Error: "cwd_unmapped"})
	heartbeatReadiness(t, client)
	waitProbes(2)
	*now = now.Add(nodeReadinessInterval)
	heartbeatReadiness(t, client)
	waitProbes(3)
}

func TestLaunchResultsTeachTheDialogState(t *testing.T) {
	client := &HubClient{}
	launch := func(profile string, rc int, tail string) {
		client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", profile}}, hubSpawnResult{RC: rc, StdoutTail: tail})
	}
	dialog := func(kind string) string {
		client.readiness.mu.Lock()
		defer client.readiness.mu.Unlock()
		return client.readiness.dialogs[kind].marker
	}
	for _, tc := range []struct{ profile, kind, tail, want string }{
		{"builder-sol-low", "codex", "stderr: HOOKS_REVIEW_REQUIRED: Codex is waiting at its Hooks need review screen", fleet.DialogCodexHooksReview},
		{"builder-sol-low", "codex", "stderr: WORKSPACE_TRUST_REQUIRED: Codex directory trust prompt for /x", fleet.DialogCodexTrust},
		{"omp-opus", "omp", "stderr: OMP_SETUP_WIZARD: omp is in its setup wizard", fleet.DialogOmpSetupWizard},
		{"opus", "claude", "stderr: WORKSPACE_TRUST_REQUIRED: trust prompt", fleet.DialogClaudeTrust},
	} {
		launch(tc.profile, 90, tc.tail)
		if got := dialog(tc.kind); got != tc.want {
			t.Errorf("%s: dialog=%q want %q", tc.kind, got, tc.want)
		}
		launch(tc.profile, 0, "")
		if got := dialog(tc.kind); got != "" {
			t.Errorf("%s: a launch that got past it left %q", tc.kind, got)
		}
	}
	// A marker for one kind does not set another's dialog, and an unrelated
	// failure keeps the last known state.
	launch("omp-opus", 90, "WORKSPACE_TRUST_REQUIRED")
	launch("opus", 90, "HOOKS_REVIEW_REQUIRED")
	launch("builder-sol-low", 90, "HOOKS_REVIEW_REQUIRED")
	launch("builder-sol-low", 1, "spawn_failed for another reason")
	if dialog("omp") != "" || dialog("claude") != "" || dialog("codex") != fleet.DialogCodexHooksReview {
		t.Fatalf("claude=%q codex=%q", dialog("claude"), dialog("codex"))
	}
}

// An old hub never advertises readiness, so a new node's heartbeat stays inside
// the vocabulary that hub decodes.
func TestNewNodeHeartbeatWithoutAdvertisementHasNoReadiness(t *testing.T) {
	client, _, _ := readinessHeartbeatClient(t, func(context.Context) *fleet.Readiness {
		return &fleet.Readiness{Harnesses: map[string]fleet.HarnessReadiness{}}
	})
	if strings.Contains(string(client.heartbeatEvent(t.Context()).Payload), "readiness") {
		t.Fatal("readiness sent without an advertisement")
	}
}

// End to end over a real socket: the hub advertises, the node reports, and
// the hub publishes the report.
func TestReadinessHandshakeEndToEnd(t *testing.T) {
	hub, server := fsHub(t, "")
	fsRunNode(t, server.URL, func(client *HubClient) {
		client.readinessCollector = func(context.Context) *fleet.Readiness {
			report := hubReadinessReport()
			return &report
		}
	})
	eventually(t, 10*time.Second, "readiness reached the fleet state", func() bool {
		message, ok := fsLatest(hub, "node-a", fleetStateKindReadiness, "")
		return ok && message.Readiness != nil && !message.Readiness.Unknown && message.Readiness.Readiness.Harnesses["claude"].Installed
	})
}

func TestHubFeaturesAdvertiseReadiness(t *testing.T) {
	encoded, err := json.Marshal(hubFeaturesEvent{Type: "hub.features", Features: []string{hubFeatureHostSignals, hubFeatureReadiness}})
	if err != nil {
		t.Fatal(err)
	}
	if string(encoded) != `{"type":"hub.features","features":["host_signals","readiness"]}` {
		t.Fatalf("encoded=%s", encoded)
	}
	// A hub that advertises only host_signals leaves readiness off.
	message, ok := parseHubOutbound([]byte(`{"type":"hub.features","features":["host_signals"]}`))
	if !ok {
		t.Fatal("parse")
	}
	peer := &hubClientConnection{}
	peer.acceptsReadiness.Store(strings.Contains(strings.Join(message.Features, ","), hubFeatureReadiness))
	if peer.acceptsReadiness.Load() {
		t.Fatal("readiness accepted from a hub that did not advertise it")
	}
}

// A pair the dialog dropped is never launched again, so the dialog must expire
// on its own: after the TTL the report stops carrying it and the next launch
// can find out whether the host owner dealt with it.
func TestReportedDialogExpires(t *testing.T) {
	client := readinessClient(t, `{"cwd_map":{},"workspace":"w","herdr_session":"s","enabled":true}`, readinessFakes(map[string]string{"codex": "0.166.0"}))
	client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", "builder-sol-low"}}, hubSpawnResult{RC: 90, StdoutTail: "HOOKS_REVIEW_REQUIRED"})
	now := client.nowUTC()
	if got := client.collectReadiness(t.Context()).Harnesses["codex"].Dialog; got != fleet.DialogCodexHooksReview {
		t.Fatalf("dialog=%q right after the launch", got)
	}
	client.now = func() time.Time { return now.Add(nodeDialogTTL - time.Second) }
	if got := client.collectReadiness(t.Context()).Harnesses["codex"].Dialog; got == "" {
		t.Fatal("dialog expired early")
	}
	client.now = func() time.Time { return now.Add(nodeDialogTTL) }
	if got := client.collectReadiness(t.Context()).Harnesses["codex"].Dialog; got != "" {
		t.Fatalf("dialog=%q past the TTL", got)
	}
	// Stopping at it again reports it for another TTL.
	client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", "builder-sol-low"}}, hubSpawnResult{RC: 90, StdoutTail: "HOOKS_REVIEW_REQUIRED"})
	if got := client.collectReadiness(t.Context()).Harnesses["codex"].Dialog; got != fleet.DialogCodexHooksReview {
		t.Fatalf("dialog=%q after stopping at it again", got)
	}
}

// A node on defaults still gets the startup guard: the spawn journal is
// validated, and a retired runtug_path in a present file still refuses.
func TestSpawnStartupGuardRunsOnDefaults(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	blocked := filepath.Join(t.TempDir(), "state-is-a-file")
	if err := os.WriteFile(blocked, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	client := &HubClient{spawnConfigPath: defaultHubSpawnConfigPath(""), spawnConfigDefault: true, spawnJournalDir: filepath.Join(blocked, "spawn")}
	if err := client.spawnStartupError(); err == nil || !strings.Contains(err.Error(), "spawn journal unavailable") {
		t.Fatalf("a node on defaults skipped the journal check: %v", err)
	}
	client.spawnJournalDir = filepath.Join(t.TempDir(), "spawn")
	if err := client.spawnStartupError(); err != nil {
		t.Fatalf("a usable journal refused: %v", err)
	}
	client.releaseSpawnJournal()
}

// hk 3325: a cmd seat spends the commandcode pool, so the cmd harness reports
// that pool's login (and account) rather than staying unknown. A cmd
// capability reads it (internal/fleet/readiness.go).
func TestReadinessCmdLoginIsTheCommandCodePool(t *testing.T) {
	client := readinessClient(t, "", readinessFakes(map[string]string{}))
	client.noteQuotaAccount("commandcode", "commandcode:0123456789abcdef")
	report := client.collectReadiness(t.Context())
	if cmd := report.Harnesses["cmd"]; !cmd.Installed || cmd.Login != fleet.ReadinessLoginPresent || cmd.Account != "commandcode:0123456789abcdef" {
		t.Fatalf("cmd=%+v", cmd)
	}
	client.noteQuotaAccount("commandcode", "")
	report = client.collectReadiness(t.Context())
	if cmd := report.Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginMissing || cmd.Account != "" {
		t.Fatalf("cmd=%+v after a login failure", cmd)
	}
}

// A launch that stopped at the cmd login screen marks the harness, while the
// recovery evidence is a successful commandcode measurement. The measurement
// must clear that mark, or cmd stays missing (and withheld by placement) with
// no cmd launch left to clear it.
func TestCmdLoginScreenMarkClearsOnCommandcodeMeasurement(t *testing.T) {
	client := readinessClient(t, "", readinessFakes(map[string]string{}))
	client.noteQuotaAccount("commandcode", "commandcode:0123456789abcdef")
	client.readiness.loginScreens = map[string]time.Time{"cmd": client.nowUTC().Add(-time.Minute)}
	if cmd := client.collectReadiness(t.Context()).Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginMissing {
		t.Fatalf("a fresh login-screen mark must read missing: cmd=%+v", cmd)
	}
	client.noteOwnQuotaMeasurement("commandcode", client.nowUTC())
	if cmd := client.collectReadiness(t.Context()).Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginPresent {
		t.Fatalf("a successful commandcode measurement must clear the cmd mark: cmd=%+v", cmd)
	}
	// A passing login probe is the other proof that the login works.
	client.readiness.loginScreens = map[string]time.Time{"cmd": client.nowUTC().Add(-time.Minute)}
	client.noteLoginProbe("commandcode", false, client.nowUTC())
	if cmd := client.collectReadiness(t.Context()).Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginPresent {
		t.Fatalf("a passing commandcode probe must clear the cmd mark: cmd=%+v", cmd)
	}
	// A mark written while the proof was in flight is newer evidence: a probe
	// that started before the launch stopped at the login screen must not
	// forget it.
	mark := client.nowUTC()
	client.readiness.loginScreens = map[string]time.Time{"cmd": mark}
	client.noteLoginProbe("commandcode", false, mark.Add(-time.Minute))
	if cmd := client.collectReadiness(t.Context()).Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginMissing {
		t.Fatalf("a probe that started before the mark cleared it: cmd=%+v", cmd)
	}
}

// A pass that measured omp here but published no reading is not proof of a
// login: refreshCommandcode returns measuredHere with the store's error when
// every account's publication fails. The pass must not forget a launch's
// login-screen mark, or cmd would read present and grant a cmd seat to a node
// that just showed the login screen.
func TestFailedCommandcodeMeasurementKeepsTheCmdLoginMark(t *testing.T) {
	store := newAccountStore(t)
	url := store.server.URL
	store.server.Close()
	spawn := claudeStore(t, url)
	client := quotaClient(t)
	client.loginProbeIntervalOf = func() time.Duration { return 0 }
	client.spawnConfigPath = spawn
	client.noteQuotaAccount("commandcode", "commandcode:0123456789abcdef")
	omp := &ompFake{output: commandcodeFixture(t, "omp_usage_two_accounts.json")}
	client.nativeQuota = map[string]*nativeQuotaSource{"commandcode": commandcodeTestSource(spawn, omp)}
	client.readiness.loginScreens = map[string]time.Time{"cmd": client.nowUTC().Add(-time.Minute)}
	client.refreshFleetQuota(t.Context(), "commandcode", map[string]fleetQuotaSent{})
	if cmd := client.collectReadiness(t.Context()).Harnesses["cmd"]; cmd.Login != fleet.ReadinessLoginMissing {
		t.Fatalf("a failed measurement cleared the cmd login mark: cmd=%+v", cmd)
	}
}

// readinessVersionProbe fakes the probe's external reads with real files in
// a temp dir, so every probed path has a readable executable identity, and
// counts the commands that run. installed maps a name find answers to the
// path it returns; outputs maps a path to the text its version command
// prints. A name whose path has no outputs entry fails its command, and herdr
// always answers the shared status fixture.
type readinessVersionProbe struct {
	dir       string
	deps      nodeReadinessDeps
	mu        sync.Mutex
	runs      map[string]int
	installed map[string]string
	outputs   map[string]string
}

func newReadinessVersionProbe(t *testing.T) *readinessVersionProbe {
	t.Helper()
	p := &readinessVersionProbe{
		dir:       t.TempDir(),
		runs:      map[string]int{},
		installed: map[string]string{},
		outputs:   map[string]string{},
	}
	p.deps = nodeReadinessDeps{
		lookPath: func(name string) (string, error) {
			if path, ok := p.installed[name]; ok {
				return path, nil
			}
			return "", errors.New("not found")
		},
		run: func(_ context.Context, name string, args ...string) ([]byte, error) {
			p.mu.Lock()
			p.runs[name+"\x00"+strings.Join(args, "\x00")]++
			p.mu.Unlock()
			if name == "herdr" {
				return []byte(readinessHerdrStatus), nil
			}
			out, ok := p.outputs[name]
			if !ok {
				return nil, errors.New("probe failed")
			}
			return []byte(out), nil
		},
		listDir:     func(string) []string { return nil },
		envReadable: func(string) bool { return true },
	}
	return p
}

// add writes a real file for name and registers it as installed, printing
// output for its version command.
func (p *readinessVersionProbe) add(t *testing.T, name, output string) {
	t.Helper()
	path := filepath.Join(p.dir, name)
	if err := os.WriteFile(path, []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	p.installed[name] = path
	p.outputs[path] = output
}

// addAll installs every harness and toolchain the probe reports on.
func (p *readinessVersionProbe) addAll(t *testing.T) {
	t.Helper()
	for _, name := range []string{"claude", "codex", "omp", "agy", "devin", "go", "node", "bun"} {
		p.add(t, name, name+" version 1.2.3")
	}
}

// count answers how often the command at path ran with args.
func (p *readinessVersionProbe) count(path string, args ...string) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.runs[path+"\x00"+strings.Join(args, "\x00")]
}

// versionRuns totals every version command run, excluding herdr's status
// probe, which is not a version and is never cached.
func (p *readinessVersionProbe) versionRuns() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	total := 0
	for key, n := range p.runs {
		if !strings.HasPrefix(key, "herdr\x00") {
			total += n
		}
	}
	return total
}

// readinessVersionClient builds a client on the probe with a clock the test
// moves between rounds.
func readinessVersionClient(t *testing.T, probe *readinessVersionProbe) (*HubClient, *time.Time) {
	t.Helper()
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	client := readinessClient(t, `{"cwd_map":{},"workspace":"w","herdr_session":"s","enabled":true}`, probe.deps)
	client.now = func() time.Time { return now }
	return client, &now
}

// hk 10320: a second round five minutes later reuses every version token
// while the executables are unchanged, so no version command runs again.
func TestReadinessVersionCacheReusesUnchangedExecutables(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.addAll(t)
	client, now := readinessVersionClient(t, probe)

	first := client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 8 {
		t.Fatalf("first round ran %d version commands, want 8", got)
	}
	*now = now.Add(nodeReadinessInterval)
	second := client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 8 {
		t.Fatalf("second round ran %d version commands in all, want no rerun", got)
	}
	if got := probe.count("herdr", "integration", "status"); got != 2 {
		t.Fatalf("herdr integration status ran %d times, want 2: only versions are cached", got)
	}
	for _, kind := range fleet.ReadinessKinds {
		want, got := first.Harnesses[kind], second.Harnesses[kind]
		if want.Version != got.Version || want.Installed != got.Installed {
			t.Errorf("%s: version %q→%q installed %t→%t", kind, want.Version, got.Version, want.Installed, got.Installed)
		}
	}
	for tool, want := range first.Toolchains {
		if got := second.Toolchains[tool]; got != want {
			t.Errorf("toolchain %s: version %q→%q", tool, want, got)
		}
	}
}

// A changed executable identity — size, modification time or symlink target —
// makes the next round run that command only.
func TestReadinessVersionCacheRerunsOnlyAChangedExecutable(t *testing.T) {
	t.Run("size", func(t *testing.T) {
		probe := newReadinessVersionProbe(t)
		probe.addAll(t)
		client, _ := readinessVersionClient(t, probe)
		client.collectReadiness(t.Context())
		codexPath := probe.installed["codex"]
		if err := os.WriteFile(codexPath, []byte("changed"), 0o755); err != nil {
			t.Fatal(err)
		}
		client.collectReadiness(t.Context())
		if got := probe.count(codexPath, "--version"); got != 2 {
			t.Errorf("the changed executable ran %d times, want 2", got)
		}
		if got := probe.count(probe.installed["claude"], "--version"); got != 1 {
			t.Errorf("an unchanged executable ran %d times, want 1", got)
		}
		if got := probe.versionRuns(); got != 9 {
			t.Errorf("version runs=%d, want 9 (one rerun)", got)
		}
	})
	t.Run("mtime", func(t *testing.T) {
		probe := newReadinessVersionProbe(t)
		probe.addAll(t)
		client, _ := readinessVersionClient(t, probe)
		client.collectReadiness(t.Context())
		goPath := probe.installed["go"]
		info, err := os.Stat(goPath)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(goPath, info.ModTime(), info.ModTime().Add(time.Hour)); err != nil {
			t.Fatal(err)
		}
		client.collectReadiness(t.Context())
		if got := probe.count(goPath, "version"); got != 2 {
			t.Errorf("the touched executable ran %d times, want 2", got)
		}
		if got := probe.versionRuns(); got != 9 {
			t.Errorf("version runs=%d, want 9 (one rerun)", got)
		}
	})
	t.Run("symlink", func(t *testing.T) {
		probe := newReadinessVersionProbe(t)
		for _, name := range []string{"claude", "codex", "omp", "devin", "go", "node", "bun"} {
			probe.add(t, name, name+" version 1.2.3")
		}
		targetA := filepath.Join(probe.dir, "agy-real-a")
		targetB := filepath.Join(probe.dir, "agy-real-b")
		for _, target := range []string{targetA, targetB} {
			if err := os.WriteFile(target, []byte("agy"), 0o755); err != nil {
				t.Fatal(err)
			}
		}
		link := filepath.Join(probe.dir, "agy")
		if err := os.Symlink(targetA, link); err != nil {
			t.Fatal(err)
		}
		probe.installed["agy"] = link
		probe.outputs[link] = "agy version 1.2.3"
		client, _ := readinessVersionClient(t, probe)
		client.collectReadiness(t.Context())
		if got := probe.versionRuns(); got != 8 {
			t.Fatalf("version runs=%d, want 8", got)
		}
		if err := os.Remove(link); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(targetB, link); err != nil {
			t.Fatal(err)
		}
		client.collectReadiness(t.Context())
		if got := probe.count(link, "--version"); got != 2 {
			t.Errorf("the retargeted symlink ran %d times, want 2", got)
		}
		if got := probe.versionRuns(); got != 9 {
			t.Errorf("version runs=%d, want 9 (one rerun)", got)
		}
	})
}

// A token older than nodeReadinessVersionMaxAge is read again even when the
// executable's identity is unchanged.
func TestReadinessVersionCacheExpiresAfterSixHours(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.addAll(t)
	client, now := readinessVersionClient(t, probe)
	client.collectReadiness(t.Context())
	*now = now.Add(nodeReadinessVersionMaxAge - time.Minute)
	client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 8 {
		t.Fatalf("under the max age ran %d version commands in all, want no rerun", got)
	}
	*now = now.Add(time.Minute)
	client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 16 {
		t.Fatalf("at the max age ran %d version commands in all, want 8 more", got)
	}
}

// A client clock that steps back past a token's read time does not make the
// token fresh: the command runs again.
func TestReadinessVersionCacheRereadsAfterTheClockStepsBack(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.addAll(t)
	client, now := readinessVersionClient(t, probe)
	client.collectReadiness(t.Context())
	*now = now.Add(-time.Hour)
	client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 16 {
		t.Fatalf("after the clock stepped back ran %d version commands in all, want 8 more", got)
	}
}

// A command that fails or prints no version is never stored: it runs again
// on the next round and the report says what it always said — installed,
// empty version, the toolchain key present.
func TestReadinessVersionCacheNeverStoresAFailedProbe(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.add(t, "claude", "claude version 2.0.0")
	codexPath := filepath.Join(probe.dir, "codex")
	if err := os.WriteFile(codexPath, []byte("codex"), 0o755); err != nil {
		t.Fatal(err)
	}
	probe.installed["codex"] = codexPath // no outputs entry: the command fails
	bunPath := filepath.Join(probe.dir, "bun")
	if err := os.WriteFile(bunPath, []byte("bun"), 0o755); err != nil {
		t.Fatal(err)
	}
	probe.installed["bun"] = bunPath
	probe.outputs[bunPath] = "bun has no version"
	client, now := readinessVersionClient(t, probe)

	first := client.collectReadiness(t.Context())
	if codex := first.Harnesses["codex"]; !codex.Installed || codex.Version != "" {
		t.Fatalf("codex=%+v", codex)
	}
	if version, ok := first.Toolchains["bun"]; !ok || version != "" {
		t.Fatalf("bun toolchain=%q present=%t", version, ok)
	}
	*now = now.Add(nodeReadinessInterval)
	second := client.collectReadiness(t.Context())
	if codex := second.Harnesses["codex"]; codex.Version != first.Harnesses["codex"].Version {
		t.Errorf("codex version changed across rounds: %q then %q", first.Harnesses["codex"].Version, codex.Version)
	}
	if version, ok := second.Toolchains["bun"]; !ok || version != "" {
		t.Errorf("bun toolchain=%q present=%t after the second round", version, ok)
	}
	if got := probe.count(codexPath, "--version"); got != 2 {
		t.Errorf("the failed command ran %d times, want 2", got)
	}
	if got := probe.count(bunPath, "--version"); got != 2 {
		t.Errorf("the versionless command ran %d times, want 2", got)
	}
	if got := probe.count(probe.installed["claude"], "--version"); got != 1 {
		t.Errorf("the healthy command ran %d times, want 1 (cached)", got)
	}
}

// An identity that cannot be read — the path does not resolve or stat fails
// — runs the command every round and stores nothing.
func TestReadinessVersionCacheSkipsAnUnreadableIdentity(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.add(t, "claude", "claude version 2.0.0")
	ghost := filepath.Join(probe.dir, "ghost")
	probe.installed["codex"] = ghost     // find answers it; nothing is there
	probe.outputs[ghost] = "codex 3.3.3" // the fake still prints a version
	client, now := readinessVersionClient(t, probe)

	if got := client.collectReadiness(t.Context()).Harnesses["codex"].Version; got != "3.3.3" {
		t.Fatalf("codex version=%q", got)
	}
	*now = now.Add(nodeReadinessInterval)
	client.collectReadiness(t.Context())
	if got := probe.count(ghost, "--version"); got != 2 {
		t.Errorf("the unreadable identity ran %d times, want 2", got)
	}
	if got := probe.count(probe.installed["claude"], "--version"); got != 1 {
		t.Errorf("the healthy command ran %d times, want 1 (cached)", got)
	}
}

// A dirty cache still refreshes the whole report at once — dialogs and
// logins included — while the version commands are reused by the same rule.
func TestReadinessDirtyRefreshReusesVersionTokens(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.addAll(t)
	client, now := readinessVersionClient(t, probe)
	client.collectReadiness(t.Context())

	client.noteLaunchResult(hubOutboundMessage{Args: []string{"-m", "builder-sol-low"}}, hubSpawnResult{RC: 90, StdoutTail: "stderr: HOOKS_REVIEW_REQUIRED"})
	client.noteQuotaAccount("claude", "claude:aaa111")
	*now = now.Add(time.Minute)
	report := client.collectReadiness(t.Context())
	if got := probe.versionRuns(); got != 8 {
		t.Fatalf("the dirty refresh ran %d version commands in all, want no rerun", got)
	}
	if codex := report.Harnesses["codex"]; codex.Dialog != fleet.DialogCodexHooksReview {
		t.Errorf("dialog=%q, want the launch's dialog", codex.Dialog)
	}
	if claude := report.Harnesses["claude"]; claude.Login != fleet.ReadinessLoginPresent || claude.Account != "claude:aaa111" {
		t.Errorf("login=%q account=%q, want the refreshed login", claude.Login, claude.Account)
	}
}

// An executable that leaves PATH is reported as not installed on the next
// round; the other versions are still reused.
func TestReadinessVersionCacheHarnessThatDisappears(t *testing.T) {
	probe := newReadinessVersionProbe(t)
	probe.addAll(t)
	client, now := readinessVersionClient(t, probe)
	if got := client.collectReadiness(t.Context()).Harnesses["claude"].Installed; !got {
		t.Fatal("claude not installed on the first round")
	}
	delete(probe.installed, "claude")
	*now = now.Add(nodeReadinessInterval)
	if got := client.collectReadiness(t.Context()).Harnesses["claude"].Installed; got {
		t.Error("claude still installed after it left PATH")
	}
	if got := probe.versionRuns(); got != 8 {
		t.Errorf("version runs=%d, want no rerun of the survivors", got)
	}
}
