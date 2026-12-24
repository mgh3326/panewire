package panewire

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/hkcred"
)

// Node side of readiness (docs/placement.md, "Readiness"). The node probes
// what it can launch, keeps the result in a cache, refreshes it on a slow
// interval and after every failed launch, and sends it on the heartbeat to a
// hub that advertised hubFeatureReadiness. The report holds names, versions
// and booleans: no credential, no path, no file contents and no screen text.

const (
	// nodeReadinessInterval is the slow refresh of the cache.
	nodeReadinessInterval = 5 * time.Minute
	// nodeReadinessResend re-sends an unchanged report so the hub's value
	// stays inside the consumers' freshness window.
	nodeReadinessResend = 45 * time.Second
	// nodeReadinessProbeTimeout bounds one probe command.
	nodeReadinessProbeTimeout = 5 * time.Second
	// nodeReadinessVersionMaxAge bounds how long a probed version token is
	// reused: a launcher script's package can change while the script file
	// does not, so an unchanged identity still re-reads the version after
	// this long (hk 10320).
	nodeReadinessVersionMaxAge = 6 * time.Hour
	nodeReadinessMaxRepos      = 256
	// nodeDialogTTL is how long a launch's first-run dialog stays reported. A
	// pair the dialog dropped is not launched again, so nothing else could
	// clear it once the host owner has dealt with it; after the TTL the pair
	// gets one more launch, and a launch that stops at the dialog again
	// reports it for another TTL.
	nodeDialogTTL = 30 * time.Minute

	hubSpawnDefaultWorkspace = "workers"
	hubSpawnDefaultSession   = "default"
)

var nodeVersionToken = regexp.MustCompile(`[0-9]+(?:\.[0-9]+)+`)

// nodeHarnessBinaries maps a harness kind to the executable that launches it.
var nodeHarnessBinaries = map[string]string{"claude": "claude", "codex": "codex", "omp": "omp", "agy": "agy", "devin": "devin"}

// nodeHerdrIntegrations maps a harness kind to its name in
// `herdr integration status`.
var nodeHerdrIntegrations = map[string]string{"claude": "claude", "codex": "codex", "omp": "omp", "agy": "antigravity-cli", "devin": "devin"}

// nodeHarnessPools names the quota pool whose login answers a harness kind.
// The pool is named like the harness, except the Command Code harness: a cmd
// seat spends the commandcode pool, which this node measures through omp
// (docs/quota.md), so that is the login a cmd capability reads.
var nodeHarnessPools = map[string]string{"cmd": "commandcode"}

var nodeToolchains = map[string][]string{"go": {"go", "version"}, "node": {"node", "--version"}, "bun": {"bun", "--version"}}

// nodeReadinessDeps are the probe's external reads. The zero value runs the
// real ones; tests substitute fakes.
type nodeReadinessDeps struct {
	lookPath func(name string) (string, error)
	run      func(ctx context.Context, name string, args ...string) ([]byte, error)
	listDir  func(dir string) []string
	// envReadable answers whether the handoffkeep env file is present and
	// valid; only the answer leaves the node.
	envReadable func(path string) bool
}

func (d nodeReadinessDeps) find(name string) (string, bool) {
	look := d.lookPath
	if look == nil {
		look = exec.LookPath
	}
	if path, err := look(name); err == nil {
		return path, true
	}
	// The daemon's PATH can be narrower than the PATH a herdr pane launches
	// with; look where the fleet installs tools before reporting one missing.
	if d.lookPath != nil {
		return "", false
	}
	home, _ := os.UserHomeDir()
	for _, dir := range []string{filepath.Join(home, ".local", "bin"), filepath.Join(home, ".bun", "bin"), filepath.Join(home, ".npm-global", "bin"), filepath.Join(home, ".cargo", "bin"), filepath.Join(home, "go", "bin"), "/usr/local/bin", "/opt/homebrew/bin", "/usr/local/go/bin"} {
		candidate := filepath.Join(dir, name)
		if info, err := os.Stat(candidate); err == nil && info.Mode().IsRegular() && info.Mode()&0o111 != 0 {
			return candidate, true
		}
	}
	return "", false
}

func (d nodeReadinessDeps) output(ctx context.Context, name string, args ...string) string {
	run := d.run
	if run == nil {
		run = func(ctx context.Context, name string, args ...string) ([]byte, error) {
			return exec.CommandContext(ctx, name, args...).Output()
		}
	}
	bounded, cancel := context.WithTimeout(ctx, nodeReadinessProbeTimeout)
	defer cancel()
	out, err := run(bounded, name, args...)
	if err != nil {
		return ""
	}
	return string(out)
}

// versionToken keeps the first dotted number of a command's output, never the
// output itself.
func versionToken(output string) string {
	return nodeVersionToken.FindString(output)
}

// nodeExecutableIdentityOf reads the identity a cached token is tied to:
// path with its symlinks resolved, then that file's size and modification
// time. The second return is false when the identity cannot be read — a
// dangling symlink, a missing or non-regular file — and the caller runs the
// command and stores nothing.
func nodeExecutableIdentityOf(path string) (nodeExecutableIdentity, bool) {
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return nodeExecutableIdentity{}, false
	}
	info, err := os.Stat(resolved)
	if err != nil || !info.Mode().IsRegular() {
		return nodeExecutableIdentity{}, false
	}
	return nodeExecutableIdentity{path: resolved, size: info.Size(), mod: info.ModTime()}, true
}

// parseHerdrIntegrations reads `herdr integration status`: the names whose
// line says "current". The line's path is dropped.
func parseHerdrIntegrations(output string) map[string]bool {
	current := map[string]bool{}
	for _, line := range strings.Split(output, "\n") {
		name, rest, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		current[strings.TrimSpace(name)] = strings.HasPrefix(strings.TrimSpace(rest), "current")
	}
	return current
}

// nodeReadinessState is the cache and the facts launches teach the node.
type nodeReadinessState struct {
	mu         sync.Mutex
	cached     *fleet.Readiness
	cachedAt   time.Time
	dirty      bool
	refreshing bool
	// dialogs is the first-run dialog each kind's last launch stopped at.
	dialogs map[string]dialogMark
	// accounts maps a pool to its last pacelever refresh outcome. A pool not
	// in it is not measured here, or its login is unknown.
	accounts map[string]quotaAccountNote
	// probedAt, probeMissing and loginScreens are the host's own login
	// evidence the quota loop's refresh cannot give (quota_login_probe.go): when
	// each pool was last probed, the pools whose last probe failed with a login
	// error, and the kinds whose last rc=76 launch showed the login screen.
	probedAt     map[string]time.Time
	probeMissing map[string]bool
	loginScreens map[string]time.Time
	// sentPeer, sentAt and sentCheckedAt mark what the current connection has
	// been sent.
	sentPeer      *hubClientConnection
	sentAt        time.Time
	sentCheckedAt time.Time
	// versions is the in-memory version-token cache collectReadiness reuses
	// while a command's executable identity is unchanged (hk 10320). It is
	// never written to disk.
	versions map[nodeVersionKey]nodeVersionEntry
}

// nodeVersionKey is one probed command: the path find returned and the
// arguments it ran with.
type nodeVersionKey struct {
	path string
	args string
}

// nodeExecutableIdentity is what a cached version token is tied to: the
// executable's path after resolving symlinks, and that file's size and
// modification time.
type nodeExecutableIdentity struct {
	path string
	size int64
	mod  time.Time
}

// nodeVersionEntry is a command's last non-empty version token, the
// executable identity it was read from, and when it was read (the client's
// clock).
type nodeVersionEntry struct {
	token    string
	identity nodeExecutableIdentity
	at       time.Time
}

type dialogMark struct {
	marker string
	at     time.Time
}

// quotaAccountNote is a pool's last refresh outcome: key "" means pacelever
// named a login failure (Login missing); a key is the account a successful
// refresh read at at.
type quotaAccountNote struct {
	key string
	at  time.Time
}

// noteQuotaAccount records a refresh that read accountKey, or "" for one that
// failed with a login error kind.
func (client *HubClient) noteQuotaAccount(pool, accountKey string) {
	at := client.nowUTC()
	client.readiness.mu.Lock()
	defer client.readiness.mu.Unlock()
	if client.readiness.accounts == nil {
		client.readiness.accounts = map[string]quotaAccountNote{}
	}
	client.readiness.accounts[pool] = quotaAccountNote{key: accountKey, at: at}
}

// loginScreenKeys is every login-screen mark a pool's evidence answers: the
// pool itself and the harnesses nodeHarnessPools maps to it (a cmd launch
// marks "cmd" though the node measures the commandcode pool).
func loginScreenKeys(pool string) []string {
	keys := []string{pool}
	for kind, named := range nodeHarnessPools {
		if named == pool {
			keys = append(keys, kind)
		}
	}
	return keys
}

// clearLoginScreenMarksBefore forgets a pool's login-screen marks stamped at
// or before cutoff. A mark written after the proof started (a launch that
// stopped at the login screen while the measurement or probe was in flight) is
// newer evidence and survives. The caller holds readiness.mu.
func (client *HubClient) clearLoginScreenMarksBefore(pool string, cutoff time.Time) bool {
	changed := false
	for _, key := range loginScreenKeys(pool) {
		if at, marked := client.readiness.loginScreens[key]; marked && !at.After(cutoff) {
			delete(client.readiness.loginScreens, key)
			changed = true
		}
	}
	if changed {
		client.readiness.dirty = true
	}
	return changed
}

// noteOwnQuotaMeasurement clears a pool's login-screen marks set before a
// successful own measurement started. Shared readings do not call it, and a
// failed pass must not: the marks are evidence of a login the pass did not
// prove.
func (client *HubClient) noteOwnQuotaMeasurement(pool string, started time.Time) {
	client.readiness.mu.Lock()
	client.clearLoginScreenMarksBefore(pool, started)
	client.readiness.mu.Unlock()
}

// loginScreenMarked answers whether any mark the pool's evidence answers is
// set, so a refresh path probes when a harness login screen is the reason.
func (client *HubClient) loginScreenMarked(pool string) bool {
	client.readiness.mu.Lock()
	defer client.readiness.mu.Unlock()
	for _, key := range loginScreenKeys(pool) {
		if _, marked := client.readiness.loginScreens[key]; marked {
			return true
		}
	}
	return false
}

// noteQuotaUnknown records a refresh that failed for a reason other than the
// login (timeout, transient error, excluded pool, unreadable status). The
// rule: a present account stays reported while its last successful refresh
// is younger than fleetQuotaRepublish; otherwise, and always after a login
// failure, the pool's note is cleared and its Login reads unknown.
func (client *HubClient) noteQuotaUnknown(pool string) {
	now := client.nowUTC()
	client.readiness.mu.Lock()
	defer client.readiness.mu.Unlock()
	if note, ok := client.readiness.accounts[pool]; ok && (note.key == "" || now.Sub(note.at) >= fleetQuotaRepublish) {
		delete(client.readiness.accounts, pool)
	}
}

// classifyLaunchDialog names the first-run dialog a failed launch stopped at,
// from the refusal markers the spawn engine writes (internal/fleet/herdr.go,
// omp.go). It reads only those markers, never a screen.
func classifyLaunchDialog(kind, tail string) string {
	switch {
	case kind == "codex" && strings.Contains(tail, "HOOKS_REVIEW_REQUIRED"):
		return fleet.DialogCodexHooksReview
	case kind == "codex" && strings.Contains(tail, "WORKSPACE_TRUST_REQUIRED"):
		return fleet.DialogCodexTrust
	case kind == "omp" && strings.Contains(tail, "OMP_SETUP_WIZARD"):
		return fleet.DialogOmpSetupWizard
	case kind == "claude" && strings.Contains(tail, "WORKSPACE_TRUST_REQUIRED"):
		return fleet.DialogClaudeTrust
	}
	return ""
}

// noteLaunchResult teaches the cache what a launch showed: a launch that got
// past the dialogs clears the kind's login evidence, a login-screen capture
// sets it, and every failure asks for a refresh of the whole report. The hub
// result may be translated after this call so the node marks the original rc=76.
func (client *HubClient) noteLaunchResult(message hubOutboundMessage, result hubSpawnResult) {
	kind := fleet.ProfileKind(hubSpawnArg(message.Args, "-m"))
	// The capture is read before the lock. rc=76 with the harness's login
	// screen on it is a login missing at once, with no two-failure threshold.
	loginScreen := false
	if result.RC == fleet.ExitSubmitUnconfirmed && kind != "" {
		job := result.JobID
		if job == "" {
			job = hubSpawnIdentity(message.Args).Job
		}
		loginScreen = client.launchShowedLoginScreen(kind, job)
	}
	client.readiness.mu.Lock()
	defer client.readiness.mu.Unlock()
	if result.RC != 0 {
		client.readiness.dirty = true
	}
	if kind == "" {
		return
	}
	if loginScreen {
		if client.readiness.loginScreens == nil {
			client.readiness.loginScreens = map[string]time.Time{}
		}
		if !loginScreenFresh(client.readiness.loginScreens, kind, client.nowUTC()) {
			client.warnMessage("launch of " + kind + " ended rc=76 at its login screen; harness login missing")
		}
		client.readiness.loginScreens[kind] = client.nowUTC()
	} else if result.RC == 0 {
		// A launch that got through shows this host's login works: it clears the
		// host's own login evidence for the kind, and the report is re-sent.
		_, marked := client.readiness.loginScreens[kind]
		if marked || client.readiness.probeMissing[kind] {
			delete(client.readiness.loginScreens, kind)
			delete(client.readiness.probeMissing, kind)
			client.readiness.dirty = true
		}
	}
	if client.readiness.dialogs == nil {
		client.readiness.dialogs = map[string]dialogMark{}
	}
	switch dialog := classifyLaunchDialog(kind, result.StdoutTail); {
	case result.RC == 0:
		if _, had := client.readiness.dialogs[kind]; had {
			delete(client.readiness.dialogs, kind)
			client.readiness.dirty = true
		}
	case dialog != "":
		client.readiness.dialogs[kind] = dialogMark{marker: dialog, at: client.nowUTC()}
	}
}

// resolveHubSpawnConfig reads spawn.json. A missing file at the default path
// is not an error: the node runs on defaults (work root ~/work, the workers
// workspace, the default herdr session, and panewire's svc-panewire hk
// credential resolved as hkcred.Load does: the HANDOFFKEEP_URL +
// HANDOFFKEEP_TOKEN_SVC_PANEWIRE environment pair, else hkcred.PathIn
// (PANEWIRE_HK_ENV, else ~/.config/panewire/hk-svc.env) with the svc key
// only; never the hk CLI's config.env, hk 3570). A file the operator named
// explicitly must exist. defaults reports which one ran.
func (client *HubClient) resolveHubSpawnConfig() (config hubSpawnConfig, defaults bool, err error) {
	config, err = loadHubSpawnConfig(client.spawnConfigPath)
	var configErr *hubSpawnConfigError
	if err == nil || !client.spawnConfigDefault || !asConfigError(err, &configErr) || configErr.Rule != "config_missing" {
		return config, false, err
	}
	home, homeErr := os.UserHomeDir()
	if homeErr != nil {
		return hubSpawnConfig{}, false, err
	}
	return hubSpawnConfig{Enabled: true, Workspace: hubSpawnDefaultWorkspace, HERDRSession: hubSpawnDefaultSession, WorkRoot: filepath.Join(home, "work"), HandoffkeepEnv: hkcred.PathIn(home), HandoffkeepEnvDefault: true}, true, nil
}

func asConfigError(err error, target **hubSpawnConfigError) bool {
	configErr, ok := err.(*hubSpawnConfigError)
	if ok {
		*target = configErr
	}
	return ok
}

// defaultRepoDir resolves a repo key to <work_root>/<key> on a node running on
// defaults, when that is a real directory. A symlink is never followed.
func defaultRepoDir(workRoot, key string) (string, bool) {
	if workRoot == "" || !hubSpawnCWDKeyPattern.MatchString(key) {
		return "", false
	}
	path := filepath.Join(workRoot, key)
	if info, err := os.Lstat(path); err == nil && info.IsDir() {
		return path, true
	}
	// Keys are lower case; a checkout may keep its remote's spelling
	// (ParkingArcade). Resolve only when exactly one directory matches.
	entries, err := os.ReadDir(workRoot)
	if err != nil {
		return "", false
	}
	match := ""
	for _, entry := range entries {
		if fleet.RepoKey(entry.Name()) != key {
			continue
		}
		if match != "" {
			return "", false
		}
		match = entry.Name()
	}
	if match == "" {
		return "", false
	}
	path = filepath.Join(workRoot, match)
	if info, err := os.Lstat(path); err != nil || !info.IsDir() {
		return "", false
	}
	return path, true
}

// readinessLogin answers one harness kind's login from the node's pool
// evidence and its own launch evidence: a login probe and the quota loop's
// refresh are keyed by the pool the kind spends (its own unless
// nodeHarnessPools names another), a login screen by the harness that stopped
// at it.
func (client *HubClient) readinessLogin(ctx context.Context, kind string, accounts map[string]quotaAccountNote, probeMissing map[string]bool, loginScreens map[string]time.Time, at time.Time) (login, account string) {
	pool := kind
	if named, ok := nodeHarnessPools[kind]; ok {
		pool = named
	}
	note, measured := accounts[pool]
	periodicMeasurementPath := false
	for _, key := range []string{kind, pool} {
		if _, marked := loginScreens[key]; marked {
			periodicMeasurementPath = client.statePublish && slices.Contains(client.stateQuotaPools, pool) && client.nativeQuotaSource(pool).measurableHere(ctx)
			break
		}
	}
	loginScreen := loginScreenActive(loginScreens, kind, at, periodicMeasurementPath) ||
		pool != kind && loginScreenActive(loginScreens, pool, at, periodicMeasurementPath)
	switch {
	case probeMissing[pool] || loginScreen || measured && note.key == "":
		// The loop's last refresh, a login probe and a launch that stopped at
		// the login screen each say the login is missing; a refresh that read
		// a shared reading says nothing against them.
		return fleet.ReadinessLoginMissing, ""
	case measured:
		return fleet.ReadinessLoginPresent, note.key
	}
	return fleet.ReadinessLoginUnknown, ""
}

// readinessVersion answers one probed command's version token. The token is
// reused while the executable's identity is unchanged and it was read less
// than nodeReadinessVersionMaxAge ago on the client's clock; a token stamped
// after now (the clock stepped back) is not fresh, so the command runs as
// before. A run that fails, times out or prints no version is never stored
// and does not drop a stored token of another identity; an identity that
// cannot be read runs the command and stores nothing.
func (client *HubClient) readinessVersion(ctx context.Context, deps nodeReadinessDeps, path string, args ...string) string {
	key := nodeVersionKey{path: path, args: strings.Join(args, "\x00")}
	identity, ok := nodeExecutableIdentityOf(path)
	now := client.nowUTC()
	if ok {
		client.readiness.mu.Lock()
		entry, found := client.readiness.versions[key]
		client.readiness.mu.Unlock()
		age := now.Sub(entry.at)
		if found && age >= 0 && age < nodeReadinessVersionMaxAge && entry.identity == identity {
			return entry.token
		}
	}
	token := versionToken(deps.output(ctx, path, args...))
	if token == "" || !ok {
		return token
	}
	client.readiness.mu.Lock()
	if client.readiness.versions == nil {
		client.readiness.versions = map[nodeVersionKey]nodeVersionEntry{}
	}
	client.readiness.versions[key] = nodeVersionEntry{token: token, identity: identity, at: now}
	client.readiness.mu.Unlock()
	return token
}

// collectReadiness probes the node. It never fails: a probe that cannot run
// reports the thing as absent.
func (client *HubClient) collectReadiness(ctx context.Context) *fleet.Readiness {
	deps := client.readinessDeps
	out := &fleet.Readiness{
		PanewireVersion: fleet.BuildVersion,
		CheckedAt:       client.nowUTC(),
		Harnesses:       map[string]fleet.HarnessReadiness{},
		Repos:           []string{},
		Toolchains:      map[string]string{},
	}
	integrations := parseHerdrIntegrations(deps.output(ctx, "herdr", "integration", "status"))
	client.readiness.mu.Lock()
	dialogs, accounts := cloneStringMap(client.readiness.dialogs), cloneStringMap(client.readiness.accounts)
	probeMissing, loginScreens := cloneStringMap(client.readiness.probeMissing), cloneStringMap(client.readiness.loginScreens)
	client.readiness.mu.Unlock()
	for _, kind := range fleet.ReadinessKinds {
		h := fleet.HarnessReadiness{Login: fleet.ReadinessLoginUnknown}
		if mark, ok := dialogs[kind]; ok && out.CheckedAt.Sub(mark.at) < nodeDialogTTL {
			h.Dialog = mark.marker
		}
		if kind == "cmd" {
			// cmd runs inside a herdr pane, so the node finds no binary to
			// probe and reports it installed by definition.
			h.Installed, h.HerdrIntegration = true, true
		} else {
			if path, ok := deps.find(nodeHarnessBinaries[kind]); ok {
				h.Installed = true
				h.Version = client.readinessVersion(ctx, deps, path, "--version")
			}
			h.HerdrIntegration = integrations[nodeHerdrIntegrations[kind]]
		}
		h.Login, h.Account = client.readinessLogin(ctx, kind, accounts, probeMissing, loginScreens, out.CheckedAt)
		out.Harnesses[kind] = h
	}
	for tool, argv := range nodeToolchains {
		if path, ok := deps.find(argv[0]); ok {
			out.Toolchains[tool] = client.readinessVersion(ctx, deps, path, argv[1:]...)
		}
	}
	config, defaults, err := client.resolveHubSpawnConfig()
	out.Config.Source = fleet.ReadinessConfigFile
	if defaults {
		out.Config.Source = fleet.ReadinessConfigDefault
	}
	if err != nil {
		// A refused spawn.json cannot launch anything: no repos, no brief.
		return out
	}
	out.Config.Workspace = fleet.ReadinessConfigName(config.Workspace, fleet.ReadinessDefaultWorkspace)
	out.Config.HerdrSession = fleet.ReadinessConfigName(config.HERDRSession, fleet.ReadinessDefaultSession)
	if info, err := os.Stat(config.WorkRoot); config.WorkRoot != "" && err == nil && info.IsDir() {
		out.Config.WorkRoot = true
	}
	for key := range config.CWDMap {
		out.Repos = append(out.Repos, key)
	}
	if defaults && out.Config.WorkRoot {
		list := deps.listDir
		if list == nil {
			list = func(dir string) []string {
				entries, _ := os.ReadDir(dir)
				var names []string
				for _, entry := range entries {
					names = append(names, entry.Name())
				}
				return names
			}
		}
		for _, name := range list(config.WorkRoot) {
			key := fleet.RepoKey(name)
			if _, ok := defaultRepoDir(config.WorkRoot, key); ok {
				out.Repos = append(out.Repos, key)
			}
		}
	}
	slices.Sort(out.Repos)
	out.Repos = slices.Compact(out.Repos)
	if len(out.Repos) > nodeReadinessMaxRepos {
		out.Repos = out.Repos[:nodeReadinessMaxRepos]
	}
	if deps.envReadable != nil {
		out.Brief.HandoffkeepEnv = config.HandoffkeepEnv != "" && deps.envReadable(config.HandoffkeepEnv)
	} else {
		_, envErr := config.handoffkeepEnv()
		out.Brief.HandoffkeepEnv = envErr == nil
	}
	return out
}

func cloneStringMap[V any](in map[string]V) map[string]V {
	out := make(map[string]V, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

// refreshReadiness probes now and stores the result.
func (client *HubClient) refreshReadiness(ctx context.Context) {
	collect := client.readinessCollector
	if collect == nil {
		collect = client.collectReadiness
	}
	report := collect(ctx)
	client.readiness.mu.Lock()
	client.readiness.cached, client.readiness.cachedAt, client.readiness.dirty, client.readiness.refreshing = report, client.nowUTC(), false, false
	client.readiness.mu.Unlock()
}

// readinessForHeartbeat answers the report to send on this heartbeat, or nil.
// It never probes inline: a probe runs commands and must not hold up the
// heartbeat, so a due refresh starts in the background and the cached report
// is sent meanwhile. Nothing is sent to a hub that did not advertise
// hubFeatureReadiness, and an unchanged report is re-sent only every
// nodeReadinessResend.
func (client *HubClient) readinessForHeartbeat(ctx context.Context) *fleet.Readiness {
	peer := client.signalsPeer.Load()
	if peer == nil || !peer.acceptsReadiness.Load() {
		return nil
	}
	now := client.nowUTC()
	state := &client.readiness
	state.mu.Lock()
	defer state.mu.Unlock()
	if (state.cached == nil || state.dirty || now.Sub(state.cachedAt) >= nodeReadinessInterval) && !state.refreshing && ctx.Err() == nil {
		state.refreshing = true
		go client.refreshReadiness(context.WithoutCancel(ctx))
	}
	if state.cached == nil {
		return nil
	}
	if state.sentPeer == peer && state.sentCheckedAt.Equal(state.cached.CheckedAt) && now.Sub(state.sentAt) < nodeReadinessResend {
		return nil
	}
	state.sentPeer, state.sentAt, state.sentCheckedAt = peer, now, state.cached.CheckedAt
	report := *state.cached
	return &report
}

// readinessJSON is the report as the hub reads it; tests use it to check
// what a report may contain.
func readinessJSON(report *fleet.Readiness) string {
	encoded, _ := json.Marshal(report)
	return string(encoded)
}
