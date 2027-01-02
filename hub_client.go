package panewire

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/ctxwait"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/jobowner"
	"github.com/mgh3326/panewire/internal/quotastop"
	"github.com/mgh3326/panewire/internal/spawnargs"
)

// HubDial and HubWait make retry behavior deterministic in fixture tests. The
// production defaults are websocket.Dial and a context-aware timer.
type HubDial func(context.Context, string, *websocket.DialOptions) (*websocket.Conn, *http.Response, error)
type HubWait func(context.Context, time.Duration) error

// HubClientConfig configures the optional outbound-only panewired sidecar
// channel. A zero config is never started by Daemon, preserving stage1/2's
// historical behavior.
type HubClientConfig struct {
	URL                   string
	URLs                  []string
	MachineID             string
	Token                 string
	CFAccessClientID      string
	CFAccessClientSecret  string
	Accepting             bool
	RelayInjectTimeout    time.Duration
	JobsInboxRoot         string
	FailoverWakeOn        string
	FailoverWakeMAC       string
	Checks                []HubCheck
	Execute               HubCheckExecutor
	PingInterval          time.Duration
	InitialBackoff        time.Duration
	MaxBackoff            time.Duration
	PreferRetry           time.Duration
	Version               string
	AllowInsecureForTests bool
	QuotaPoolReconcile    bool
	Dial                  HubDial
	Wait                  HubWait
	Warn                  func(string)
	Info                  func(string)
	// SpawnConfigPath is the local, operator-provisioned job.spawn policy.
	// It is injectable so tests never consult a user's real configuration.
	SpawnConfigPath     string
	SpawnJournalDir     string
	relayCommand        relayCommandRunner                               // fixture seam for agent get/wait.
	relayInject         func(context.Context, string, string) bool       // fixture seam
	hostLoadCollector   func(context.Context) (HubHostLoad, error)       // fixture seam
	hostMemoryCollector func(context.Context) (*HubHostMemory, error)    // fixture seam
	sessionCollector    func(context.Context) ([]HerdrAgentState, error) // fixture seam

	// failoverWakeDestination is a package-private fixture override. Production
	// always uses the fixed broadcast destination below.
	failoverWakeDestination string
	helloAckTimeout         time.Duration // fixture seam; zero means defaultHubHelloAckTimeout.
}

// HubDaemonConfig keeps the optional hub process separate from the local
// durable transport configuration. A nil Client is a harmless no-op for direct
// library users; the CLI rejects an incomplete requested hub configuration.
type HubDaemonConfig struct {
	Enabled bool
	Client  *HubClient
}

type hubClientEvent struct {
	Kind    string
	Payload json.RawMessage
	// relayKey names the outbox row this event stands for, and relayPending
	// says the row is still waiting for its send stamp. sent_at is written by
	// commitRelaySent once the write has actually left the node, so an event
	// that never reached the wire carries no stamp at all.
	relayKey     relayOutboxKey
	relayPending bool
	// senderPane is a lane.event's emitting pane, added to the payload only on
	// a connection whose hub accepts it (relayWire).
	senderPane string
	// orderPriority is a lane.event order's priority, added to the payload only
	// on a connection whose hub advertised hubFeatureLaneEventPriority
	// (relayWire); an older hub gets the order unmarked.
	orderPriority string
	// finalLost is a job.lost whose hk record is lost: it is held until the
	// hub's features are known, and its final fields are dropped for a hub
	// that did not advertise hubFeatureFinalLost (relayWire).
	finalLost bool
	// sinkRecord is a lane.event whose producer named a sink (emit --sink). Its
	// text bound is the sink bound, not the typed-line one (relayWire).
	sinkRecord bool
	// resultID is a job.completed's READY event id: the event is held until the
	// hub's features are known, and the field is added only for a hub that
	// advertised hubFeatureResultID (relayWire).
	resultID string
}

type quotaPoolReconcileHooks struct {
	app    func() (*fleet.App, error)
	agents func(context.Context, string) ([]nodeHerdrRow, error)
	ticks  <-chan time.Time
	pass   func(context.Context)
}

// HubClient owns a bounded in-memory event queue. It is intentionally not a
// durable relay: the handoffkeep relay store owns offline delivery.
type HubClient struct {
	endpoint              string
	endpoints             []string
	machineID             string
	token                 string
	cfAccessClientID      string
	cfAccessSecret        string
	accepting             bool
	relayControl          clientRelayControlState
	jobsInboxRoot         string
	sessionCacheMu        sync.RWMutex
	jobSessions           map[string]sessionCacheEntry
	laneReconcileTicks    <-chan time.Time
	laneReconcileJobs     func(context.Context) []HubActiveJob
	laneReconcileList     func(context.Context) (map[string]hubLaneProjection, error)
	laneReconcileRegister func(context.Context, HubActiveJob) error
	failoverWakeOn        string
	failoverWakeMAC       net.HardwareAddr
	failoverWakeDest      string
	failoverWakeMu        sync.Mutex
	failoverWakeArmed     bool
	helloAckTimeout       time.Duration
	checks                []HubCheck
	execute               HubCheckExecutor
	pingInterval          time.Duration
	initialBackoff        time.Duration
	maxBackoff            time.Duration
	preferRetry           time.Duration
	version               string
	dial                  HubDial
	wait                  HubWait
	warn                  func(string)
	info                  func(string)
	rearmStart            func(string) error
	unparsedMu            sync.Mutex
	unparsedWarnedAt      time.Time
	unparsedSuppressed    int
	relayInject           func(context.Context, string, string) bool
	codexQueue            func(ctx context.Context, codexHome, thread, text string) error   // fixture seam for `codex queue`
	relayInjectVerdict    func(context.Context, string, string, []string) relayInjectResult // #547 three-way fixture seam; relayInject wins when set
	hostLoadCollector     func(context.Context) (HubHostLoad, error)
	hostMemoryCollector   func(context.Context) (*HubHostMemory, error)
	sessionCollector      func(context.Context) ([]HerdrAgentState, error)
	events                chan hubClientEvent
	completedJobs         map[string]uint64
	completedReports      map[string]struct{}
	// relayInflight holds the keys selected for a send that has not been
	// stamped yet. It keeps the scan and `panewire emit` from offering the
	// same record twice while it is in a write queue.
	relayInflight     map[string]struct{}
	relayAckWaitersMu sync.Mutex
	relayAckWaiters   map[string]chan hubOutboundMessage
	outbox            *Store
	outboxMu          sync.Mutex
	// paneTyping is what the relay is typing and has not journaled yet.
	paneTyping relayPaneTyping
	// now is the outbox retry clock. Tests pin it; production leaves it nil.
	now func() time.Time
	// fleetEvents writes a fleet event. Tests substitute a recorder; production
	// leaves it nil and events go to the state directory (emitFleetEvent).
	fleetEvents    func(time.Time, fleetEvent) bool
	assignedJobs   map[string]uint64
	assignmentMu   sync.Mutex
	jobFenceMu     sync.Mutex
	jobFenceLegacy bool
	panesAlive     panesAliveFunc
	panesAliveMu   sync.Mutex
	// paneIdleSince is the first heartbeat at which each pane was idle or
	// done (hub_jobs_idle.go).
	paneIdleSince        map[string]time.Time
	paneIdleMu           sync.Mutex
	sessionMu            sync.Mutex
	spawnConfigPath      string
	spawnJournalDir      string
	spawnSlotsAdvertised atomic.Int32
	spawnSlotsAtStart    int // set before the first hello, when restart recovery binds N
	spawnSlotsOverride   int // fixture seam; 0 reads spawn.json
	spawnAdmissionOnce   sync.Once
	spawnAdmission       *nodeSpawnAdmission
	spawnLocksMu         sync.Mutex
	spawnLocks           map[string]chan struct{}
	spawnEngine          hubSpawnEngine
	spawnPrepare         func(context.Context, nodeWorktreePrepareArgs) (any, string) // fixture seam
	// nodePrepareJobDirChecked runs after prepare checked the job dir, before
	// its first git write; a fixture swaps the dir under a prepare to prove the
	// merge guard (hk 6402).
	nodePrepareJobDirChecked func(dir string)
	spawnJournalMu           sync.Mutex
	spawnJournal             *nodeSpawnJournal
	spawnJournalUsers        int
	// spawnActive holds the journal requests this process is executing; an
	// executing entry missing from it was left by a restart.
	spawnActiveMu sync.Mutex // also guards spawnWaiting
	spawnActive   map[string]bool
	// spawnLanded holds the active requests whose landing was reported to the hub,
	// so a replay of one is answered with the start receipt again (hk 5776).
	spawnLanded  map[string]bool
	spawnWaiting map[string]*nodeSpawnWaiter
	// spawnGrants routes job.spawn.grant answers to the spawn waiting for them
	// (node_spawn_grant.go).
	spawnGrantMu sync.Mutex
	spawnGrants  map[string]chan bool
	// work counts the operations a stop waits for (hub_client_drain.go);
	// stopDrain is that wait's bound, zero meaning defaultStopDrain; serving
	// counts live hub connections, so a stop with no hub does not wait for an
	// event queue nothing is writing.
	work      workDrain
	stopDrain time.Duration
	serving   atomic.Int32
	// Task pane sweep (node_pane_sweep.go, docs/pane-sweep.md). An interval of
	// zero leaves the sweep off, as in every fixture.
	taskPaneSweepInterval time.Duration
	taskPaneSweepGrace    time.Duration
	// Node loop ledger (node_loop_ledger.go, docs/loops.md): one in-memory
	// ledger per node process. Guarded by nodeLoopsMu, never by
	// nodeCommandMu, so a ledger call inside a sweep that holds the command
	// lock cannot deadlock it.
	nodeLoopsMu sync.Mutex
	nodeLoops   *nodeLoopLedgerState
	// Checkout revisit loop (node_checkout_sweep.go): daily, over the
	// worktrees the sweep tail kept.
	checkoutRevisitTicks <-chan time.Time      // fixture seam; nil uses a ticker.
	checkoutRevisitPass  func(context.Context) // fixture seam; nil runs the real pass.
	taskPaneSweepTicks   <-chan time.Time      // fixture seam; nil uses a ticker.
	taskPaneSweepPass    func(context.Context) // fixture seam; nil runs the real pass.
	// Job dir TTL loop (node_pane_sweep.go): hourly and independent of the
	// pane sweep interval, so a node without a sweep still expires dirs.
	jobDirTTLTicks <-chan time.Time      // fixture seam; nil uses a ticker.
	jobDirTTLPass  func(context.Context) // fixture seam; nil runs the real pass.

	// jobDirListing is the job dir listing's write state (node_job_dir_listing.go).
	jobDirListing jobDirListingWriter
	// stalePaneListing is the stale-pane list's write state
	// (node_stale_pane_listing.go).
	stalePaneListing   stalePaneListingWriter
	quotaPoolReconcile bool
	quotaReconcile     quotaPoolReconcileHooks
	quotaEmptySince    map[string]time.Time
	nodeTaskState      fleet.TaskStateReader // fixture seam; nil reads spawn.json handoffkeep_env.
	nodePR             fleet.PRReader        // fixture seam; nil reads spawn.json handoffkeep_env.

	// taskPaneSweepMu serializes the node's sweeps over one shared sweeper: the
	// local pass and the hub's pane.sweep command (node_pane_sweep_ended.go).
	// Lock order: taskPaneSweepMu -> nodeCommandMu -> job end lock. Nothing
	// waits on an end lock while holding nodeCommandMu, except close commands,
	// which are bounded by their command context. Sweeps take nodeCommandMu
	// (s.Exclusive) first, then take the job end lock non-blockingly
	// (lockUnchangedEnd try-lock; hk 5063).
	taskPaneSweepMu     sync.Mutex
	taskPaneSweeperOnce sync.Once
	taskPaneSweeper     *fleet.TaskPaneSweeper
	// endedPanesOpen is the last sweep pass's count of ended-job panes left
	// open past a day, published on the heartbeat so the hub alarms a host
	// collecting finished panes (hk 4904). measured stays false until a pass
	// has reported one; a hub that has not advertised the field is never sent it.
	endedPanesOpen     atomic.Int64
	endedPanesMeasured atomic.Bool

	// Fleet state publisher (fleet_state_node.go, docs/fleet-state.md).
	statePublish       bool
	stateQuotaPools    []string
	stateQuotaInterval time.Duration
	fleetStateMu       sync.Mutex
	fleetQuotaResync   bool
	// poolHolds are the placement holds the node owes the hub (PublishPoolHold).
	poolHolds         map[string]*poolHold
	spawnTimeoutExtra time.Duration // fixture seam; production uses the absolute deadline.
	nodeCommandMu     sync.Mutex
	nodeHerdr         relayCommandRunner                         // fixture seam for node commands; nil runs herdr.
	spawnSettleSleep  func(context.Context, time.Duration) error // fixture seam for the restart settle's own-pane proof wait; nil sleeps on the wall clock.
	nodeGit           relayCommandRunner                         // fixture seam for node commands; nil runs git.
	nodeFetchWait     func(context.Context, time.Duration) error // fixture seam for the wait between the runs of a prepare fetch; nil sleeps on the wall clock.
	nodeGitStdin      nodeGitStdinRunner                         // fixture seam for a git command fed on stdin; nil runs git.
	nodeAdd           nodeAddRunner                              // fixture seam for the worktree add child; nil runs git and records it.
	nodeCheckouts     map[string]string                          // fixture seam for the checkout.pull allow-list; nil reads spawn.json checkouts.
	nodeInstallWait   time.Duration                              // fixture seam for install.sh's bound; zero is nodeCheckoutInstallTimeout.
	nodeLifecycle     relayCommandRunner                         // fixture seam for job.done; nil runs runtug.
	nodeJobs          fleet.JobStore                             // fixture seam for job.mark_lost; nil reads spawn.json handoffkeep_env.
	nativeQuotaMu     sync.Mutex
	nativeQuota       map[string]*nativeQuotaSource // the node's own measurement per native pool; fixtures set it, a missing pool builds the default.
	creditPresenceMu  sync.Mutex
	creditPresence    *creditPresenceSource // the node's credit pool presence publisher; fixtures set it, a missing one builds the default.
	nodeCloseSettle   time.Duration         // fixture seam; zero is nodePaneCloseSettle.

	nodeWorktreeProcessScan nodeWorktreeProcessScanner // fixture seam; nil scans this host.

	nodeSnapshotSaveTimeout  time.Duration                        // fixture seam; zero uses 20s.
	nodeLeftoversRunTimeout  time.Duration                        // fixture seam; zero uses 90s.
	nodeLeftoversSaveTimeout time.Duration                        // fixture seam; zero uses 40s.
	nodeWorktreeHoldRename   func(int, string, int, string) error // fixture seam; nil uses renameat.
	// fixture seam; zero uses 30s for the held check and drop.
	nodeWorktreeRemoveTimeout time.Duration
	// nodeTimeout is the fixture seam for a node command's deadlines, and
	// nodeWorktreeSameDevice for the device the holding directory is on.
	nodeTimeout            func(context.Context, time.Duration) (context.Context, context.CancelFunc)
	nodeWorktreeSameDevice func(*os.File, *os.File) (bool, error)

	// ladderClockBound is a fixture seam for the final ladder-close gate's
	// clock-lag allowance; nil is ladderActBeforeClockBound. It reports false
	// when no usable bound is configured, which declines timed admission.
	ladderClockBound func() (time.Duration, bool)
	// ladderFenceEnter is a fixture seam that runs at the top of the
	// request-scoped ladder fence, while the caller still holds nodeCommandMu.
	// It lets a test hold the fence inside the acting lock.
	ladderFenceEnter func()

	// hubCloseSettleEvery is the fixture seam for the settle tick and pass
	// pace; zero is the production cadence.
	hubCloseSettleEvery time.Duration
	// nodeHubClose is the job-ledger side of a hub close (intent, watcher);
	// nil is nodeFleetHubClose. A fixture seam.
	nodeHubClose nodeHubCloseLedger
	// closeOpsAdvertised is whether the newest capability hello carried
	// close_ops_v1.
	closeOpsAdvertised atomic.Bool
	closeOpsReasonMu   sync.Mutex
	closeOpsReason     string
	closeOpsRecovered  atomic.Bool
	// closeOpsBlocked is the readiness answer naming the job that failed the
	// last recovery try; nil when no try named one.
	closeOpsBlocked      atomic.Pointer[string]
	closeOpsRecheckEvery time.Duration       // fixture seam; zero is closeOpsRecheckInterval.
	processLister        fleet.ProcessLister // fixture seam for close-ops readiness.
	// closeFences are the watch locks the node holds for jobs with an open
	// hub close and no watcher (takeWatcherFence).
	closeFenceMu    sync.Mutex
	closeFences     map[string]func()
	closeRearmed    map[string]bool
	fenceRearm      func(job string) // fixture seam; nil re-arms the node's watchers.
	nodeGitLockWait time.Duration    // fixture seam; zero is nodeGitOpLockWait.
	busyRelayMu     sync.Mutex
	busyRelay       *relayBusyManager
	relayCommand    relayCommandRunner   // fixture seam for agent get/wait.
	relayEmitter    func(hubClientEvent) // fixture/connection-owned writer.
	relayRecvSeqMu  sync.Mutex
	relayRecvSeq    int64 // assigned synchronously by the hub read loop.
	// inboundHandled is a fixture seam the inbound dispatcher calls after
	// each queued frame it ran; production leaves it nil.
	inboundHandled func(hubOutboundMessage)
	idleWakeMu     sync.Mutex
	idleWake       *idleWakeManager
	// signalsPeer is the current connection, whose hub decides on host_signals.
	signalsPeer          atomic.Pointer[hubClientConnection]
	artifacts            map[string]*nodeArtifact
	hostSignalsCollector func(context.Context) *HubHostSignals // fixture seam; nil collects
	// hostDiskStat is the host_disk fixture seam; nil reads statfs.
	// hostDiskReading keeps one read in flight, and hostDiskWarned logs a
	// failure streak once (host_disk.go).
	hostDiskStat    func(string) (HubHostDisk, error)
	hostDiskReading atomic.Bool
	hostDiskWarned  atomic.Bool
	// The node's capability probes (capability_probe.go): probeMu guards the
	// reports the heartbeat sends; probeStates is each capability's state, kept by
	// the probe goroutine alone. probeConfig, probeRun, probeTicks and
	// probeStreakTicks are fixture seams (nil reads [local.capability_probes], runs
	// /bin/sh, and ticks every capabilityProbeEvery and capabilityProbeStreakEvery).
	probeMu          sync.Mutex
	probeReports     []HubCapabilityProbe
	probeStates      map[string]*capabilityProbeState
	probeConfig      func() map[string]string
	probeRun         capabilityProbeRunner
	probeTicks       <-chan time.Time
	probeStreakTicks <-chan time.Time
	// userIdleSwitch and userIdleProbe are the host_activity seams: nil reads the
	// node's [local] report_user_idle and runs the platform probe. The warn
	// throttle is userIdleWarnedAt (host_activity.go).
	userIdleSwitch   func() bool
	userIdleProbe    func(context.Context) (int64, error)
	userIdleWarnMu   sync.Mutex
	userIdleWarnedAt time.Time
	// readiness caches the node's readiness report (readiness_node.go);
	// readinessCollector and readinessDeps are fixture seams.
	readiness          nodeReadinessState
	readinessCollector func(context.Context) *fleet.Readiness
	readinessDeps      nodeReadinessDeps
	// loginProbeIntervalOf is a fixture seam for `[quota].login_probe_interval`;
	// nil reads this host's fleet config.
	loginProbeIntervalOf func() time.Duration
	// spawnConfigDefault is set when no spawn.json path was configured, so a
	// missing file at the default path means "run on defaults".
	spawnConfigDefault bool
	loadErrorWarned    atomic.Bool
	stallBeatMu        sync.Mutex
	stallBeat          func() *hubStallBeatPayload
}

// NewHubClient validates the public base URL and all local inputs without
// opening a connection. Production accepts only wss URLs; ws is fixture-only.
func NewHubClient(config HubClientConfig) (*HubClient, error) {
	if config.SpawnJournalDir != "" && !filepath.IsAbs(config.SpawnJournalDir) {
		return nil, errors.New("spawn journal directory must be absolute; configure a writable node state directory")
	}
	rawURLs := append([]string(nil), config.URLs...)
	if config.URL != "" {
		rawURLs = append([]string{config.URL}, rawURLs...)
	}
	if len(rawURLs) == 0 {
		return nil, errors.New("hub client configuration is invalid")
	}
	endpoints := make([]string, 0, len(rawURLs))
	seen := make(map[string]struct{}, len(rawURLs))
	for _, raw := range rawURLs {
		for _, item := range strings.Split(raw, ",") {
			endpoint, err := hubWSEndpoint(strings.TrimSpace(item), config.AllowInsecureForTests)
			if err != nil {
				return nil, errors.New("hub client configuration is invalid")
			}
			if _, duplicate := seen[endpoint]; duplicate {
				continue
			}
			seen[endpoint] = struct{}{}
			endpoints = append(endpoints, endpoint)
		}
	}
	if len(endpoints) == 0 || config.MachineID == hubOperatorMachineID || !machineIDPattern.MatchString(config.MachineID) || !validHubToken(config.Token) || !validHubChecks(config.Checks) || (config.CFAccessClientID == "") != (config.CFAccessClientSecret == "") || (config.CFAccessClientID != "" && (!validHubCFAccessValue(config.CFAccessClientID) || !validHubCFAccessValue(config.CFAccessClientSecret))) {
		return nil, errors.New("hub client configuration is invalid")
	}
	wakeRequested := config.FailoverWakeOn != "" || config.FailoverWakeMAC != ""
	var wakeMAC net.HardwareAddr
	if wakeRequested {
		if config.FailoverWakeOn == "" || config.FailoverWakeMAC == "" || config.FailoverWakeOn == hubOperatorMachineID || !machineIDPattern.MatchString(config.FailoverWakeOn) {
			return nil, errors.New("hub client configuration is invalid")
		}
		var wakeErr error
		wakeMAC, wakeErr = parseHubFailoverWakeMAC(config.FailoverWakeMAC)
		if wakeErr != nil {
			return nil, errors.New("hub client configuration is invalid")
		}
	}
	wakeDestination := hubFailoverWakeBroadcastAddress
	if config.failoverWakeDestination != "" {
		address, resolveErr := net.ResolveUDPAddr("udp4", config.failoverWakeDestination)
		if !wakeRequested || resolveErr != nil || address.IP == nil || address.IP.To4() == nil || address.Port <= 0 {
			return nil, errors.New("hub client configuration is invalid")
		}
		wakeDestination = address.String()
	}
	if config.PingInterval <= 0 {
		config.PingInterval = 10 * time.Second
	}
	if config.InitialBackoff <= 0 {
		config.InitialBackoff = time.Second
	}
	if config.MaxBackoff <= 0 {
		config.MaxBackoff = time.Minute
	}
	if config.MaxBackoff < config.InitialBackoff {
		return nil, errors.New("hub client configuration is invalid")
	}
	if config.PreferRetry <= 0 {
		config.PreferRetry = 10 * time.Minute
		if raw := os.Getenv("HUB_PREFER_RETRY"); raw != "" {
			if parsed, err := time.ParseDuration(raw); err == nil && parsed > 0 {
				config.PreferRetry = parsed
			}
		}
	}
	if config.Version == "" {
		config.Version = "panewire-dev"
	}
	if !hubVersionPattern.MatchString(config.Version) {
		return nil, errors.New("hub client configuration is invalid")
	}
	if config.Dial == nil {
		config.Dial = websocket.Dial
	}
	if config.Wait == nil {
		config.Wait = waitHubRetry
	}
	if config.Warn == nil {
		config.Warn = func(string) {}
	}
	if config.Execute == nil {
		config.Execute = executeHubCheck
	}
	if config.helloAckTimeout <= 0 {
		config.helloAckTimeout = defaultHubHelloAckTimeout
	}
	client := &HubClient{
		endpoint: endpoints[0], endpoints: endpoints, machineID: config.MachineID, token: config.Token, cfAccessClientID: config.CFAccessClientID, cfAccessSecret: config.CFAccessClientSecret, accepting: config.Accepting, jobsInboxRoot: config.JobsInboxRoot, spawnConfigPath: defaultHubSpawnConfigPath(config.SpawnConfigPath), spawnConfigDefault: config.SpawnConfigPath == "", spawnJournalDir: config.SpawnJournalDir, spawnTimeoutExtra: 0,
		quotaPoolReconcile: config.QuotaPoolReconcile,
		quotaEmptySince:    make(map[string]time.Time),
		failoverWakeOn:     config.FailoverWakeOn, failoverWakeMAC: wakeMAC, failoverWakeDest: wakeDestination, failoverWakeArmed: wakeRequested,
		helloAckTimeout: config.helloAckTimeout,
		relayControl:    newClientRelayControlState(config),
		checks:          cloneHubChecks(config.Checks), execute: config.Execute,
		pingInterval: config.PingInterval, initialBackoff: config.InitialBackoff, maxBackoff: config.MaxBackoff, preferRetry: config.PreferRetry, version: config.Version,
		dial: config.Dial, wait: config.Wait, warn: config.Warn, info: config.Info, relayInject: config.relayInject, relayCommand: config.relayCommand, hostLoadCollector: config.hostLoadCollector, hostMemoryCollector: config.hostMemoryCollector, sessionCollector: config.sessionCollector, events: make(chan hubClientEvent, 64), completedJobs: make(map[string]uint64), completedReports: make(map[string]struct{}), assignedJobs: make(map[string]uint64),
		jobSessions: make(map[string]sessionCacheEntry),
	}
	client.initArtifacts(fleet.LocalArtifactInstalls())
	setPaneSessionResolver(func(p string) string {
		return client.herdrSessionFor("", p)
	})
	return client, nil
}

const hubFailoverWakeBroadcastAddress = "255.255.255.255:9"

func parseHubFailoverWakeMAC(raw string) (net.HardwareAddr, error) {
	mac, err := net.ParseMAC(raw)
	if err != nil || len(mac) != 6 {
		return nil, errors.New("invalid failover wake MAC")
	}
	return append(net.HardwareAddr(nil), mac...), nil
}

func hubWakeMagicPacket(mac net.HardwareAddr) []byte {
	if len(mac) != 6 {
		return nil
	}
	packet := make([]byte, 6+16*len(mac))
	for index := 0; index < 6; index++ {
		packet[index] = 0xff
	}
	for index := 6; index < len(packet); index += len(mac) {
		copy(packet[index:], mac)
	}
	return packet
}

func sendHubFailoverWakePacket(ctx context.Context, destination string, mac net.HardwareAddr) error {
	if ctx.Err() != nil || len(mac) != 6 {
		return errors.New("failover wake unavailable")
	}
	address, err := net.ResolveUDPAddr("udp4", destination)
	if err != nil || address.IP == nil || address.IP.To4() == nil || address.Port <= 0 {
		return errors.New("failover wake unavailable")
	}
	connection, err := net.DialUDP("udp4", nil, address)
	if err != nil {
		return errors.New("failover wake unavailable")
	}
	defer connection.Close()
	deadline := time.Now().Add(5 * time.Second)
	if contextDeadline, exists := ctx.Deadline(); exists && contextDeadline.Before(deadline) {
		deadline = contextDeadline
	}
	if err := connection.SetWriteDeadline(deadline); err != nil {
		return errors.New("failover wake unavailable")
	}
	packet := hubWakeMagicPacket(mac)
	if written, err := connection.Write(packet); err != nil || written != len(packet) {
		return errors.New("failover wake unavailable")
	}
	return nil
}

func validHubCFAccessValue(value string) bool {
	if value == "" || len(value) > 512 {
		return false
	}
	for _, character := range value {
		if character < 0x20 || character == 0x7f {
			return false
		}
	}
	return true
}

func hubWSEndpoint(raw string, allowInsecureForTests bool) (string, error) {
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || (parsed.Path != "" && parsed.Path != "/") {
		return "", errors.New("invalid hub URL")
	}
	switch parsed.Scheme {
	case "wss":
	case "ws":
		if !allowInsecureForTests {
			return "", errors.New("invalid hub URL")
		}
	default:
		return "", errors.New("invalid hub URL")
	}
	parsed.Path = "/v1/agent"
	return parsed.String(), nil
}

func waitHubRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// Publish queues one closed-vocabulary event without blocking daemon work. A
// full relay queue drops only that optional event and emits a constant warning.
func (client *HubClient) Publish(kind string, payload any) bool {
	if !knownHubEventKind(kind) {
		return false
	}
	encoded, err := json.Marshal(payload)
	if err != nil || len(encoded) == 0 || !json.Valid(encoded) {
		return false
	}
	var object map[string]json.RawMessage
	if json.Unmarshal(encoded, &object) != nil || object == nil {
		return false
	}
	event := hubClientEvent{Kind: kind, Payload: append(json.RawMessage(nil), encoded...)}
	select {
	case client.events <- event:
		return true
	default:
		client.warn("hub event queue full; dropping optional event")
		return false
	}
}

// Run reconnects until its context is canceled. Any hub error is isolated to
// this goroutine: it never propagates into local daemon loops.
var hubRequestIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,96}$`)

func validHubRequestID(value string) bool { return hubRequestIDPattern.MatchString(value) }

func (client *HubClient) Run(ctx context.Context) {
	processStart := client.nowUTC()
	if !client.awaitSpawnJournalAtStart(ctx) {
		return
	}
	client.rearmWatchers()
	if ctx.Err() != nil {
		return
	}
	client.recoverArtifactInstalls(ctx)
	if ctx.Err() != nil {
		return
	}
	go client.sweepNodeWorktreeHolds(ctx)
	client.startSpawnRecovery(ctx, processStart)
	go client.runCreditRejectionRecovery(ctx)
	go client.runLaneReconcile(ctx)
	go client.runPoolHolds(ctx)
	go client.runBrowserListing(ctx)
	go client.runTaskPaneSweep(ctx)
	go client.runJobDirTTL(ctx)
	go client.runCheckoutRevisit(ctx)
	go client.runQuotaPoolReconcile(ctx)
	go client.runHubCloseSettle(ctx)
	go client.runCapabilityProbes(ctx)
	go client.runArtifactProbes(ctx)
	if client.statePublish {
		go client.runFleetQuota(ctx)
	}
	backoff := client.initialBackoff
	var redialUntil time.Time
	firstRedial := false
	for {
		if ctx.Err() != nil {
			return
		}
		connection, endpoint, err := client.dialAny(ctx)
		if err == nil {
			backoff = client.initialBackoff
			client.endpoint = endpoint
			started := time.Now()
			err = client.serve(ctx, connection)
			// Nothing else reports why a session ended, and the error itself is
			// dropped below: the class and the peer's close code are what a
			// reconnect storm is diagnosed from (hk 4981).
			reason, closeCode := hubSessionEndReason(err)
			client.warnMessage(fmt.Sprintf("hub session ended reason=%s close_code=%d uptime=%s", reason, closeCode, time.Since(started).Round(time.Millisecond)))
			_ = connection.CloseNow()
			// A session that was up has just ended: the hub most likely
			// restarted, so come back on the fast schedule (hub_redial.go).
			redialUntil, firstRedial = time.Now().Add(hubRedialFastWindow), true
		}
		if ctx.Err() != nil {
			return
		}
		// Neither error nor endpoint data is included: a transport response can
		// reflect a credential or bearer value through an intermediary.
		client.warn("hub unavailable; retrying")
		delay := backoff
		if time.Now().Before(redialUntil) {
			delay = hubRedialDelay(backoff, firstRedial)
			firstRedial = false
		}
		if client.wait(ctx, delay) != nil {
			return
		}
		backoff = nextHubBackoff(backoff, client.maxBackoff)
	}
}

// creditRearmInterval paces the credit publication re-arm pass: the retry
// loop (runCreditRejectionRecovery) and the node ledger's credit_rearm stale
// rule share it.
const creditRearmInterval = 5 * time.Minute

// A failed shared-store write is retained in the job ledger. Retry bounded
// watcher runs independently of the pane and the fleet-state publisher.
func (client *HubClient) runCreditRejectionRecovery(ctx context.Context) {
	if client.jobsInboxRoot == "" {
		return
	}
	ticker := time.NewTicker(creditRearmInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			client.nodeLoopTick(nodeCreditRearm)
			config, _, err := client.resolveHubSpawnConfig()
			if err == nil {
				err = fleet.RearmPendingCreditWatchers(filepath.Join(client.jobsInboxRoot, "jobs"), config.HERDRSession, client.rearmStart, func(id string) { slog.Info("credit publication re-armed", "job", id) })
			}
			if err != nil {
				slog.Warn("credit publication re-arm failed", "error", err)
				client.nodeLoopNoteError(nodeCreditRearm)
			}
		}
	}
}

func (client *HubClient) rearmWatchers() {
	if client.jobsInboxRoot == "" {
		return
	}
	config, _, err := client.resolveHubSpawnConfig()
	if err == nil {
		err = fleet.RearmNodeWatchers(filepath.Join(client.jobsInboxRoot, "jobs"), config.HERDRSession, client.rearmStart, func(id string) { slog.Info("completion watcher re-armed", "job", id) })
	}
	if err != nil {
		slog.Warn("completion watcher re-arm failed", "error", err)
	}
}

func (client *HubClient) dialHeaders(endpoint string) http.Header {
	headers := make(http.Header)
	headers.Set(hubMachineIDHeader, client.machineID)
	headers.Set(hubAuthorizationHeader, "Bearer "+client.token)
	parsed, _ := url.Parse(endpoint)
	// A tailnet endpoint authenticates with the hub token only. Cloudflare
	// Access credentials are deliberately never sent to a numeric tailnet peer.
	if client.cfAccessClientID != "" && (parsed == nil || !isTailnetIPv4(net.ParseIP(parsed.Hostname()))) {
		headers.Set("CF-Access-Client-Id", client.cfAccessClientID)
		headers.Set("CF-Access-Client-Secret", client.cfAccessSecret)
	}
	return headers
}

func (client *HubClient) dialAny(ctx context.Context) (*websocket.Conn, string, error) {
	var last error
	for _, endpoint := range client.endpoints {
		connection, _, err := client.dial(ctx, endpoint, &websocket.DialOptions{HTTPHeader: client.dialHeaders(endpoint)})
		if err == nil {
			return connection, endpoint, nil
		}
		last = err
	}
	return nil, "", last
}

// dialPreferred is non-disruptive: it never touches the current socket unless
// a better endpoint has completed its TCP/WebSocket handshake.
func (client *HubClient) dialPreferred(ctx context.Context) (*websocket.Conn, string, bool) {
	current := 0
	for index, endpoint := range client.endpoints {
		if endpoint == client.endpoint {
			current = index
			break
		}
	}
	for _, endpoint := range client.endpoints[:current] {
		connection, _, err := client.dial(ctx, endpoint, &websocket.DialOptions{HTTPHeader: client.dialHeaders(endpoint)})
		if err == nil {
			return connection, endpoint, true
		}
	}
	return nil, "", false
}

func nextHubBackoff(current, maximum time.Duration) time.Duration {
	if current >= maximum || current > maximum/2 {
		return maximum
	}
	return current * 2
}

type hubClientConnection struct {
	// acceptsSignals is whether this connection's hub advertised host_signals. It
	// lives on the connection so a late reader of an old one cannot set it for
	// the next, which may reach an older hub.
	acceptsSignals atomic.Bool
	// acceptsReadiness is the same for hubFeatureReadiness (readiness_node.go).
	acceptsReadiness atomic.Bool
	// acceptsLaneEventPane is the same for hubFeatureLaneEventPane
	// (lane_event_sender.go).
	acceptsLaneEventPane atomic.Bool
	// acceptsLaneEventPriority is the same for hubFeatureLaneEventPriority
	// (lane_event_sender.go).
	acceptsLaneEventPriority atomic.Bool
	// acceptsLaneEventLong is the same for hubFeatureLaneEventLong
	// (lane_event_long.go).
	acceptsLaneEventLong atomic.Bool
	// featuresKnown is set once this connection's hub.features arrived. Until
	// then, or until the hub answers, a lane.event is held (laneEventsKnown).
	featuresKnown atomic.Bool
	// acceptsCloseStatusCompleted is the same for
	// hubFeatureCloseStatusCompleted (node_pane_close_op.go).
	acceptsCloseStatusCompleted atomic.Bool
	// acceptsPaneCaptureDoc is the same for hubFeaturePaneCaptureDoc
	// (node_command.go).
	acceptsPaneCaptureDoc atomic.Bool
	// acceptsWorktreeListDetail is the same for hubFeatureWorktreeListDetail
	// (node_command.go).
	acceptsWorktreeListDetail        atomic.Bool
	acceptsWorktreeListFailureDetail atomic.Bool
	// acceptsHostActivity is the same for hubFeatureHostActivity
	// (host_activity.go).
	acceptsHostActivity atomic.Bool
	// acceptsCheckoutPull is the same for hubFeatureCheckoutPull
	// (node_checkout_pull.go).
	acceptsCheckoutPull atomic.Bool
	// acceptsEndedPanes is the same for hubFeatureEndedPanes
	// (node_pane_sweep.go): the heartbeat may carry the sweep's open-pane count.
	acceptsEndedPanes atomic.Bool
	// acceptsResultID is the same for hubFeatureResultID (result_identity.go):
	// a job.completed carries result_id only to such a hub.
	acceptsResultID atomic.Bool
	// acceptsFinalLost is the same for hubFeatureFinalLost (hub_jobs_client.go):
	// the final field of a job.lost goes only to such a hub.
	acceptsFinalLost            atomic.Bool
	acceptsLaunchProof          atomic.Bool
	acceptsLaunchFaultSuccessor atomic.Bool
	// acceptsCheckoutSparse is the same for hubFeatureCheckoutSparse
	// (checkout_sparse.go): the spawn result may carry checkout_mode.
	acceptsCheckoutSparse atomic.Bool
	// acceptsCheckoutBranch is the same for hubFeatureCheckoutBranch
	// (checkout_branch.go): the spawn result may carry checkout_mode "branch".
	acceptsCheckoutBranch atomic.Bool
	// acceptsSpawnStageSubmit is the same for hubFeatureSpawnStageSubmit
	// (spawn_stage.go): the spawn result's stage_ms may carry "submit".
	acceptsSpawnStageSubmit atomic.Bool
	// acceptsSpawnStageCheckout is the same for hubFeatureSpawnStageCheckout
	// (spawn_stage.go): the spawn result's stage_ms may carry the checkout
	// sub-stage keys.
	acceptsSpawnStageCheckout atomic.Bool
	// acceptsNodeLoops is the same for hubFeatureNodeLoops
	// (node_loop_ledger.go): the heartbeat may carry the node's loop ledger.
	acceptsNodeLoops atomic.Bool
	// acceptsHostDisk is the same for hubFeatureHostDisk (host_disk.go).
	acceptsHostDisk atomic.Bool
	// acceptsHostMemorySwapTotal is the same for hubFeatureHostMemorySwapTotal
	// (checks.go): host_memory may carry swap_total_mb.
	acceptsHostMemorySwapTotal atomic.Bool
	// acceptsRelayUncertainBatch is the same for hubFeatureRelayUncertainBatch
	// (busy_relay.go): the one summary of an uncertain batch goes only to such a hub.
	acceptsRelayUncertainBatch atomic.Bool
	// featuresReady is closed once this connection's hub.features is read
	// (markFeaturesReady). An uncertain batch decided earlier waits on it.
	featuresReady chan struct{}
	featuresOnce  sync.Once
	connection    *websocket.Conn
	writeMu       hubWriteMutex
	// closed is closed when the session on this connection ends; a nil
	// channel (a test peer) never ends.
	closed chan struct{}
}

type hubOutboundMessage struct {
	// checkoutBranchReply is set on a node-delivered spawn whose hub listed
	// checkout_branch_v1: that hub's result parser reads the detail a
	// successor refusal names, which an older one would refuse (hk 5118).
	// It never crosses the wire; the node adds no field for it.
	checkoutBranchReply bool
	Type                string
	Features            []string
	Machine             string
	Phase               string
	EmittedAt           time.Time
	JobID               string
	Epoch               uint64
	Pane                string
	Text                string
	DeliverPolicy       string
	NotifyType          string
	Kind                string
	ReportPath          string
	Reason              string
	EventID             int64
	Lane                string
	ProducerEventID     string
	NoRoute             bool
	RoutedLane          string
	IdleWakeEventID     string
	Eligible            bool
	RequestID           string
	CWDKey              string
	BriefInline         string
	BriefDoc            string
	Checkout            *hubSpawnCheckout
	Args                []string
	DeadlineMS          int64
	ExpiresMS           int64 // the request's absolute expiry; read by a spawn_expires_v1 node
	StartByMS           int64 // grant-required attempt: the node starts only with a hub grant by then
	Granted             bool  // job.spawn.grant answer
	OperatorAuthorized  bool
	SuccessorEligible   bool `json:"successor_eligible,omitempty"`
	WaitSeconds         int
	CommandOp           string
	CommandArgs         json.RawMessage
	RecvSeq             int64 // local read-loop order; never part of the wire shape.
}

func defaultHubRelayInject(ctx context.Context, pane, text string) bool {
	outcome := defaultHubRelayInjectVerdict(ctx, pane, text, nil).Outcome
	return outcome == relayInjectDelivered || outcome == relayInjectQueued
}

// relayInjectOutcome is the three-way result of one relay inject (#547,
// hk:doc decision/2026-09-21/task547-esc-relay-contract). A bool could only
// say delivered or retry, and a retry re-injects -- which duplicates the
// message whenever it is in fact already sitting in the pane.
type relayInjectOutcome int

const (
	relayInjectDelivered relayInjectOutcome = iota
	// relayInjectRetryable: herdr rejected the send, so nothing was typed
	// and re-injecting cannot duplicate. A verdict the verification reads
	// cannot prove is never retryable -- the text may already be in the
	// pane (#683).
	relayInjectRetryable
	// relayInjectMaybeInPane: the message may already be in the pane
	// (composer, queue, or transcript). Never inject it again.
	relayInjectMaybeInPane
	// relayInjectQueued: the harness accepted the message into its
	// submit-later queue while it was busy -- claude and codex show their
	// queue banner, devin its own queue state. No return keypress -- that
	// would cut the running turn -- and no retry: the harness submits its
	// queue when the turn ends.
	relayInjectQueued
)

type relayInjectResult struct {
	Outcome relayInjectOutcome
	Harness string
	// Evidence names the read source and rule behind Outcome
	// ("recent-unwrapped:nonce_echo", "queued_banner", ...), prefixed by
	// the phase that produced it ("presend:", "after_return:").
	Evidence string
	// Proven lists the nonce tokens seen on the pane, so a batch deliver()
	// can mark each member separately: a member whose own nonce is missing
	// is unconfirmed even when the batch itself landed. nil applies the
	// outcome to the whole group (fixture stubs and the
	// no-submission-evidence carve-out).
	Proven []string
	// Steered says the text was typed into a working pane under the screen rule
	// (hk 12408): an unproven send of it is never typed again.
	Steered bool
}

// defaultHubRelayInjectVerdict injects text into pane. members are the texts
// of the held items batched into text (nil for a direct inject); the devin
// path checks each one before typing.
func defaultHubRelayInjectVerdict(ctx context.Context, pane, text string, members []string) relayInjectResult {
	harness, status := relayInjectAgent(ctx, pane)
	if refusal, unreadable := relayUnreadableRefusal(ctx, harness, status); unreadable {
		return refusal
	}
	if why := relayOmpBlockedRefusal(ctx, harness, status); why != "" {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: why}
	}
	result := relayInjectForHarness(withRelaySteer(ctx, harness, status), pane, harness, text, members)
	if result.Outcome == relayInjectMaybeInPane {
		return result
	}
	// The harness was read before the send so devin could take its own path.
	// If the pane's agent changed while this inject ran, the verdict was
	// made with the wrong harness's rules and proves nothing.
	if after := relayInjectHarness(ctx, pane); harness != "" && after != "" && !strings.EqualFold(after, harness) {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: after, Evidence: "harness_changed:" + harness + "->" + after}
	}
	return result
}

func relayInjectForHarness(ctx context.Context, pane, harness, text string, members []string) relayInjectResult {
	return relayInjectForHarnessGuarded(ctx, pane, harness, text, members, nil)
}

func relayInjectForHarnessGuarded(ctx context.Context, pane, harness, text string, members []string, guard func(string) bool) (final relayInjectResult) {
	if strings.EqualFold(harness, "devin") {
		return devinRelayInjectGuarded(ctx, pane, text, members, guard)
	}
	// #683: read the pane before typing, on every attempt. The visible read
	// doubles as the #626 'before' snapshot for the return-once rule: a
	// chip seen afterwards is provably this inject's own only if this read
	// had no chip. Transcript evidence here never withholds the paste --
	// three tester rounds each found a silent-loss variant in presend
	// identity matching (shared head fragment, shared head+tail, wrap
	// boundary), and the round-4 directive trades a duplicate for a silent
	// drop. A replay of an already-landed row therefore types again and is
	// proven by the postsend nonce; what presend still checks is only the
	// composer, where a pending paste would be mangled by a second one.
	presend := relayReadPane(ctx, pane, harness)
	// hk 12408: a directive is typed into a working pane only when this read
	// shows it can be proven there. Otherwise nothing is typed and the row
	// stays held, ahead of every verdict below, all of which end it.
	steering := false
	if status, marked := relaySteerFrom(ctx); marked {
		if why := relaySteerRefusal(harness, status, presend); why != "" {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: relaySteerHoldEvidence + why}
		}
		steering = true
	}
	defer func() { final.Steered = steering }()
	// hk 12534: a row no steer mark covers is typed into an omp pane only when
	// its screen shows neither an open dialog nor an unlocated composer, and
	// the pane can be read.
	if refusal := relayOmpScreenRefusal(ctx, harness, presend); refusal != "" {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: refusal}
	}
	if !presend.visibleOK {
		// The composer is located only in the visible read, so without it
		// the one presend check cannot run -- and typing blind is exactly
		// how a pending paste gets a second copy pasted on top of it
		// (PR 87 CodeRabbit). Same fail-closed shape as devin's
		// presend:read_failed.
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "presend:unproven:read_failed"}
	}
	// hk 11019: ahead of every other judgement of the screen. Claude's account
	// choice preselects "Exit Claude Code", so the return of a send ends the
	// session.
	if accountPromptShown(harness, presend.visible) {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: relayAccountPromptEvidence}
	}
	// hk 11936: agy's plan-limit dialog preselects "Upgrade your plan", so the
	// Enter of a send there buys a plan.
	if quotastop.AgyQuotaDialogShown(harness, presend.visible) {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: relayAgyQuotaDialogEvidence}
	}
	if guard != nil && !guard(presend.visible) {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "presend:guard_rejected"}
	}
	// A queue banner already up before this paste is an older queue, so it
	// excludes the queued rule for the postsend reads (tester N-r2-3).
	presendQueued := relayQueuedBanner(harness, presend.visible)
	if result, _, _ := relayClassifyReads(harness, presend, text, false, presendQueued); result == "composer_residue" {
		// An earlier attempt's paste may still be sitting in the composer.
		// The return-once contract submits it only when the composer
		// provably holds nothing but this text; with no earlier read a
		// paste chip is unowned and never earns a keypress.
		return relayVerifyOutcome(ctx, pane, harness, text, "", "presend:", presendQueued, false, presend)
	}
	adapter, known := relayAdapterFor(harness)
	if known && adapter.composerRow != nil {
		// hk 5413: omp's one-row composer is found at presend, and a draft in
		// it that is not this row's residue is not ours to type over. An
		// unlocated composer is refused too: nothing can then show whether a
		// pending paste is already sitting in it.
		if state := relayComposerState(harness, presend.visible); state != "composer_empty" {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "presend:" + state}
		}
	}
	if known && adapter.turnRunning != nil && len(members) > 1 && adapter.turnRunning(presend.visible) {
		// hk 12359: nothing is typed; the caller sends the rows one by one.
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: relayBatchRowByRowEvidence}
	}
	if known && adapter.paneTransport {
		// cmd presses return right after the text, so a draft already in the
		// composer would be submitted with the relay text appended to it. Type
		// only into a composer that is located and empty; otherwise the pane
		// is left as it is. The evidence has no "unproven:" for a draft, so the
		// one immediate retry never fires on it.
		//
		// The plain visible read cannot tell a dim prompt suggestion from a
		// draft, and an idle cmd pane shows a suggestion in its empty composer,
		// so the check reads the ANSI screen and applies the dim rule the reap
		// uses (relayAnsiComposerState). An unreadable screen is
		// "unproven:read_failed": nothing was typed, so the retry is harmless.
		ansi, err := relayReadPaneANSI(ctx, pane)
		if err != nil {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "presend:unproven:read_failed"}
		}
		if state := relayAnsiComposerState(ansi); state != "composer_empty" {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "presend:" + state}
		}
	}
	if err := relaySendText(ctx, pane, harness, text); err != nil {
		if known && adapter.paneTransport {
			// herdr may have typed part of the text before failing, and a
			// re-type on top of it would submit both. The verdict is final:
			// relayRetriesOnce does not retry it.
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "send_text_failed"}
		}
		// herdr rejected the agent prompt; the next attempt's presend check
		// decides whether a retry would duplicate anything it typed.
		return relayInjectResult{Outcome: relayInjectRetryable, Harness: harness, Evidence: "prompt_failed"}
	}
	returnSpent := false
	defer func() {
		// The one return went out and the composer still draws this text after
		// the whole observation window. A retry would meet its own text in the
		// composer in presend and press a second return, so the verdict is
		// final: it carries no "unproven:" and relayRetriesOnce leaves it.
		if returnSpent && final.Outcome == relayInjectMaybeInPane && strings.HasSuffix(final.Evidence, "unproven:composer_pending") {
			final.Evidence = "return_unconfirmed:composer_pending"
		}
	}()
	if known && adapter.paneTransport {
		// The pane transport is the spawn path's pair, not one call: pane
		// send-text only types, so the submit is its own keypress. It goes
		// through the same gate as every other harness's return: the composer
		// is read after the text landed, and the keypress is pressed only if
		// that composer holds nothing but this inject's text (a draft typed
		// between the two calls would be submitted with it). A failing return
		// leaves the text typed but unsubmitted, which is maybe-in-pane, never
		// a re-inject.
		after := relayReadPane(ctx, pane, harness)
		if !after.visibleOK {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "return_withheld:composer_unread"}
		}
		if safe, why := relayCmdReturnGate(ctx, pane, harness, text, presend.visible, after.visible); !safe {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "return_withheld:" + why}
		}
		if relaySendReturn(ctx, pane, harness) != nil {
			return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: "return_failed"}
		}
		returnSpent = true
	}
	result := relayVerifyOutcome(ctx, pane, harness, text, presend.visible, "", presendQueued, returnSpent, relayReadPane(ctx, pane, harness).withPresend(presend).withStaleScreen(ctx, pane))
	if !known || !adapter.observe || (!strings.HasPrefix(result.Evidence, "unproven:") && !(strings.EqualFold(harness, "claude") && result.Evidence == "after_return:composer_divider")) || len(relayNoncesIn(text)) == 0 {
		return result
	}
	// A harness can accept input while busy before it appears in either read.
	// Observe only: another prompt or return could duplicate or alter input.
	deadline := time.NewTimer(relayObserveWindow)
	defer deadline.Stop()
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	// hk 12359: a composer seen holding something after the send, by a harness
	// whose presend found it empty, means the send arrived there. Without proof
	// that is not the empty composer of a send that never did, which is retried.
	held, last := false, ""
	unproven := func() relayInjectResult {
		if held && result.Evidence == "unproven:composer_empty" {
			result.Evidence = "unproven:composer_cleared"
			if last == "composer_pending" {
				result.Evidence = "unproven:composer_pending"
			}
		}
		return result
	}
	for {
		select {
		case <-ctx.Done():
			return unproven()
		case <-deadline.C:
			return unproven()
		case <-tick.C:
			reads := relayReadPane(ctx, pane, harness).withPresend(presend).withStaleScreen(ctx, pane)
			if adapter.drawsLate && reads.visibleOK {
				last = relayComposerState(harness, reads.visible)
				held = held || last == "composer_pending"
			}
			classification, rule, proven := relayClassifyReads(harness, reads, text, true, presendQueued)
			switch classification {
			case "marker_observed":
				return relayInjectResult{Outcome: relayInjectDelivered, Harness: harness, Evidence: rule, Proven: proven}
			case "queued":
				return relayInjectResult{Outcome: relayInjectQueued, Harness: harness, Evidence: rule, Proven: proven}
			}
		}
	}
}

// relayBatchRowByRowEvidence is the verdict on a batch that was not typed
// because the pane would show only its first nonce.
const relayBatchRowByRowEvidence = "presend:batch_row_by_row"

type relaySessionKey struct{}

type sessionCacheEntry struct {
	session  string
	cachedAt time.Time
}

var activePaneSessionResolver atomic.Pointer[func(pane string) string]

func setPaneSessionResolver(resolver func(pane string) string) {
	activePaneSessionResolver.Store(&resolver)
}

func activePaneSession(pane string) string {
	if r := activePaneSessionResolver.Load(); r != nil && *r != nil {
		return (*r)(pane)
	}
	return ""
}

func withRelaySession(ctx context.Context, session string) context.Context {
	if session == "" {
		return ctx
	}
	return context.WithValue(ctx, relaySessionKey{}, session)
}

func relaySessionFrom(ctx context.Context) (string, bool) {
	session, ok := ctx.Value(relaySessionKey{}).(string)
	return session, ok && session != ""
}

func relaySessionFromContext(ctx context.Context, pane string) string {
	if session, ok := relaySessionFrom(ctx); ok && session != "" {
		return session
	}
	if pane != "" {
		if session := activePaneSession(pane); session != "" {
			return session
		}
	}
	return firstNonempty(os.Getenv("HERDR_SESSION"), "default")
}

func herdrCommand(ctx context.Context, pane string, args ...string) *exec.Cmd {
	session := relaySessionFromContext(ctx, pane)
	cmd := exec.CommandContext(ctx, herdrExecutable(), args...)
	cmd.Env = hubSpawnEnvironment(os.Environ(), session)
	return cmd
}

func herdrCommandOutput(ctx context.Context, pane string, args ...string) ([]byte, error) {
	return herdrCommand(ctx, pane, args...).Output()
}

func herdrCommandRun(ctx context.Context, pane string, args ...string) error {
	return herdrCommand(ctx, pane, args...).Run()
}

// relaySendText types text into pane. A pane-level harness (cmd) gets the
// pane call, because herdr refuses agent prompt for it with agent_not_ready
// (hk 3330); every other harness keeps herdr's agent prompt. The caller
// decides what a failure means.
func relaySendText(ctx context.Context, pane, harness, text string) error {
	if adapter, ok := relayAdapterFor(harness); ok && adapter.paneTransport {
		return herdrCommandRun(ctx, pane, "pane", "send-text", pane, text)
	}
	return herdrCommandRun(ctx, pane, "agent", "prompt", pane, text)
}

// relaySendReturn presses return in pane, at the same level as the text: a
// pane-level harness has no agent for herdr to address, and mixing the two
// would type through one transport and submit through another.
func relaySendReturn(ctx context.Context, pane, harness string) error {
	if adapter, ok := relayAdapterFor(harness); ok && adapter.paneTransport {
		return herdrCommandRun(ctx, pane, "pane", "send-keys", pane, "return")
	}
	return herdrCommandRun(ctx, pane, "agent", "send-keys", pane, "return")
}

func relayInjectHarness(ctx context.Context, pane string) string {
	harness, _ := relayInjectAgent(ctx, pane)
	return harness
}

// relayInjectAgent reads the harness and the status of the agent in pane, both
// "" when herdr cannot say.
func relayInjectAgent(ctx context.Context, pane string) (harness, status string) {
	out, err := herdrCommandOutput(ctx, pane, "agent", "get", pane)
	if err != nil {
		return "", ""
	}
	status, _ = parseRelayAgentStatus(out)
	return parseRelayAgentHarness(out), status
}

// parseRelayAgentHarness names the harness a herdr agent get reply reports:
// its harness, else its kind, else its agent name.
func parseRelayAgentHarness(raw []byte) string {
	var response struct {
		Result struct {
			Agent struct {
				Agent   string `json:"agent"`
				Harness string `json:"harness"`
				Kind    string `json:"kind"`
			} `json:"agent"`
		} `json:"result"`
	}
	if json.Unmarshal(raw, &response) != nil {
		return ""
	}
	// One normalized identity for every dispatch and proof check that follows:
	// a padded or differently cased name must not fall past a switch on the
	// lower-case harness and reach a rule that cannot tell a pending paste.
	for _, candidate := range []string{response.Result.Agent.Harness, response.Result.Agent.Kind, response.Result.Agent.Agent} {
		if name := strings.ToLower(strings.TrimSpace(candidate)); name != "" {
			return name
		}
	}
	return ""
}

// harnessHasSubmissionEvidence reports whether classifySubmission can ever
// prove this harness's submission one way or the other. It serves the direct
// `panewire prompt` path only; the relay proves a delivery through
// relayHarnessAdapters and has no such carve-out (hk 3276). queued and
// marker_observed are gated on harness being claude, codex, or devin (see
// classifySubmission); any other harness (one that exposes no prompt in
// recent-unwrapped at all -- see 2026-09-14 fleet notes) can only ever
// land on composer_residue (and only if it happens to emit claude's literal
// paste-chip text, which most don't) or unproven. See the unproven carve-out
// below for why that distinction matters. The hub relay sends devin through
// devinRelayInject (#547) instead, so it never reaches this carve-out there.
//
// cmd draws claude's composer (see promptComposer), so classifyPromptSubmission
// can locate its live composer and prove an echo the same way; without that it
// would stop here as unproven and a hand relay through `panewire prompt` could
// never confirm (hk 3330).
func harnessHasSubmissionEvidence(harness string) bool {
	return strings.EqualFold(harness, "claude") || strings.EqualFold(harness, "codex") || strings.EqualFold(harness, "devin") || strings.EqualFold(harness, "cmd")
}

// relayComposerSoleChipRE is claude's paste chip alone, after
// compactWhitespace: "[Pasted text #1 +12 lines]" -> "[Pastedtext#1+12lines]".
var relayComposerSoleChipRE = regexp.MustCompile(`^\[Pastedtext#\d+(?:\+\d+lines?)?\]$`)

// devinComposerQueueHint is devin's composer while it holds a queued message,
// captured live (see devinQueued); Enter there sends the whole queue.
const devinComposerQueueHint = "Press Enter to send queued messages now"

// relayComposer returns the live composer's text for harness, without the
// prompt glyph and with whitespace removed, and whether it was located.
// Only claude and devin draw a composer between two dividers; codex draws
// none and its placeholder is plain text, so its composer is never located.
func relayComposer(harness, screen string) (string, bool) {
	adapter, ok := relayAdapterFor(harness)
	if !ok {
		return "", false
	}
	if adapter.composerRow != nil {
		lines := strings.Split(screen, "\n")
		row, ok := adapter.composerRow(lines)
		if !ok {
			return "", false
		}
		// The composer is the glyph row and its wrap continuations below it. The
		// hint is a placeholder only when it is the whole of an empty composer:
		// the glyph row holds exactly the glyph and a hint, and nothing is
		// below it. A draft that starts with or contains the same text is
		// composer text and is read whole (mergewake 734).
		first, rest := lines[row], lines[row+1:]
		if strings.TrimSpace(strings.Join(rest, "")) == "" && adapter.emptyComposerRow(first) {
			return "", true
		}
		text := strings.Join(append([]string{first}, rest...), "\n")
		return strings.TrimPrefix(compactWhitespace(text), adapter.composerGlyph), true
	}
	if adapter.composerEdge == nil {
		return "", false
	}
	region, ok := composerRegionWith(screen, adapter.composerEdge)
	if !ok {
		return "", false
	}
	return strings.TrimPrefix(compactWhitespace(region), adapter.composerGlyph), true
}

// relayComposerReturnSafe reports whether one return keypress on screen can
// only submit what this inject typed (#626, hk:doc
// task/2026-09-24/phantom-suggestion-submitted). A composer is not
// necessarily empty before an inject: a Claude Code prompt suggestion or an
// unsent draft reads as plain composer text in herdr agent read, and herdr's
// paste lands after it. So return is allowed only when the live composer is
// located and holds:
//
//   - nothing;
//   - exactly text, ignoring whitespace, which wrapping and continuation
//     indents change;
//   - a single paste chip, but only if before -- the screen read just before
//     the paste -- shows a located composer with no chip: a chip hides its
//     content, so only its absence beforehand proves it is this inject's;
//   - devin only: its queue hint, but only if before shows no queue: the
//     keypress sends every queued message, not just this one.
//
// Anything else, including a composer that cannot be located, withholds the
// return. The rule names are the evidence recorded with the outcome.
func relayComposerReturnSafe(harness, screen, text, before string) (bool, string) {
	// hk 12408: beside an open dialog a return answers the dialog, and into a
	// running omp turn it can end the turn.
	if relayHarnessDialogOpen(harness, screen) {
		return false, "dialog_open"
	}
	if relayReturnAbortsTurn(harness, screen) {
		return false, "turn_running"
	}
	content, ok := relayComposer(harness, screen)
	if !ok {
		return false, "composer_unlocated"
	}
	switch {
	case content == "":
		return true, "composer_empty"
	case content == compactWhitespace(text):
		return true, "composer_self"
	case relayComposerSoleChipRE.MatchString(content):
		if prior, ok := relayComposer(harness, before); !ok || strings.Contains(prior, "[Pastedtext#") {
			return false, "composer_chip_unowned"
		}
		return true, "composer_self_chip"
	case strings.EqualFold(harness, "devin") && content == compactWhitespace(devinComposerQueueHint):
		if _, ok := relayComposer(harness, before); !ok || devinQueued(before) {
			return false, "composer_queue_unowned"
		}
		return true, "composer_queue_hint"
	}
	return false, "composer_foreign"
}

// relayCmdDrawWindow bounds how long the pane-transport return gate re-reads a
// composer that has not finished drawing the text just typed (hk 3419).
var relayCmdDrawWindow = 2 * time.Second

// relayCmdReturnGate is relayComposerReturnSafe for the read taken right after
// pane send-text. herdr returns before the harness has drawn the text, so that
// first read can still show the composer as it was before the send, or only
// the head of a long text, and either one reads as composer_foreign (hk 3419).
// While the composer is still drawing, empty included, it is re-read until it
// shows the whole text or relayCmdDrawWindow passes; an empty composer at the
// end of the window keeps the composer_empty rule it had before. These reads type nothing and press
// nothing. A composer that holds anything else, such as a draft before or
// after the text or another nonce, is withheld at once.
//
// A gate that re-read logs one line with its rule, the number of re-reads and
// how long they took, so a live occurrence shows whether drawing lag was the
// cause. The line never carries the composer or the text.
func relayCmdReturnGate(ctx context.Context, pane, harness, text, before, screen string) (safe bool, why string) {
	safe, why = relayComposerReturnSafe(harness, screen, text, before)
	start := time.Now()
	rereads := 0
	defer func() {
		if rereads > 0 {
			slog.Info("relay cmd return gate settled", "pane", pane, "harness", harness, "rule", why, "rereads", rereads, "elapsed_ms", time.Since(start).Milliseconds())
		}
	}()
	deadline := start.Add(relayCmdDrawWindow)
	// An empty composer reads composer_empty, which is safe, but right after
	// the send it is the composer before the text was drawn: a return there
	// would submit nothing and leave the text unsent. It is re-read the same
	// way.
	for (why == "composer_foreign" || why == "composer_empty") && relayComposerStillDrawing(harness, screen, text, before) && time.Now().Before(deadline) {
		timer := time.NewTimer(100 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return safe, why
		case <-timer.C:
		}
		rereads++
		reads := relayReadPane(ctx, pane, harness)
		if !reads.visibleOK {
			return false, "composer_unread"
		}
		screen = reads.visible
		safe, why = relayComposerReturnSafe(harness, screen, text, before)
	}
	return safe, why
}

// relayComposerStillDrawing reports whether screen's composer can be text
// partway through being drawn: it holds a strict head of text, or exactly what
// the composer held before the send (the presend gate allowed only an empty
// one, a dim suggestion or the idle placeholder).
func relayComposerStillDrawing(harness, screen, text, before string) bool {
	content, ok := relayComposer(harness, screen)
	if !ok {
		return false
	}
	if want := compactWhitespace(text); len(content) < len(want) && strings.HasPrefix(want, content) {
		return true
	}
	prior, ok := relayComposer(harness, before)
	return ok && content == prior
}

// relayLateDrawWindow bounds the re-reads of one send into a harness that draws
// late (relayHarnessAdapter.drawsLate), before and after its return together.
var relayLateDrawWindow = 2 * time.Second

// relayAwaitDraw re-reads pane while drawing says reads can still be from
// before the send or the return took effect, until deadline. The reads type and
// press nothing. A read without the visible screen keeps the one before it, and
// drawing is still shown it: the transcript read fails on its own, and what it
// proves counts.
func relayAwaitDraw(ctx context.Context, pane, harness string, deadline time.Time, reads relayPaneReads, drawing func(relayPaneReads) bool) relayPaneReads {
	for drawing(reads) && time.Now().Before(deadline) {
		if ctxwait.Sleep(ctx, 100*time.Millisecond) != nil {
			break
		}
		next := relayReadPane(ctx, pane, harness).withPresend(reads)
		if !next.visibleOK {
			drawing(next)
			continue
		}
		reads = next
	}
	return reads
}

// relaySendStillDrawing reports whether reads, taken right after a send, can
// show it part way: the composer is unlocated, already empty, a head of text,
// or text with more after it. The last is omp's dim word completion ("finding"
// drawn "findings", hk 12359). A composer that holds exactly text is not waited
// on, and one holding anything else, such as a draft ahead of text, is judged
// at once.
func relaySendStillDrawing(harness string, reads relayPaneReads, text string) bool {
	content, ok := relayComposer(harness, reads.visible)
	if !ok {
		return true
	}
	want := compactWhitespace(text)
	return content != want && (strings.HasPrefix(want, content) || strings.HasPrefix(content, want))
}

// relayVerifyVisibleLines / relayVerifyUnwrappedLines are the two read
// windows a claude/codex verification consults (#683): the visible screen
// for the composer and the queue banner, and recent-unwrapped for a
// transcript echo that a busy pane has already scrolled past the visible
// window -- the #650 AC3 false negative was exactly such an echo.
const (
	relayVerifyVisibleLines   = "60"
	relayVerifyUnwrappedLines = "400"
)

// relayPaneReads pairs the two read sources; anyOK reports whether at least
// one answered, so a dead herdr is told apart from an empty pane, and
// visibleOK marks whether the banner/composer source answered at all.
type relayPaneReads struct {
	visible, unwrapped string
	anyOK, visibleOK   bool
	// status is herdr's agent_status at read time and presendStatus the one
	// read before the paste. Only a relayProofEchoAndWorking harness asks for
	// them: its proof is the pane going idle/done -> working after the send.
	status, presendStatus string
	// staleSend marks reads taken after a send into a pane proven
	// stale-working (hk 3517), and screenMoved says the visible ANSI screen
	// then differs from the stale one. Together they replace the status
	// transition relayProofEchoAndWorking needs.
	staleSend, screenMoved bool
}

// relayReadPane reads the visible screen and the recent-unwrapped transcript
// of pane. For a harness whose proof needs the agent status it reads that too.
func relayReadPane(ctx context.Context, pane, harness string) relayPaneReads {
	var reads relayPaneReads
	if out, err := herdrCommandOutput(ctx, pane, "agent", "read", pane, "--source", "visible", "--lines", relayVerifyVisibleLines); err == nil {
		reads.visible, reads.anyOK, reads.visibleOK = string(out), true, true
	}
	if out, err := herdrCommandOutput(ctx, pane, "agent", "read", pane, "--source", "recent-unwrapped", "--lines", relayVerifyUnwrappedLines); err == nil {
		reads.unwrapped, reads.anyOK = string(out), true
	}
	if adapter, ok := relayAdapterFor(harness); ok && adapter.proof == relayProofEchoAndWorking {
		if out, err := herdrCommandOutput(ctx, pane, "agent", "get", pane); err == nil {
			reads.status, _ = parseRelayAgentStatus(out)
		}
	}
	return reads
}

// withPresend carries the status read before the paste onto a later read.
func (reads relayPaneReads) withPresend(presend relayPaneReads) relayPaneReads {
	reads.presendStatus = presend.status
	return reads
}

// relayQueuedBanner is the documented "accepted into the submit-later
// queue" evidence for the relay (#683): claude's "Press up to edit queued
// messages" banner, codex's "Messages to be submitted after next tool
// call", and devin's queue state. Landing in the harness's own queue means
// the message was delivered to it -- the harness submits the queue itself
// when the turn ends -- and it never earns a return keypress.
func relayQueuedBanner(harness, screen string) bool {
	adapter, ok := relayAdapterFor(harness)
	return ok && adapter.queued != nil && adapter.queued(screen)
}

// #687: a relay inject is proven by a per-row nonce, not by matching the
// injected text against the pane echo. Four adversarial rounds on #683 each
// found a rendering variant that broke text matching (shared head/tail
// markers, markdown rendering, wrap rows, and finally a hard wrap next to
// an underscore). The nonce is one short bracketed ASCII token derived from
// the durable relay row, so a replay types the same token, no
// markdown-significant byte can vanish from it, and a word-boundary token
// match -- never a substring -- is the only proof of THIS row.

// relayNonce is the bracketed proof token embedded in the injected text:
// "[r" + decimal event id + a four-symbol check + "]". The check folds the
// event id AND the text, because handoffkeep folds later job.* rounds into
// the first round's durable row -- different texts then share one event id,
// and an id-only nonce would let an earlier round's echo "prove" a folded
// round that was typed but never landed (the #687 tester's F1). A replay
// of the same message still types the same token. The digit after r keeps
// the token space disjoint from ordinary bracketed words like [report] or
// [event]. Rows with no durable event id (fire-and-forget injects) derive
// the token from the text itself -- identical content is indistinguishable
// on a pane anyway.
func relayNonce(item relayHeld) string {
	if item.EventID > 0 {
		return "[r" + strconv.FormatInt(item.EventID, 10) + relayNonceCheck(item.EventID, item.Text) + "]"
	}
	h := fnv.New64a()
	h.Write([]byte(item.Lane))
	h.Write([]byte{0})
	h.Write([]byte(item.JobID))
	h.Write([]byte{0})
	h.Write([]byte(item.Text))
	return "[r0" + relayNonceBase36(h.Sum64(), 6) + "]"
}

const relayNonceAlphabet = "0123456789abcdefghijklmnopqrstuvwxyz"

// relayNonceCheck is the four-symbol base36 suffix folded from the event id
// and the text, so folded rounds sharing one durable row still get distinct
// nonces when their texts differ. Four symbols (~1.68M values) keep the
// residual collision chance negligible -- a two-symbol check left ~0.1
// expected colliding pairs across the real folded corpus, and a collision
// resurrects the shared-nonce false proof for that pair (PR 87 CodeRabbit).
func relayNonceCheck(id int64, text string) string {
	h := fnv.New32a()
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(id))
	h.Write(buf[:])
	h.Write([]byte{0})
	h.Write([]byte(text))
	v := h.Sum32()
	return relayNonceBase36(uint64(v), 4)
}

func relayNonceBase36(v uint64, width int) string {
	buf := make([]byte, width)
	for i := width - 1; i >= 0; i-- {
		buf[i] = relayNonceAlphabet[v%36]
		v /= 36
	}
	return string(buf)
}

// relayNoncePattern pulls the bracketed nonce tokens out of a composed relay
// text. The "r" + digit opener keeps ordinary bracketed words ([report],
// [event], [chat]) out of the token space; a same-shaped token quoted inside
// a member's own text is still extracted, which is harmless -- it is part of
// the text, so it echoes with the rest.
var relayNoncePattern = regexp.MustCompile(`\[r[0-9][0-9a-z]{2,}\]`)

// relayNoncesIn returns the nonce tokens a composed relay text carries, in
// order, deduplicated. These are the only tokens whose presence on the pane
// can prove this inject landed.
func relayNoncesIn(text string) []string {
	var nonces []string
	seen := map[string]bool{}
	for _, token := range relayNoncePattern.FindAllString(text, -1) {
		if !seen[token] {
			seen[token] = true
			nonces = append(nonces, token)
		}
	}
	return nonces
}

// relayNonceCore strips the brackets: a renderer that treats them as
// markdown link syntax still leaves the alnum core drawn, and the token
// boundary check keeps the core distinct from every neighbour.
func relayNonceCore(nonce string) string {
	return strings.TrimSuffix(strings.TrimPrefix(nonce, "["), "]")
}

// relayNonceTokenIn reports whether nonce's core appears in line as an exact
// token: word-boundary equality, never a substring of a longer token. ASCII
// letters, digits and underscore are word bytes, so [r1807] cannot match
// inside [r18074] or inside changed_r18074; every other byte -- brackets,
// spaces, multibyte runs -- is a boundary.
func relayNonceTokenIn(line, nonce string) bool {
	core := relayNonceCore(nonce)
	for i := 0; i+len(core) <= len(line); {
		j := strings.Index(line[i:], core)
		if j < 0 {
			return false
		}
		j += i
		left := j == 0 || !isASCIIWordByte(line[j-1])
		right := j+len(core) >= len(line) || !isASCIIWordByte(line[j+len(core)])
		if left && right {
			return true
		}
		i = j + 1
	}
	return false
}

func isASCIIWordByte(b byte) bool {
	return b == '_' || '0' <= b && b <= '9' || 'a' <= b && b <= 'z' || 'A' <= b && b <= 'Z'
}

// relayTranscriptBlocks joins a transcript into logical rows: a column-0
// row plus the exactly-two-space-indented wrap continuations beneath it,
// ending at the next blank or non-continuation row. Claude draws a prompt
// echo as hard physical rows -- the prompt row at column 0, then wrap
// continuations indented two columns -- and herdr's recent-unwrapped read
// returns those same physical rows (proven live on w1:p56 by the #683
// tester). The continuation indent is chrome, not content: it is stripped
// when joining, so a token hard-broken across the wrap rejoins
// ("[r1807" + "  4q7]" becomes "[r18074q7]"). Rows indented deeper than
// two spaces are detail, not a wrap -- they start a block of their own
// rather than hiding the row above (the #683 tester's D4 overlay).
func relayTranscriptBlocks(screen string) []string {
	var blocks []string
	cur := ""
	flush := func() {
		if cur != "" {
			blocks = append(blocks, cur)
			cur = ""
		}
	}
	for _, line := range strings.Split(screen, "\n") {
		switch {
		case strings.TrimSpace(line) == "":
			flush()
		case strings.HasPrefix(line, "  ") && !strings.HasPrefix(line, "   ") && cur != "":
			// Exactly two spaces of indent: a wrap continuation aligned
			// under the prompt row above it. The indent is chrome; the
			// wrapped content follows the row above with nothing between.
			cur += line[2:]
		default:
			flush()
			cur = line
		}
	}
	flush()
	return blocks
}

// relayNoncePresent reports whether nonce appears on the pane as an exact
// token: on any physical row, or inside a wrap-joined transcript block (a
// nonce that hard-wraps mid-token rejoins when the continuation indent is
// stripped). Both are searched because a nonce can sit whole on a wrapped
// continuation row or be split across the wrap.
func relayNoncePresent(screen, nonce string) bool {
	for _, line := range strings.Split(screen, "\n") {
		if relayNonceTokenIn(line, nonce) {
			return true
		}
	}
	for _, block := range relayTranscriptBlocks(screen) {
		if relayNonceTokenIn(block, nonce) {
			return true
		}
	}
	return false
}

// relayNonceProvenIn returns the subset of nonces that appear as exact
// tokens in screen.
func relayNonceProvenIn(screen string, nonces []string) []string {
	var proven []string
	for _, nonce := range nonces {
		if relayNoncePresent(screen, nonce) {
			proven = append(proven, nonce)
		}
	}
	return proven
}

func relayNonceUnion(dst, src []string) []string {
	for _, nonce := range src {
		if !slices.Contains(dst, nonce) {
			dst = append(dst, nonce)
		}
	}
	return dst
}

// relayTranscriptNonces collects the nonces proven by transcript echo: the
// read with the live composer region cut away, because recent-unwrapped can
// carry the composer rows and a pending paste is not an echo (#683 S3).
// Both sources are searched and the proven sets unioned. A harness that lists
// queued messages (omp) proves a listed one by the nonce heading its line, and
// rule says steering_list when nothing but such a line proved any.
func relayTranscriptNonces(harness string, reads relayPaneReads, nonces []string) (source, rule string, proven []string) {
	adapter, _ := relayAdapterFor(harness)
	rule = "steering_list"
	for _, read := range []struct{ name, screen string }{{"visible", reads.visible}, {"recent-unwrapped", reads.unwrapped}} {
		echo := promptTranscript(harness, read.screen)
		var items []string
		if adapter.splitList != nil {
			echo, items = adapter.splitList(echo)
		}
		echoed := relayNonceProvenIn(echo, nonces)
		if len(echoed) > 0 {
			rule = "nonce_echo"
		}
		seen := relayNonceUnion(echoed, relayListedNonces(items, nonces))
		if len(seen) == 0 {
			continue
		}
		proven = relayNonceUnion(proven, seen)
		if source == "" {
			source = read.name
		} else {
			source += "+" + read.name
		}
	}
	return source, rule, proven
}

// relayClassifyReads folds the two read sources into one submission
// classification. postSend says the reads were taken after this inject's
// paste and presendQueued says a queue banner was already showing then:
// only a banner that newly appeared can mean this message joined the queue,
// because a pre-existing banner belongs to an older queue (#683 tester S1).
// Rules, in order:
//
//   - composer_residue: the located composer holds a paste chip, the whole
//     text, or one of its nonces -- a pending paste a second paste would
//     mangle -- or a chip floats on a screen whose composer cannot be
//     located;
//   - queued (postSend only): the queue banner newly appeared AND at least
//     one nonce is an exact token on the transcript -- #687: queued-chip
//     evidence counts as landed only when the chip text carries the nonce;
//   - marker_observed: a nonce is an exact token in the visible transcript
//     above the composer or in the recent-unwrapped transcript;
//   - unproven.
//
// The third return lists the nonce tokens seen, so a batch deliver() marks
// each member separately. presend callers ignore every result but
// composer_residue: transcript evidence before the paste is exactly the
// silent-loss family the #683 round-4 directive removed.
func relayClassifyReads(harness string, reads relayPaneReads, text string, postSend, presendQueued bool) (string, string, []string) {
	nonces := relayNoncesIn(text)
	if composer, ok := relayComposer(harness, reads.visible); ok {
		residue := strings.Contains(composer, "[Pastedtext#") ||
			(text != "" && strings.Contains(composer, compactWhitespace(text)))
		for _, nonce := range nonces {
			residue = residue || relayNonceTokenIn(composer, nonce)
		}
		if residue {
			return "composer_residue", "composer_divider", nil
		}
	} else if pasteChipRE.MatchString(reads.visible) {
		return "composer_residue", "paste_chip", nil
	}
	source, echoRule, proven := relayTranscriptNonces(harness, reads, nonces)
	adapter, known := relayAdapterFor(harness)
	if !known || adapter.proof == relayProofNone {
		// hk 3276: no adapter, no proof. What the pane shows of an unknown
		// harness cannot be told from a pending paste.
		return "unproven", "none", nil
	}
	if adapter.proof == relayProofEchoAndWorking {
		// No composer can be located, so the nonce alone could be a pending
		// paste. It counts only when the pane was idle or done before the
		// send and herdr now reports it working: a submitted prompt starts a
		// turn, a pending paste does not.
		started := reads.status == "working" && (reads.presendStatus == "idle" || reads.presendStatus == "done")
		if reads.staleSend {
			// hk 3517: herdr already says working and never shows the
			// transition, so the screen leaving its stale state stands in for it.
			if postSend && len(proven) > 0 && reads.screenMoved {
				return "marker_observed", source + ":nonce_echo+screen_changed", proven
			}
			return "unproven", "none", nil
		}
		if postSend && len(proven) > 0 && started {
			return "marker_observed", source + ":nonce_echo+status_working", proven
		}
		return "unproven", "none", nil
	}
	if postSend && !presendQueued && relayQueuedBanner(harness, reads.visible) && len(proven) > 0 {
		return "queued", "queued_banner", proven
	}
	if len(proven) > 0 {
		return "marker_observed", source + ":" + echoRule, proven
	}
	return "unproven", "none", nil
}

// relayComposerState names what the visible read showed of the composer for
// unproven evidence: text still pending in it, an empty composer, or no
// located composer at all (a composer taller than the window, or a harness
// that draws none).
func relayComposerState(harness, visible string) string {
	content, ok := relayComposer(harness, visible)
	switch {
	case !ok:
		return "composer_unlocated"
	case content != "":
		return "composer_pending"
	}
	return "composer_empty"
}

// relayReadPaneANSI reads pane's visible screen with its SGR attributes, the
// source relayAnsiComposerState needs to tell a dim suggestion from a draft.
func relayReadPaneANSI(ctx context.Context, pane string) (string, error) {
	out, err := herdrCommandOutput(ctx, pane, "pane", "read", pane, "--source", "visible", "--format", "ansi")
	return string(out), err
}

// relayAnsiComposerState is relayComposerState for a pane transport harness
// (cmd), read from an ANSI screen. cmd draws claude's composer, so
// nodeComposerState reads it by claude's rule: a composer whose every visible
// character is dim is a prompt suggestion, not unsent text, and reads empty.
// It also reads cmd's idle placeholder, drawn muted rather than dim, as empty
// (hk 3374).
func relayAnsiComposerState(ansi string) string {
	switch nodeComposerState("cmd", ansi) {
	case nodeComposerEmpty:
		return "composer_empty"
	case nodeComposerHasText:
		return "composer_pending"
	}
	return "composer_unlocated"
}

// relayUnproven is the #683 policy: an undecidable verdict after herdr
// accepted the send is maybe-in-pane, never a re-inject. The durable relay
// row stays undelivered, and a hub replay -- which meets the presend check
// before anything is typed -- is the late-delivery path. The #264 D2 AC0
// carve-out (a harness with no evidence path is delivered on no negative
// evidence) is gone: a harness without an adapter is unconfirmed too.
func relayUnproven(harness string, reads relayPaneReads, prefix string) relayInjectResult {
	if !reads.anyOK {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: prefix + "unproven:read_failed"}
	}
	adapter, known := relayAdapterFor(harness)
	if !known || adapter.proof == relayProofNone {
		// hk 3276: the old carve-out called a harness with no evidence path
		// delivered on the absence of negative evidence. A message nobody saw
		// land must not close its durable row, so it is unconfirmed.
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: prefix + "unproven:no_adapter"}
	}
	return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: prefix + "unproven:" + relayComposerState(harness, reads.visible)}
}

// relayVerifyOutcome maps one verification round to an inject outcome,
// spending the single return keypress the #626 contract permits on a
// composer_residue result and verifying once more after it. presendQueued
// records whether a queue banner was already showing before this inject's
// paste; prefix namespaces the evidence ("presend:", "after_return:").
// relayVerifyOutcome maps one verification round to an inject outcome,
// spending the single return keypress the #626 contract permits on a
// composer_residue result and verifying once more after it. presendQueued
// records whether a queue banner was already showing before this inject's
// paste; prefix namespaces the evidence ("presend:", "after_return:").
//
// returnSpent says the caller already pressed the one return for this inject
// (the pane transport presses it itself, gated, right after the text). A
// composer that still shows the text then is the harness's echo lagging behind
// the keypress, not a second submit to make: verify presses nothing, and
// reports it unproven so the observation window re-reads until the echo lands.
func relayVerifyOutcome(ctx context.Context, pane, harness, text, before, prefix string, presendQueued, returnSpent bool, reads relayPaneReads) relayInjectResult {
	maybe := func(evidence string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Harness: harness, Evidence: prefix + evidence}
	}
	// An echo can leave the screen between two re-reads of a harness that
	// draws late, so every nonce any of them proved stays proven (hk 12359).
	var echoed []string
	echoRule := ""
	classify := func(reads relayPaneReads) (string, string, []string) {
		result, rule, proven := relayClassifyReads(harness, reads, text, true, presendQueued)
		if !relayDrawsLate(harness) || result == "queued" {
			return result, rule, proven
		}
		for _, nonce := range proven {
			echoRule = rule
			if !slices.Contains(echoed, nonce) {
				echoed = append(echoed, nonce)
			}
		}
		if len(echoed) > 0 {
			return "marker_observed", echoRule, slices.Clone(echoed)
		}
		return result, rule, proven
	}
	// unsettled is false once nothing is left to wait for.
	unsettled := func(reads relayPaneReads) bool {
		result, _, proven := classify(reads)
		return result != "queued" && (result != "marker_observed" || len(proven) < len(relayNoncesIn(text)))
	}
	result, rule, proven := classify(reads)
	// hk 12408: a send into a working pane earns no return, only a wait.
	_, steered := relaySteerFrom(ctx)
	// hk 12359: a send just made may not be drawn yet. Wait for it before the
	// composer earns or is refused a return.
	seenInComposer := false
	var drawDeadline time.Time
	if result == "composer_residue" && !returnSpent && prefix == "" && relayDrawsLate(harness) {
		seenInComposer = true
		drawDeadline = time.Now().Add(relayLateDrawWindow)
		reads = relayAwaitDraw(ctx, pane, harness, drawDeadline, reads, func(next relayPaneReads) bool {
			return unsettled(next) && (steered || relaySendStillDrawing(harness, next, text))
		})
		result, rule, proven = classify(reads)
	}
	if result == "composer_residue" && returnSpent {
		return relayUnproven(harness, reads, prefix)
	}
	if result == "composer_residue" {
		// The relay-handoff contract permits exactly one return, and only
		// when the live composer provably holds nothing but this inject's
		// text -- the keypress submits whatever the composer holds. A
		// withheld return is may-be-in-pane, never a re-inject.
		if accountPromptShown(harness, reads.visible) {
			return maybe("return_withheld:account_prompt")
		}
		// hk 12408: unproven, so the observation window still watches for it.
		if steered || relayReturnAbortsTurn(harness, reads.visible) {
			return relayUnproven(harness, reads, prefix)
		}
		if safe, why := relayComposerReturnSafe(harness, reads.visible, text, before); !safe {
			return maybe("return_withheld:" + why)
		}
		if relaySendReturn(ctx, pane, harness) != nil {
			return maybe("return_failed")
		}
		// A banner already up on the residue screen is an older queue, so it
		// keeps excluding the queued rule for the post-return reads; a
		// failed residue-screen read leaves that state unknown, which
		// excludes it too.
		presendQueued = presendQueued || !reads.visibleOK || relayQueuedBanner(harness, reads.visible)
		reads = relayReadPane(ctx, pane, harness).withPresend(reads)
		if relayDrawsLate(harness) {
			if drawDeadline.IsZero() {
				drawDeadline = time.Now().Add(relayLateDrawWindow)
			}
			reads = relayAwaitDraw(ctx, pane, harness, drawDeadline, reads, unsettled)
		}
		prefix += "after_return:"
		result, rule, proven = classify(reads)
	}
	switch result {
	case "marker_observed":
		return relayInjectResult{Outcome: relayInjectDelivered, Harness: harness, Evidence: prefix + rule, Proven: proven}
	case "queued":
		return relayInjectResult{Outcome: relayInjectQueued, Harness: harness, Evidence: prefix + rule, Proven: proven}
	case "composer_residue":
		// The one return did not clear it; another keypress is never sent.
		return maybe(rule)
	}
	// The prompt appeared after the text went out. The verdict carries no
	// "unproven:", so no immediate retry runs against it.
	if accountPromptShown(harness, reads.visible) {
		return maybe("account_prompt")
	}
	unproven := relayUnproven(harness, reads, prefix)
	if seenInComposer && unproven.Evidence == "unproven:composer_empty" {
		// The text was in the composer and left it with no echo. It is not the
		// empty composer of a send that never arrived, which is retried.
		unproven.Evidence = "unproven:composer_cleared"
	}
	return unproven
}

// relayInjectVerifySubmission is relayInjectVerify with no pre-paste read,
// so a paste chip on screen never counts as this inject's own.
func relayInjectVerifySubmission(ctx context.Context, pane, harness, text string) bool {
	outcome := relayInjectVerify(ctx, pane, harness, text, "").Outcome
	return outcome == relayInjectDelivered || outcome == relayInjectQueued
}

// relayInjectVerify verifies a claude/codex relay inject that herdr already
// accepted; before is the visible screen read just before the paste. It is
// delivered on nonce echo or queue proof, and relayInjectMaybeInPane
// whenever the reads cannot prove what happened (#683) -- the text may
// already be in the pane, so an undecidable verdict is never a re-inject.
func relayInjectVerify(ctx context.Context, pane, harness, text, before string) relayInjectResult {
	return relayVerifyOutcome(ctx, pane, harness, text, before, "", relayQueuedBanner(harness, before), false, relayReadPane(ctx, pane, harness))
}

// devin verification reads: the visible screen for the queue banner and the
// composer, and a long recent-unwrapped window for the transcript, which a
// single long message can fill by itself.
const (
	devinRelayVisibleLines   = "60"
	devinRelayUnwrappedLines = "400"
)

// devinPaneRead is one devin verification read: the visible screen (queue
// banner and composer) and recent-unwrapped (the transcript, unsplit by line
// wrapping), classified together.
type devinPaneRead struct {
	visible, unwrapped string
}

func readDevinPane(ctx context.Context, pane string) (devinPaneRead, error) {
	visible, err := herdrCommandOutput(ctx, pane, "agent", "read", pane, "--source", "visible", "--lines", devinRelayVisibleLines)
	if err != nil {
		return devinPaneRead{}, err
	}
	unwrapped, err := herdrCommandOutput(ctx, pane, "agent", "read", pane, "--source", "recent-unwrapped", "--lines", devinRelayUnwrappedLines)
	if err != nil {
		return devinPaneRead{}, err
	}
	return devinPaneRead{visible: string(visible), unwrapped: string(unwrapped)}, nil
}

// classify folds sources into one result, ordering devin's rules so a
// message only in devin's queue never reads as submitted: residue in a
// located composer first, then the queue state, and only then a transcript
// echo. #687: proof of THIS inject is a nonce token, never a text fragment
// (the PR 86 CodeRabbit Major -- a shared 48-rune head or tail fragment of
// an earlier message used to count as an echo). The queue arm needs the
// nonce in that source's transcript: a foreign or pre-existing queue
// without it proves nothing (#683 S1), and a queued row's text -- nonce
// included -- is what the transcript shows. Echoes are matched on the
// transcript with the composer cut, because recent-unwrapped can carry the
// live composer rows (#683 S3).
func (read devinPaneRead) classify(text string, nonces []string) (string, string, []string) {
	sources := []struct{ name, text string }{{"visible", read.visible}, {"recent-unwrapped", read.unwrapped}}
	for _, source := range sources {
		region, ok := composerRegionWith(source.text, isDevinDividerLine)
		if !ok {
			continue
		}
		compact := compactWhitespace(region)
		residue := text != "" && strings.Contains(compact, compactWhitespace(text))
		for _, nonce := range nonces {
			residue = residue || relayNonceTokenIn(compact, nonce)
		}
		if residue {
			return "composer_residue", source.name + ":composer_divider", nil
		}
	}
	var proven []string
	sourceSeen := ""
	for _, source := range sources {
		p := relayNonceProvenIn(promptTranscript("devin", source.text), nonces)
		if devinQueued(source.text) && len(p) > 0 {
			return "queued", source.name + ":devin_queue_banner", p
		}
		proven = relayNonceUnion(proven, p)
		if len(p) > 0 {
			if sourceSeen == "" {
				sourceSeen = source.name
			} else {
				sourceSeen += "+" + source.name
			}
		}
	}
	if len(proven) > 0 {
		return "marker_observed", sourceSeen + ":nonce_echo", proven
	}
	return "unproven", "visible+recent-unwrapped:none", nil
}

// devinComposerHolds reports whether devin's composer region (the rows
// between the dividers, including the ❭ input line) holds the pending
// paste -- the whole text or one of its nonces. It is the one presend
// check that still withholds a paste.
func devinComposerHolds(visible, text string, nonces []string) bool {
	region, ok := composerRegionWith(visible, isDevinDividerLine)
	if !ok {
		return false
	}
	compact := compactWhitespace(region)
	if text != "" && strings.Contains(compact, compactWhitespace(text)) {
		return true
	}
	for _, nonce := range nonces {
		if relayNonceTokenIn(compact, nonce) {
			return true
		}
	}
	return false
}

// devinRelayInject is the devin relay path (#547).
//
//   - Before sending, only the composer is checked: residue there would be
//     mangled by a second paste. A nonce in the transcript or the queue no
//     longer withholds the paste -- a retyped duplicate stays observable,
//     a silent drop does not (#683 round 4).
//   - Once herdr has accepted the text it is in the pane somewhere. Only a
//     nonce token echo proves it submitted; residue or a queue banner gets
//     exactly one return keypress; anything short of an echo after that --
//     including no sign of it at all, which is what a message scrolled past
//     the read window looks like -- is relayInjectMaybeInPane, never a retry.
//   - Only a send herdr rejected is retryable, and busy_relay.go caps devin
//     at one re-inject; the next attempt's presend composer check still
//     runs first.
func devinRelayInject(ctx context.Context, pane, text string, members []string) relayInjectResult {
	return devinRelayInjectGuarded(ctx, pane, text, members, nil)
}

func devinRelayInjectGuarded(ctx context.Context, pane, text string, members []string, guard func(string) bool) relayInjectResult {
	nonces := relayNoncesIn(text)
	result := relayInjectResult{Harness: "devin"}
	if len(nonces) == 0 {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, "presend:empty_nonce"
		return result
	}
	before, err := readDevinPane(ctx, pane)
	if err != nil {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, "presend:read_failed"
		return result
	}
	if guard != nil && !guard(before.visible) {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, "presend:guard_rejected"
		return result
	}
	after := before
	if !devinComposerHolds(before.visible, text, nonces) {
		if herdrCommandRun(ctx, pane, "agent", "prompt", pane, text) != nil {
			// herdr may have typed part of the text before failing; the next
			// attempt's composer check decides whether a retry would
			// duplicate it.
			result.Outcome, result.Evidence = relayInjectRetryable, "prompt_failed"
			return result
		}
		after, err = readDevinPane(ctx, pane)
		if err != nil {
			result.Outcome, result.Evidence = relayInjectMaybeInPane, "postsend:read_failed"
			return result
		}
	}
	state, evidence, proven := after.classify(text, nonces)
	switch state {
	case "marker_observed":
		result.Outcome, result.Evidence, result.Proven = relayInjectDelivered, evidence, proven
		return result
	case "unproven":
		result.Outcome, result.Evidence = relayInjectMaybeInPane, "postsend:"+evidence
		return result
	}
	// composer_residue or queued: devin's own hint says Enter submits a queued
	// message now, and Enter submits composer text. One keypress, never more.
	// For a queue, Enter on a busy devin interrupts the running command, so
	// it is sent only when the pane is proven idle; otherwise the message
	// stays queued for devin to submit at the end of its turn.
	if state == "queued" {
		if busy := devinBusy(ctx, pane, after); busy != "" {
			result.Outcome, result.Evidence, result.Proven = relayInjectQueued, evidence+" busy:"+busy, proven
			return result
		}
	}
	// #626: the keypress submits whatever is in the composer (or, on the
	// queue hint, the whole queue), so it is sent only when that can be
	// nothing but this text; before is the presend read.
	if safe, rule := relayComposerReturnSafe("devin", after.visible, text, before.visible); !safe {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, evidence+" return_withheld:"+rule
		return result
	}
	if herdrCommandRun(ctx, pane, "agent", "send-keys", pane, "return") != nil {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, evidence+" return_failed"
		return result
	}
	after, err = readDevinPane(ctx, pane)
	if err != nil {
		result.Outcome, result.Evidence = relayInjectMaybeInPane, evidence+" after_return:read_failed"
		return result
	}
	state, afterEvidence, proven := after.classify(text, nonces)
	if state == "marker_observed" {
		result.Outcome, result.Evidence, result.Proven = relayInjectDelivered, evidence+" after_return:"+afterEvidence, proven
		return result
	}
	result.Outcome, result.Evidence = relayInjectMaybeInPane, evidence+" after_return:"+afterEvidence
	return result
}

// devinSpinnerRE matches devin's activity line, captured live as
// "⢀⣀ Running tools · 12s (esc twice to interrupt)" and
// "⣄⠀ Thinking · 5s (esc twice to interrupt)": one to three braille glyphs,
// a word, then an elapsed time. devin's idle logo is braille too, but as a
// longer run with no elapsed time.
var devinSpinnerRE = regexp.MustCompile(`^[\x{2800}-\x{28FF}]{1,3}\s+\pL[\pL ]*·\s*\d+[smh]`)

// devinBusy names why the pane must be treated as working, or returns "" when
// it is proven idle. It is conservative: an unreadable status counts as busy.
// Evidence, in order: herdr's agent_status, then -- because devin's status
// can read done during a long turn -- a spinner line or the working
// placeholder between the last transcript echo and the composer, in either
// source (a long queue can push the spinner out of the visible screen).
func devinBusy(ctx context.Context, pane string, read devinPaneRead) string {
	status, ok := relayAgentStatus(ctx, pane)
	if !ok {
		return "status_unknown"
	}
	if strings.EqualFold(status, "working") {
		return "agent_status_working"
	}
	for _, source := range []struct{ name, text string }{{"visible", read.visible}, {"recent-unwrapped", read.unwrapped}} {
		if strings.TrimSpace(source.text) == "" {
			return source.name + ":empty"
		}
		if why := devinActivity(source.text); why != "" {
			return source.name + ":" + why
		}
	}
	return ""
}

// devinActivity looks between the last transcript echo and the composer.
func devinActivity(screen string) string {
	lines := strings.Split(screen, "\n")
	end := len(lines)
	if start, ok := composerStartWith(lines, isDevinDividerLine); ok {
		if region, _ := composerRegionWith(screen, isDevinDividerLine); strings.Contains(region, "Guide Devin while it works") {
			return "working_placeholder"
		}
		end = start
	}
	for i := end - 1; i >= 0 && !strings.HasPrefix(lines[i], "❭"); i-- {
		if devinSpinnerRE.MatchString(strings.TrimSpace(lines[i])) || strings.Contains(compactWhitespace(lines[i]), "(esctwicetointerrupt)") {
			return "spinner"
		}
	}
	return ""
}

func relayAgentStatus(ctx context.Context, pane string) (string, bool) {
	out, err := herdrCommandOutput(ctx, pane, "agent", "get", pane)
	if err != nil {
		return "", false
	}
	var response struct {
		Result struct {
			Agent struct {
				Status string `json:"agent_status"`
			} `json:"agent"`
		} `json:"result"`
	}
	if json.Unmarshal(out, &response) != nil || response.Result.Agent.Status == "" {
		return "", false
	}
	return response.Result.Agent.Status, true
}

// serve runs the node side of one hub session. A preference switch replaces the
// live connection rather than nesting another session: serveConnection hands
// the already-open candidate back and this loop continues on it, so each
// session's ticker, preference ticker, and reader goroutine are released at the
// switch instead of at the end of a recursive chain.
func (client *HubClient) serve(ctx context.Context, connection *websocket.Conn) error {
	current := connection
	for {
		next, err := client.serveConnection(ctx, current)
		if next == nil {
			if current != connection {
				// Run only closes the connection it dialed.
				_ = current.CloseNow()
			}
			return err
		}
		current = next
	}
}

// defaultHubHelloAckTimeout bounds how long a node waits for the hub to
// answer the registration probe before it retries its hello without
// capabilities.
const defaultHubHelloAckTimeout = 5 * time.Second

// hubCapabilityCloseQuestion is advertised by a node whose pane.close decodes
// question_job. The hub omits the field for any other node, whose strict
// decoder would refuse the whole call (hk 4658).
const hubCapabilityCloseQuestion = "pane_close_question_v1"

// hubCapabilityCloseStopSeq is advertised by a node whose pane.close decodes
// stop_seq and refuses a pane no longer in that state (hk 5690). The hub sends
// it only to such a node and closes no pane on a stop whose sequence it cannot
// fence.
const hubCapabilityCloseStopSeq = "pane_close_stop_seq_v1"

// hubCapabilityCloseOpStopSeq is advertised by a node whose pane.close_op decodes
// stop_seq and refuses a pane no longer in that state (hk 5780). The hub fences
// an implementer's screen-stop hand-over close with it, and hands over nothing
// for a stop it cannot fence.
const hubCapabilityCloseOpStopSeq = "pane_close_op_stop_seq_v1"

// A node with this capability accepts the per-delivery question guard
// override on pane.close_op. See docs/node-commands.md.
const hubCapabilityCloseOpQuestionCarried = "pane_close_op_question_carried_v1"

// hubCapabilitySpawnExpires is advertised by a node whose job.spawn decoder
// reads expires_ms. The hub sends the request's absolute expiry only to such a
// node, which writes it into the job.spawned receipt as expires_at so the
// pane sweep ends a reviewer or consult by its real limit (hk 4747). An older
// node's strict decoder refuses the whole frame for the extra field.
const hubCapabilitySpawnExpires = "spawn_expires_v1"

// hubCapabilityConsultStamp is advertised by a node whose spawn argument rule
// accepts --consult-stamp, the planned consult's selection stamp (hk 4875).
// The hub drops the flag for any other node: though it travels in the args
// rather than the frame, an older node's argument rule refuses the unknown
// flag and would drop the whole spawn.
const hubCapabilityConsultStamp = "consult_stamp_v1"

// hubSpawnCapabilities is what an upgraded node always advertises in hello;
// close_ops_v1 is added while the node is ready for it
// (spawnHelloCapabilities).
var hubSpawnCapabilities = []string{"spawn_v2", "spawn_ops_v1", hubCapabilitySpawnGrant, hubCapabilityCloseQuestion, hubCapabilityCloseStopSeq, hubCapabilityCloseOpStopSeq, hubCapabilityCloseOpQuestionCarried, hubCapabilitySpawnExpires, hubCapabilityConsultStamp, hubCapabilityOwnerNotify, hubCapabilityApplied, hubFeatureLaunchFaultSuccessor, hubCapabilityRelayNotifyType}

// hubCapabilityOwnerNotify is advertised by a node whose spawn argument rule
// accepts --owner-notify (hk 5360). The hub strips the flag for any other node;
// the saved request keeps it, so the owner's notices follow the mode anyway.
const hubCapabilityOwnerNotify = fleet.OwnerNotifyCapability

func (client *HubClient) helloAckTimeoutOrDefault() time.Duration {
	if client.helloAckTimeout > 0 {
		return client.helloAckTimeout
	}
	return defaultHubHelloAckTimeout
}

// hubAppliedMessage is the node's delivery report on the wire: lane → durable
// row ids its panes received (Store.RelayAppliedIDs). It follows the hello and
// ping of every registration that advertises hubCapabilityApplied, and the hub
// closes those rows before it replays (hk 3435).
type hubAppliedMessage struct {
	Type    string             `json:"type"`
	Applied map[string][]int64 `json:"applied"`
}

// relayAppliedReadBudget bounds how long the report waits for the store: a
// node whose journal lock is held (hk 4375) must still register, so the report
// is then sent empty and the hub falls back to the node's own dedupe.
const relayAppliedReadBudget = time.Second

// appliedMessage builds the report for a registration that advertised the
// capability; ok is false for the capability-free fallback hello, which a hub
// that predates the report needs unchanged.
func (client *HubClient) appliedMessage(ctx context.Context, capabilities []string) (hubAppliedMessage, bool) {
	if !slices.Contains(capabilities, hubCapabilityApplied) {
		return hubAppliedMessage{}, false
	}
	message := hubAppliedMessage{Type: "applied", Applied: map[string][]int64{}}
	store := client.relayStore()
	if store == nil {
		return message, true
	}
	type report struct {
		applied map[string][]int64
		err     error
	}
	done := make(chan report, 1)
	go func() {
		applied, err := store.RelayAppliedIDs(ctx)
		done <- report{applied, err}
	}()
	timer := time.NewTimer(relayAppliedReadBudget)
	defer timer.Stop()
	select {
	case got := <-done:
		if got.err == nil {
			message.Applied = got.applied
			return message, true
		}
	case <-timer.C:
	case <-ctx.Done():
	}
	client.warnMessage("relay applied report could not be read; the hub may replay rows this node already delivered")
	return message, true
}

// writeHello sends the node hello followed by a ping. The ping is the
// registration probe: the hub answers it only for a node whose hello it
// accepted, so the pong is the hello's acknowledgement and an accepting hub
// costs no extra wait. Capabilities are omitted from the wire when empty. A
// registration that advertises hubCapabilityApplied ends with the applied
// report, which releases the replay the hub held back at registration.
func (client *HubClient) writeHello(ctx context.Context, peer *hubClientConnection, capabilities []string) error {
	if err := peer.write(ctx, struct {
		Type         string   `json:"type"`
		MachineID    string   `json:"machine_id"`
		Version      string   `json:"version"`
		Accepting    bool     `json:"accepting,omitempty"`
		Capabilities []string `json:"capabilities,omitempty"`
	}{Type: "hello", MachineID: client.machineID, Version: client.version, Accepting: client.accepting, Capabilities: capabilities}); err != nil {
		return err
	}
	if err := peer.write(ctx, hubOutbound{Type: "ping"}); err != nil {
		return err
	}
	if message, ok := client.appliedMessage(ctx, capabilities); ok {
		return peer.write(ctx, message)
	}
	return nil
}

// serveConnection returns a non-nil connection only when the caller should
// continue the session on that already-open preferred endpoint; the superseded
// connection has been closed by then.
func (client *HubClient) serveConnection(ctx context.Context, connection *websocket.Conn) (*websocket.Conn, error) {
	connection.SetReadLimit(hubSpawnMaxBodyBytes)
	client.serving.Add(1)
	defer client.serving.Add(-1)
	peer := &hubClientConnection{connection: connection, closed: make(chan struct{}), featuresReady: make(chan struct{})}
	defer close(peer.closed)
	// Each connection may reach a different hub build (failover, redeploy).
	client.signalsPeer.Store(peer)
	// The hello carries spawn_v2, and the ping that follows it is the
	// registration probe: a hub only answers a ping from a registered node. A hub
	// that does not know the capabilities field drops the whole hello (see
	// docs/r26-hub-spawn.md "Rollout order and rollback"), so the hello ack timer below re-sends it
	// without them rather than leaving this node off the fleet.
	if err := client.writeHello(ctx, peer, client.helloCapabilities(client.spawnHelloCapabilities(ctx))); err != nil {
		return nil, err
	}
	client.setRelayEmitter(func(event hubClientEvent) { _ = peer.write(ctx, hubClientWireEvent(event)) })
	client.relayBusyManager().resume(ctx)
	client.resyncFleetState()
	if err := peer.write(ctx, hubClientWireEvent(client.heartbeatEvent(ctx))); err != nil {
		return nil, err
	}
	if err := client.writeRelayBurst(ctx, peer, false); err != nil {
		return nil, err
	}
	readErrors := make(chan error, 1)
	registered := make(chan struct{}, 1)
	// Every inbound handler that can block on a lock, the node journal or the
	// network runs on one ordered worker so the reader below keeps reading:
	// a stalled recordRelayPersisted once kept job.spawn, pongs and every
	// frame behind it waiting past their deadlines (hk 4375). One worker
	// preserves the wire's receive order between the queued frames; the queue
	// is bounded, and a session whose backlog fills it ends and resyncs on
	// reconnect rather than letting the queue grow without bound.
	inbound := make(chan hubOutboundMessage, hubInboundQueueDepth)
	inboundDone := make(chan struct{})
	defer close(inboundDone)
	go client.serveHubInbound(ctx, peer, inbound, readErrors, inboundDone)
	go func() {
		for {
			messageType, payload, err := connection.Read(ctx)
			if err != nil {
				select {
				case readErrors <- err:
				case <-ctx.Done():
				}
				return
			}
			if messageType != websocket.MessageText {
				continue
			}
			message, rejection := parseHubOutboundRejection(payload)
			if rejection.Class != "" {
				// The refusal answers with a peer write; it cannot sit in the
				// read loop behind writeMu while a resync batch holds it.
				go client.handleUnparsedHubMessage(ctx, peer, payload, rejection)
				continue
			}
			if message.Type == "relay.inject" {
				// Preserve websocket receive order before moving potentially blocking
				// agent get/wait/prompt work out of the read loop.
				message.RecvSeq = client.nextRelayRecvSeq()
				go client.handleRelayInject(ctx, peer, message)
				continue
			}
			switch message.Type {
			case "redial":
				// The hub is restarting and has finished what it owed this
				// node. The session ends through the inbound queue, so every
				// frame the hub sent ahead of the redial is applied before the
				// dispatcher reports it.
				select {
				case inbound <- message:
				default:
					select {
					case readErrors <- errHubInboundQueueFull:
					case <-ctx.Done():
					}
				}
				return
			case "pong":
				select {
				case registered <- struct{}{}:
				default:
				}
			case "ping":
				// The pong write contends on writeMu, which a long
				// writeRelayEvents resync batch can hold for minutes; it goes
				// to its own goroutine so the loop keeps reading. A failed
				// write still ends the session.
				go func() {
					if err := peer.write(ctx, hubOutbound{Type: "pong"}); err != nil {
						select {
						case readErrors <- err:
						case <-ctx.Done():
						}
					}
				}()
			case "failover", "job.revoked", "job.assigned", "relay.persisted", "pool.cooling.ack", "idle-wake.route":
				select {
				case inbound <- message:
				default:
					select {
					case readErrors <- errHubInboundQueueFull:
					case <-ctx.Done():
					}
					return
				}
			case "hub.features":
				peer.acceptsSignals.Store(slices.Contains(message.Features, hubFeatureHostSignals))
				peer.acceptsReadiness.Store(slices.Contains(message.Features, hubFeatureReadiness))
				peer.acceptsLaneEventPane.Store(slices.Contains(message.Features, hubFeatureLaneEventPane))
				peer.acceptsLaneEventPriority.Store(slices.Contains(message.Features, hubFeatureLaneEventPriority))
				peer.acceptsLaneEventLong.Store(slices.Contains(message.Features, hubFeatureLaneEventLong))
				peer.acceptsPaneCaptureDoc.Store(slices.Contains(message.Features, hubFeaturePaneCaptureDoc))
				peer.acceptsCloseStatusCompleted.Store(slices.Contains(message.Features, hubFeatureCloseStatusCompleted))
				peer.acceptsWorktreeListDetail.Store(slices.Contains(message.Features, hubFeatureWorktreeListDetail))
				peer.acceptsWorktreeListFailureDetail.Store(slices.Contains(message.Features, hubFeatureWorktreeListFailureDetail))
				peer.acceptsHostActivity.Store(slices.Contains(message.Features, hubFeatureHostActivity))
				peer.acceptsCheckoutPull.Store(slices.Contains(message.Features, hubFeatureCheckoutPull))
				peer.acceptsEndedPanes.Store(slices.Contains(message.Features, hubFeatureEndedPanes))
				peer.acceptsFinalLost.Store(slices.Contains(message.Features, hubFeatureFinalLost))
				peer.acceptsResultID.Store(slices.Contains(message.Features, hubFeatureResultID))
				peer.acceptsLaunchProof.Store(slices.Contains(message.Features, hubFeatureLaunchProof))
				peer.acceptsLaunchFaultSuccessor.Store(slices.Contains(message.Features, hubFeatureLaunchFaultSuccessor))
				peer.acceptsCheckoutSparse.Store(slices.Contains(message.Features, hubFeatureCheckoutSparse))
				peer.acceptsCheckoutBranch.Store(slices.Contains(message.Features, hubFeatureCheckoutBranch))
				peer.acceptsSpawnStageSubmit.Store(slices.Contains(message.Features, hubFeatureSpawnStageSubmit))
				peer.acceptsSpawnStageCheckout.Store(slices.Contains(message.Features, hubFeatureSpawnStageCheckout))
				peer.acceptsNodeLoops.Store(slices.Contains(message.Features, hubFeatureNodeLoops))
				peer.acceptsHostDisk.Store(slices.Contains(message.Features, hubFeatureHostDisk))
				peer.acceptsHostMemorySwapTotal.Store(slices.Contains(message.Features, hubFeatureHostMemorySwapTotal))
				peer.acceptsRelayUncertainBatch.Store(slices.Contains(message.Features, hubFeatureRelayUncertainBatch))
				// Published last: a reader that sees featuresKnown must also see
				// every accept bit above, or a held final loss could be written
				// before acceptsFinalLost is set (mergewake, hk 5351).
				peer.featuresKnown.Store(true)
				peer.markFeaturesReady()
				continue
			case "job.spawn":
				go client.handleHubSpawn(ctx, peer, message)
			case "job.spawn.grant":
				client.deliverSpawnGrant(message.RequestID, message.Granted)
			case "node.command":
				go client.handleNodeCommand(ctx, peer, message)
			}
		}
	}()
	ticker := time.NewTicker(client.pingInterval)
	defer ticker.Stop()
	helloAck := time.NewTimer(client.helloAckTimeoutOrDefault())
	defer helloAck.Stop()
	helloRetried, acked, capsResent := false, false, false
	prefer := time.NewTicker(client.preferRetry)
	defer prefer.Stop()
	closeOpsRecheck := time.NewTicker(cmp.Or(client.closeOpsRecheckEvery, closeOpsRecheckInterval))
	defer closeOpsRecheck.Stop()
	type preferenceResult struct {
		connection *websocket.Conn
		endpoint   string
		switched   bool
	}
	preferenceResults := make(chan preferenceResult, 1)
	serveDone := make(chan struct{})
	defer close(serveDone)
	preferenceProbing := false
	// heldLane are lane.event records taken from client.events before the hub's
	// feature state was known; they are written once it is (laneEventsKnown).
	var heldLane []hubClientEvent
	defer func() { client.releaseRelayEvents(heldLane...) }()
	for {
		for len(heldLane) > 0 && peer.laneEventsKnown(acked) {
			event := heldLane[0]
			if err := peer.write(ctx, peer.relayWire(event)); err != nil {
				return nil, err
			}
			client.commitRelaySent(event)
			heldLane = heldLane[1:]
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case err := <-readErrors:
			return nil, err
		case <-registered:
			// Any pong proves the hub registered this node; stop waiting.
			acked = true
			helloAck.Stop()
			// The hub answered after its features (it queues them at connect), so
			// the lane.event records the handshake held are written now.
			if err := client.writeRelayBurst(ctx, peer, peer.laneEventsKnown(acked)); err != nil {
				return nil, err
			}
			if helloRetried && !capsResent {
				// The pong may answer the first hello, merely late: the
				// capability-free hello then replaced a capable record. Send
				// the full hello once more; a hub that rejects capabilities
				// drops it and keeps the record it already has.
				capsResent = true
				if err := client.writeHello(ctx, peer, client.helloCapabilities(client.spawnHelloCapabilities(ctx))); err != nil {
					return nil, err
				}
				// A repeated hello resets the hub's job and host state for
				// this node; repeat that state at once, as the fallback does.
				if err := peer.write(ctx, hubClientWireEvent(client.heartbeatEvent(ctx))); err != nil {
					return nil, err
				}
				if err := client.writeRelayBurst(ctx, peer, peer.laneEventsKnown(acked)); err != nil {
					return nil, err
				}
			}
		case <-helloAck.C:
			if acked {
				// The timer fired as the pong arrived; the hub registered us.
				continue
			}
			if helloRetried {
				// The capability-free hello went unanswered too, so the
				// problem is not the capabilities field. Keep the session and
				// its pings as before; the next reconnect starts over.
				client.warn("hub did not acknowledge hello")
				continue
			}
			helloRetried = true
			client.warn("hub did not acknowledge hello with capabilities; retrying without them")
			if err := client.writeHello(ctx, peer, nil); err != nil {
				return nil, err
			}
			// A hub that dropped the hello also dropped the state written
			// right behind it; repeat that state now that it can land.
			if err := peer.write(ctx, hubClientWireEvent(client.heartbeatEvent(ctx))); err != nil {
				return nil, err
			}
			if err := client.writeRelayBurst(ctx, peer, peer.laneEventsKnown(acked)); err != nil {
				return nil, err
			}
			helloAck.Reset(client.helloAckTimeoutOrDefault())
		case event := <-client.events:
			if relayHeldForFeatures(event) && !peer.laneEventsKnown(acked) {
				heldLane = append(heldLane, event)
				continue
			}
			if err := peer.write(ctx, peer.relayWire(event)); err != nil {
				client.releaseRelayEvents(event)
				return nil, err
			}
			client.commitRelaySent(event)
		case <-ticker.C:
			if err := peer.write(ctx, hubOutbound{Type: "ping"}); err != nil {
				return nil, err
			}
			if err := peer.write(ctx, hubClientWireEvent(client.heartbeatEvent(ctx))); err != nil {
				return nil, err
			}
			if err := client.writeRelayBurst(ctx, peer, peer.laneEventsKnown(acked)); err != nil {
				return nil, err
			}
		case <-closeOpsRecheck.C:
			// Readiness for close ops changes while connected (an older
			// watcher ends, the barrier is recorded, an older launcher
			// starts): register again with the fresh answer. After a hello
			// fallback the capable hello was sent again once acknowledged
			// (capsResent), so a re-check resends it too; a hub that refuses
			// capabilities drops it and keeps the record it has.
			if !acked || helloRetried && !capsResent {
				continue
			}
			ready, reason := client.closeOpsReadiness(ctx)
			previousReady := client.closeOpsAdvertised.Load()
			client.closeOpsReasonMu.Lock()
			previousReason := client.closeOpsReason
			if previousReady == ready && previousReason == reason {
				client.closeOpsReasonMu.Unlock()
				continue
			}
			client.closeOpsReason = reason
			client.closeOpsReasonMu.Unlock()
			attrs := append([]any{"ready", ready}, closeOpsReadinessLogAttrs(reason)...)
			slog.Info("close ops readiness changed", attrs...)
			if ready == previousReady {
				continue
			}
			capabilities := client.helloCapabilities(client.helloCapabilitiesForCloseOpsReadiness(ctx, ready, reason))
			if err := client.writeHello(ctx, peer, capabilities); err != nil {
				return nil, err
			}
			// A repeated hello resets the hub's job and host state for this
			// node; repeat that state at once.
			if err := peer.write(ctx, hubClientWireEvent(client.heartbeatEvent(ctx))); err != nil {
				return nil, err
			}
			if err := client.writeRelayBurst(ctx, peer, peer.laneEventsKnown(acked)); err != nil {
				return nil, err
			}
		case result := <-preferenceResults:
			preferenceProbing = false
			if result.switched {
				// Hand the already-open candidate back to serve, which
				// continues the session on it. The old connection stays live
				// until this point, so a failed preference probe cannot cause
				// an outage.
				client.endpoint = result.endpoint
				_ = connection.CloseNow()
				return result.connection, nil
			}
		case <-prefer.C:
			if preferenceProbing {
				continue
			}
			preferenceProbing = true
			go func() {
				attemptContext, cancel := context.WithTimeout(ctx, 5*time.Second)
				candidate, endpoint, switched := client.dialPreferred(attemptContext)
				cancel()
				result := preferenceResult{connection: candidate, endpoint: endpoint, switched: switched}
				select {
				case preferenceResults <- result:
				case <-serveDone:
					if candidate != nil {
						_ = candidate.CloseNow()
					}
				}
			}()
		}
	}
}

// hubInboundQueueDepth bounds the ordered work one session may owe its inbound
// dispatcher. A node that cannot keep up ends the session instead of dropping
// single frames silently; the resync on reconnect replays what the hub is owed.
const hubInboundQueueDepth = 256

// errHubInboundQueueFull ends a session whose inbound backlog overran the
// queue: losing a job.revoked or relay.persisted silently is worse than a
// reconnect, which resyncs node state and lets the hub replay what it is owed.
var errHubInboundQueueFull = errors.New("hub inbound work queue full")

// hubSessionEndReason names the class of failure that ended a hub session and
// the peer's close code when it sent one. Nothing else is reported: an error's
// text can carry the endpoint, and a transport response can reflect a
// credential through an intermediary. write_timeout is the 5 s write deadline
// in hubClientConnection.write; inbound_full is errHubInboundQueueFull.
func hubSessionEndReason(err error) (string, int) {
	if code := websocket.CloseStatus(err); code != -1 {
		return "closed_by_hub", int(code)
	}
	switch {
	case errors.Is(err, errHubInboundQueueFull):
		return "inbound_full", 0
	case errors.Is(err, errHubRedial):
		return "redial", 0
	case errors.Is(err, context.DeadlineExceeded):
		return "write_timeout", 0
	case errors.Is(err, context.Canceled):
		return "local_stop", 0
	}
	return "read", 0
}

// serveHubInbound runs the ordered half of inbound hub work. Handlers that
// may block on a lock, the node journal or the network - failover,
// job.revoked, job.assigned, relay.persisted, pool.cooling.ack and
// idle-wake.route - leave the read loop for this one worker, which preserves
// the wire's receive order between them. A session-fatal error (a job.revocation.ack write failure) returns
// through readErrors, the same channel the reader uses.
func (client *HubClient) serveHubInbound(ctx context.Context, peer *hubClientConnection, inbound <-chan hubOutboundMessage, readErrors chan<- error, done <-chan struct{}) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-done:
			client.drainHubInbound(ctx, peer, inbound)
			return
		case message := <-inbound:
			if err := client.handleHubInboundMessage(ctx, peer, message); err != nil {
				select {
				case readErrors <- err:
				case <-ctx.Done():
				case <-done:
				}
				// The error ends the session, but the frames already read are
				// still this node's to apply: drain them like any other end.
				client.drainHubInbound(ctx, peer, inbound)
				return
			}
			if client.inboundHandled != nil {
				client.inboundHandled(message)
			}
		}
	}
}

// drainHubInbound applies what the reader already queued as the session ends
// - a read error, an endpoint switch, or a handler that failed against the
// dead connection - so a received job.revoked or relay.persisted is never
// silently dropped. A failed ack write is not a reason to drop the rest of
// the queue: the hub replays unacked work on reconnect.
func (client *HubClient) drainHubInbound(ctx context.Context, peer *hubClientConnection, inbound <-chan hubOutboundMessage) {
	for {
		select {
		case <-ctx.Done():
			return
		case message := <-inbound:
			if err := client.handleHubInboundMessage(ctx, peer, message); errors.Is(err, errHubRedial) {
				return
			}
		default:
			return
		}
	}
}

// handleHubInboundMessage is the ordered dispatcher's per-frame switch. It
// returns the error that must end the session; local warnings are handled
// inside each case.
func (client *HubClient) handleHubInboundMessage(ctx context.Context, peer *hubClientConnection, message hubOutboundMessage) error {
	switch message.Type {
	case "redial":
		return errHubRedial
	case "failover":
		client.handleHubFailover(ctx, message)
	case "job.revoked":
		if err := writeHubRevocation(client.jobsInboxRoot, hubJobRevokedEvent{Type: message.Type, JobID: message.JobID, Epoch: message.Epoch}); err != nil {
			client.warn("job revocation local write unavailable")
		} else if err := peer.write(ctx, hubClientWireEvent(hubClientEvent{Kind: "job.revocation.ack", Payload: hubJobCompletionPayload(message.JobID, message.Epoch)})); err != nil {
			return err
		}
	case "job.assigned":
		if client.jobsInboxRoot == "" {
			client.warnMessage("job assignment local root unavailable: " + message.JobID)
			return nil
		}
		if err := jobowner.Assign(filepath.Join(client.jobsInboxRoot, "jobs"), message.JobID, message.Epoch); err != nil {
			client.warnMessage("job assignment local write unavailable: " + message.JobID)
			return nil
		}
		// Monotonic: a superseded session's drain can still run while a newer
		// session already recorded a later epoch for the same job, and the
		// heartbeat read side only raises a scanned epoch, never lowers it.
		// Completion records keep the epoch of the producing attempt.
		client.assignmentMu.Lock()
		if message.Epoch > client.assignedJobs[message.JobID] {
			client.assignedJobs[message.JobID] = message.Epoch
		}
		client.assignmentMu.Unlock()
	case "relay.persisted", "pool.cooling.ack":
		client.recordRelayPersisted(message)
	case "idle-wake.route":
		if manager := client.idleWakeManager(); manager != nil {
			manager.ApplyRoute(ctx, hubIdleWakeRouteEvent{Type: message.Type, EventID: message.IdleWakeEventID, Pane: message.Pane, Eligible: message.Eligible, Lane: message.Lane, Text: message.Text, JobID: message.JobID, Reason: message.Reason})
		}
	}
	return nil
}

// relayWriter is the one-event write this connection performs. Taking it as a
// function is what lets writeRelayEvents be exercised with a write that fails
// half-way through a batch.
func (peer *hubClientConnection) relayWriter(ctx context.Context) func(hubClientEvent) error {
	return func(event hubClientEvent) error { return peer.write(ctx, peer.relayWire(event)) }
}

// handleRelayInject is isolated from serve so transport extensions can add
// their own outbound message cases without changing relay acknowledgement.
func (client *HubClient) handleRelayInject(ctx context.Context, peer *hubClientConnection, message hubOutboundMessage) {
	client.respondRelayInject(ctx, peer, message)
}

const defaultRelayInjectTimeout = 10 * time.Second

func relayInjectTimeout(configured time.Duration) time.Duration {
	if configured > 0 {
		return configured
	}
	if timeout, err := time.ParseDuration(os.Getenv("RELAY_INJECT_TIMEOUT")); err == nil && timeout > 0 {
		return timeout
	}
	return defaultRelayInjectTimeout
}

func (client *HubClient) respondRelayInject(parent context.Context, peer *hubClientConnection, message hubOutboundMessage) {
	client.relayBusyManager().offer(parent, message)
}

func (client *HubClient) relayInjectTimeout() time.Duration {
	if client.relayControl.relayInjectTimeout > 0 {
		return client.relayControl.relayInjectTimeout
	}
	return defaultRelayInjectTimeout
}

func (client *HubClient) relayStore() *Store {
	client.outboxMu.Lock()
	defer client.outboxMu.Unlock()
	return client.outbox
}

func (client *HubClient) relayHeldByKey(ctx context.Context, lane string, eventID int64) (relayHeld, bool, error) {
	store := client.relayStore()
	if store == nil {
		return relayHeld{}, false, nil
	}
	return store.RelayHeldByKey(ctx, lane, eventID)
}

func (client *HubClient) nextRelayRecvSeq() int64 {
	client.relayRecvSeqMu.Lock()
	defer client.relayRecvSeqMu.Unlock()
	client.relayRecvSeq++
	return client.relayRecvSeq
}

func (client *HubClient) seedRelayRecvSeq(value int64) {
	client.relayRecvSeqMu.Lock()
	if value > client.relayRecvSeq {
		client.relayRecvSeq = value
	}
	client.relayRecvSeqMu.Unlock()
}

func (client *HubClient) heartbeatEvent(ctx context.Context) hubClientEvent {
	// The herdr snapshot is read before the job scan: it reports each pane's
	// idle/done status, which retires long-idle jobs from the active list.
	collectSessions := client.sessionSnapshotHook()
	var states []HerdrAgentState
	var sessionsErr error
	if collectSessions != nil {
		lookup, cancel := context.WithTimeout(ctx, hubSessionSnapshotTimeout)
		states, sessionsErr = collectSessions(lookup)
		cancel()
	}
	scanned := scanHubActiveJobsWithPanes(ctx, client.jobsInboxRoot, client.panesAliveHook())
	client.assignmentMu.Lock()
	for i := range scanned {
		if epoch, err := jobowner.Epoch(filepath.Join(client.jobsInboxRoot, "jobs"), scanned[i].JobID); err == nil && epoch > scanned[i].Epoch {
			scanned[i].Epoch = epoch
		}
		if epoch := client.assignedJobs[scanned[i].JobID]; epoch > scanned[i].Epoch {
			scanned[i].Epoch = epoch
		}
	}
	client.assignmentMu.Unlock()
	active := scanned
	switch {
	case collectSessions != nil && sessionsErr == nil:
		active = client.dropLongIdleJobs(scanned, states, client.nowUTC())
	case collectSessions != nil:
		client.resetIdleClock()
	}
	heartbeat := hubHeartbeatPayload{Status: "alive", Checks: runHubChecks(ctx, client.checks, client.execute), ActiveJobs: active, HostSignals: client.hostSignalsForHeartbeat(ctx), HostActivity: client.hostActivityForHeartbeat(ctx), Readiness: client.readinessForHeartbeat(ctx)}
	if client.checkoutPeerAccepted() {
		heartbeat.Checkouts = client.checkoutRevisionsForHeartbeat(ctx)
	}
	if provider := client.stallBeatProvider(); provider != nil {
		if beat := provider(); beat != nil {
			heartbeat.StallDetect = beat
		}
	}
	if open := client.endedPanesForHeartbeat(); open != nil {
		heartbeat.EndedPanes = open
	}
	if loops := client.nodeLoopsForPeer(); loops != nil {
		heartbeat.Loops = loops
	}
	heartbeat.HostDisk = client.hostDiskForHeartbeat(ctx)
	collectLoad := client.hostLoadCollector
	if collectLoad == nil {
		collectLoad = collectHubHostLoad
	}
	if load, err := collectLoad(ctx); err == nil {
		heartbeat.HostLoad = &load
		client.loadErrorWarned.Store(false)
	} else if !client.loadErrorWarned.Swap(true) && client.warn != nil {
		client.warn("host load unavailable: " + err.Error())
	}
	collectMemory := client.hostMemoryCollector
	if collectMemory == nil {
		collectMemory = collectHubHostMemory
	}
	if memory, err := collectMemory(ctx); err == nil {
		if !client.activityPeerAccepted() && memory != nil && memory.SwapOutPerS != nil {
			// An older hub rejects an unknown host_memory name. The rate is
			// still sampled, so the next one stays a delta.
			memory = cloneHubHostMemory(memory)
			memory.SwapOutPerS = nil
		}
		if memory != nil && memory.SwapTotalMB != nil && !client.swapTotalPeerAccepted() {
			// The same closed-payload rule: an older hub refuses the name
			// (hubFeatureHostMemorySwapTotal). The total is still read.
			memory = cloneHubHostMemory(memory)
			memory.SwapTotalMB = nil
		}
		heartbeat.HostMemory = memory
	}
	if heartbeat.HostSignals != nil && slices.ContainsFunc(heartbeat.HostSignals.Artifacts, func(report artifactReport) bool {
		return len(report.Ancestors) != 0
	}) {
		if _, fits := marshalHubHeartbeatForWire(heartbeat); !fits {
			signals := *heartbeat.HostSignals
			signals.Artifacts = slices.Clone(signals.Artifacts)
			for i := range signals.Artifacts {
				signals.Artifacts[i].Ancestors = nil
			}
			heartbeat.HostSignals = &signals
		}
	}
	if collectSessions == nil {
		payload, _ := json.Marshal(heartbeat)
		return hubClientEvent{Kind: "heartbeat", Payload: payload}
	}
	if sessionsErr != nil {
		heartbeat.SnapshotStatus = hubSnapshotStatusUnavailable
		heartbeat.Sessions = nil
		heartbeat.Truncated = false
		payload, _ := marshalHubHeartbeatForWire(heartbeat)
		return hubClientEvent{Kind: "heartbeat", Payload: payload}
	}
	heartbeat.SnapshotStatus = hubSnapshotStatusOK
	payload := marshalHubHeartbeatWithSessions(heartbeat, states)
	return hubClientEvent{Kind: "heartbeat", Payload: payload}
}

// SetStallDetect registers the detector's beat provider. When it is nil the
// heartbeat carries no stall_detect field, which is how the hub knows this
// node never ran the detector rather than the detector having stopped.
func (client *HubClient) SetStallDetect(provider func() *hubStallBeatPayload) {
	client.stallBeatMu.Lock()
	client.stallBeat = provider
	client.stallBeatMu.Unlock()
}

func (client *HubClient) stallBeatProvider() func() *hubStallBeatPayload {
	client.stallBeatMu.Lock()
	defer client.stallBeatMu.Unlock()
	return client.stallBeat
}

func hubJobCompletionPayload(jobID string, epoch uint64) json.RawMessage {
	payload, _ := json.Marshal(struct {
		JobID string `json:"job_id"`
		Epoch uint64 `json:"epoch"`
	}{JobID: jobID, Epoch: epoch})
	return payload
}

// hubJobCompletionPayloadForJob carries the claim's agent_label alongside the
// terminal record. The hub needs it to late-register a job it never saw in a
// heartbeat; it is metadata on an already-terminal record, not a claim.
func hubJobCompletionPayloadForJob(job HubActiveJob, eventID string, replay bool) json.RawMessage {
	payload, _ := json.Marshal(struct {
		JobID          string `json:"job_id"`
		Epoch          uint64 `json:"epoch"`
		AgentLabel     string `json:"agent_label,omitempty"`
		OwnerLane      string `json:"owner_lane,omitempty"`
		Label          string `json:"label,omitempty"`
		Host           string `json:"host,omitempty"`
		ReportPath     string `json:"report_path,omitempty"`
		ReportLastLine string `json:"report_last_line,omitempty"`
		EventID        string `json:"event_id,omitempty"`
		Replay         bool   `json:"replay,omitempty"`
	}{job.JobID, job.Epoch, job.AgentLabel, job.OwnerLane, job.Label, job.Host, job.ReportPath, job.ReportLastLine, eventID, replay})
	return payload
}

func compactHubRelayEventText(value string, normalizeNewlines bool) string {
	value, _ = truncateHubRelayPayloadText(value, normalizeNewlines)
	return value
}

// normalizeRelayEventText applies the hub's own receipt rules - the 240-rune
// bound and newline removal - on the node, before either the outbox key or the
// wire payload is built. The hub truncates these fields on arrival and rejects
// an embedded newline outright, so a value normalized on only one side is
// exactly how a relay.persisted acknowledgement stops naming the row it was
// meant to retire.
func normalizeRelayEventText(value string) string {
	return compactHubRelayEventText(value, true)
}

// relayEventWireForm is the one normalized form of a scanned record. The outbox
// key, the wire payload, and the hub's acknowledgement are all built from it,
// so the five key fields are the same strings on the scan path, the
// `panewire emit` path, and the restart replay path alike.
func relayEventWireForm(job hubScannedRelayEvent) hubScannedRelayEvent {
	if job.Kind == "lane.event" {
		// lane.event text was validated by emit before its file was written. A
		// cut for an older hub is made only on the wire (lane_event_long.go), so
		// the outbox key stays text-free. Do not apply the job.* 240-rune
		// normalizer here: a second shape would strand its persisted cursor.
		return job
	}
	job.OwnerLane = normalizeRelayEventText(job.OwnerLane)
	job.Label = normalizeRelayEventText(job.Label)
	job.Host = normalizeRelayEventText(job.Host)
	job.ReportPath = normalizeRelayEventText(job.ReportPath)
	job.ReportLastLine = normalizeRelayEventText(job.ReportLastLine)
	job.Reason = normalizeRelayEventText(job.Reason)
	job.Question = normalizeRelayEventText(job.Question)
	job.PR = normalizeRelayEventText(job.PR)
	job.Head = normalizeRelayEventText(job.Head)
	job.PaneID = normalizeRelayEventText(job.PaneID)
	job.EventID = normalizeRelayEventText(job.EventID)
	return job
}

// relayEventOutboxKeyFor keys the outbox by exactly what leaves the node. A
// job.completed payload carries no reason field, so the hub can only ever echo
// an empty reason for it; keying such a row by the record's own reason is a
// mismatch that leaves persisted_at NULL for good. Callers must pass the wire
// form: a key built from un-normalized text names a row nothing will ever
// acknowledge.
func relayEventOutboxKeyFor(job hubScannedRelayEvent) relayOutboxKey {
	if job.Kind == "lane.event" {
		return relayOutboxKey{Kind: job.Kind, JobID: job.JobID, Epoch: job.Epoch, Lane: job.OwnerLane, EventID: job.EventID}
	}
	reason := job.Reason
	if job.Kind == "job.completed" {
		reason = ""
	}
	// EventID distinguishes one durable event file from the job's next round;
	// an empty one preserves the legacy five-field key for old producers.
	return relayOutboxKey{Kind: job.Kind, JobID: job.JobID, Epoch: job.Epoch, ReportPath: job.ReportPath, Reason: reason, EventID: job.EventID}
}

// nowUTC is the node's injectable clock for every recorded timestamp (outbox
// retry, held relays, readiness), so a fixture can pin the sixty-second
// backoff instead of racing the wall clock. Elapsed-time deadlines stay on
// the wall clock.
func (client *HubClient) nowUTC() time.Time {
	if client.now != nil {
		return client.now().UTC()
	}
	return time.Now().UTC()
}

// jobCompletionEvents is the node-side producer for the fenced completion
// contract. It emits only a local terminal-event ID/epoch once per epoch.
func (client *HubClient) jobCompletionEvents() []hubClientEvent {
	completed := scanHubRelayEventsWithin(client.jobsInboxRoot, relayOutboxMaxAge())
	events := make([]hubClientEvent, 0, len(completed))
	for _, job := range completed {
		if event, ok := client.relayEventForSend(job); ok {
			events = append(events, event)
		}
	}
	return events
}

// relayEventForSend applies the outbox gate and builds the wire payload. It is
// the single place that decides whether a scanned record is still owed to the
// hub, so `panewire emit` and the periodic scan cannot disagree.
func (client *HubClient) relayEventForSend(job hubScannedRelayEvent) (hubClientEvent, bool) {
	job = relayEventWireForm(job)
	key := relayEventOutboxKeyFor(job)
	if client.suppressPreMigrationRelayEvent(job, key) {
		return hubClientEvent{}, false
	}
	if client.outbox != nil {
		if outstanding, found, err := client.outbox.UnpersistedRelayOutboxKey(context.Background(), key); err != nil {
			client.warnMessage("relay outbox outstanding key unavailable")
		} else if found && outstanding.Epoch == job.Epoch {
			// The event file owns its epoch. An older sender may have saved
			// a later assignment on this same outbox row; never replay that
			// later epoch as if this attempt had produced it.
			key = outstanding
		}
	}
	send, replay := client.selectRelayEvent(key)
	if !send {
		return hubClientEvent{}, false
	}
	if job.Kind == "job.completed" {
		client.completedJobs[job.JobID] = job.Epoch
	}
	if job.Kind == "lane.event" {
		payload, _ := json.Marshal(struct {
			OwnerLane string           `json:"owner_lane"`
			EventID   string           `json:"event_id"`
			Text      string           `json:"text"`
			Epoch     uint64           `json:"epoch,omitempty"`
			Truncated bool             `json:"truncated,omitempty"`
			Replay    bool             `json:"replay,omitempty"`
			Cause     string           `json:"cause,omitempty"`
			Head      string           `json:"head,omitempty"`
			PR        string           `json:"pr,omitempty"`
			Notice    *ownerInfoNotice `json:"notice,omitempty"`
		}{job.OwnerLane, job.EventID, job.Text, job.Epoch, job.Truncated, replay, job.Cause, job.Head, job.PR, job.Notice})
		payload = relayPayloadDeliveryClass(payload, job.DeliveryClass)
		payload = relayPayloadNotifyType(payload, job.NotifyType)
		return hubClientEvent{Kind: job.Kind, Payload: payload, relayKey: key, relayPending: true, senderPane: laneEventSenderPane(job), orderPriority: job.Priority, sinkRecord: job.Sink}, true
	}
	payload := hubJobCompletionPayloadForJob(job.HubActiveJob, job.EventID, replay)
	if job.Kind == "job.escalate" || job.Kind == "job.joined" || relayTerminalSignalKinds[job.Kind] {
		payload, _ = json.Marshal(struct {
			JobID          string `json:"job_id"`
			Epoch          uint64 `json:"epoch"`
			AgentLabel     string `json:"agent_label,omitempty"`
			OwnerLane      string `json:"owner_lane,omitempty"`
			Label          string `json:"label,omitempty"`
			Host           string `json:"host,omitempty"`
			ReportPath     string `json:"report_path,omitempty"`
			ReportLastLine string `json:"report_last_line,omitempty"`
			Reason         string `json:"reason"`
			Final          bool   `json:"final,omitempty"`
			Question       string `json:"question,omitempty"`
			PR             string `json:"pr,omitempty"`
			Head           string `json:"head,omitempty"`
			PaneID         string `json:"pane_id,omitempty"`
			EventID        string `json:"event_id,omitempty"`
			Replay         bool   `json:"replay,omitempty"`
		}{job.JobID, job.Epoch, job.AgentLabel, job.OwnerLane, job.Label, job.Host, job.ReportPath, job.ReportLastLine, job.Reason, job.Final, job.Question, job.PR, job.Head, job.PaneID, job.EventID, replay})
	}
	if job.Late && job.Kind == "job.completed" {
		var fields map[string]json.RawMessage
		_ = json.Unmarshal(payload, &fields)
		fields["late"] = json.RawMessage("true")
		payload, _ = json.Marshal(fields)
	}
	payload = relayPayloadDeliveryClass(payload, job.DeliveryClass)
	payload = relayPayloadNotifyType(payload, job.NotifyType)
	payload = relayPayloadOptionalString(payload, "cause", job.Cause)
	payload = relayPayloadOptionalString(payload, "head", job.Head)
	resultID := ""
	if job.Kind == "job.completed" && validLaneEventID(job.ResultID) {
		resultID = job.ResultID
	}
	return hubClientEvent{Kind: job.Kind, Payload: payload, relayKey: key, relayPending: true, finalLost: job.Kind == "job.lost" && job.Final, resultID: resultID}, true
}

// suppressPreMigrationRelayEvent retires event files that predate this node's
// event-identity migration by more than the grace window. Deploying the keyed
// outbox used to replay the whole retained backlog as fresh notifications -
// including the completion an old binary already sent. The cutoff is this
// node's own migration instant minus relayMigrationGrace: events inside the
// window may be relayed (a rolling restart's in-flight work is still fresh
// news), everything older is recorded as suppressed and never offered. A
// missing migration stamp or an unidentifiable file fails open, since a lost
// notification is worse than a duplicate - and a store that never migrated
// has no stamp, so a recreated or relocated database suppresses nothing.
// Every suppression is logged once, the first scan that retires the file:
// silent loss is the failure mode this gate exists against.
func (client *HubClient) suppressPreMigrationRelayEvent(job hubScannedRelayEvent, key relayOutboxKey) bool {
	if client.outbox == nil || key.EventID == "" || job.Kind == "lane.event" || job.EventTime.IsZero() {
		return false
	}
	migratedAt, ok, err := client.outbox.RelayEventIDMigrationAt(context.Background())
	if err != nil {
		client.warnMessage("relay migration stamp unavailable")
		return false
	}
	cutoff := migratedAt.Add(-relayMigrationGrace)
	if !ok || !job.EventTime.Before(cutoff) {
		return false
	}
	recorded, err := client.outbox.RecordRelaySuppressed(context.Background(), key, client.nowUTC())
	if err != nil {
		client.warnMessage("relay suppression record failed")
	} else if recorded {
		client.warnMessage(fmt.Sprintf("relay suppressed %s %s for %s: event file predates this node's migration cutoff %s", job.Kind, key.EventID, key.JobID, cutoff.Format(time.RFC3339)))
	}
	return true
}

// selectRelayEvent answers "should this record go out now, and is it a replay".
// It deliberately writes nothing durable: sent_at belongs to commitRelaySent,
// once the write has actually left the node. Stamping here is what made a
// batch that died half-way mark records it never sent, so the backoff held
// them back and a restart repeated the whole thing.
//
// Without a durable outbox it degrades to the historical per-process memory,
// which is exactly the R19f behavior the SQLite table replaces.
func (client *HubClient) selectRelayEvent(key relayOutboxKey) (send bool, replay bool) {
	client.outboxMu.Lock()
	defer client.outboxMu.Unlock()
	if client.completedReports == nil {
		client.completedReports = make(map[string]struct{})
	}
	if client.relayInflight == nil {
		client.relayInflight = make(map[string]struct{})
	}
	text := key.String()
	// A record already queued for a write it has not been stamped for is not
	// offered again; otherwise the scan and `panewire emit` would both take it.
	if _, inflight := client.relayInflight[text]; inflight {
		return false, false
	}
	_, sentThisProcess := client.completedReports[text]
	if client.outbox == nil {
		if sentThisProcess {
			return false, false
		}
		client.relayInflight[text] = struct{}{}
		return true, false
	}
	state, err := client.outbox.RelayOutboxState(context.Background(), key)
	if err != nil {
		client.warnMessage("relay outbox state unavailable")
		if sentThisProcess {
			return false, false
		}
		client.relayInflight[text] = struct{}{}
		return true, false
	}
	if state.Persisted || state.Suppressed {
		client.completedReports[text] = struct{}{}
		return false, false
	}
	// The backoff gates a record that really did go out. One that was selected
	// and never written carries no stamp, so it lands here eligible again.
	if !state.SentAt.IsZero() && client.nowUTC().Sub(state.SentAt) < relayOutboxBackoff {
		return false, false
	}
	// A row already stamped by a previous process is a restart replay. The hub
	// records the flag; it never lets it change routing.
	replay = !sentThisProcess && !state.SentAt.IsZero()
	client.relayInflight[text] = struct{}{}
	return true, replay
}

// commitRelaySent stamps sent_at for a record whose write has succeeded. Until
// this runs the record is unsent as far as the outbox is concerned, which is
// what puts it back in the very next scan rather than behind the backoff.
func (client *HubClient) commitRelaySent(event hubClientEvent) {
	if !event.relayPending {
		return
	}
	client.outboxMu.Lock()
	defer client.outboxMu.Unlock()
	text := event.relayKey.String()
	delete(client.relayInflight, text)
	if client.completedReports == nil {
		client.completedReports = make(map[string]struct{})
	}
	client.completedReports[text] = struct{}{}
	if client.outbox == nil {
		return
	}
	if err := client.outbox.RecordRelaySent(context.Background(), event.relayKey, client.nowUTC()); err != nil {
		client.warnMessage("relay outbox attempt was not recorded")
	}
}

// releaseRelayEvents returns records that never reached the wire to the pool of
// sendable events. Nothing durable is touched: an event that was not sent must
// not carry a send stamp, and it must be eligible again immediately.
func (client *HubClient) releaseRelayEvents(events ...hubClientEvent) {
	client.outboxMu.Lock()
	defer client.outboxMu.Unlock()
	for _, event := range events {
		if event.relayPending {
			delete(client.relayInflight, event.relayKey.String())
		}
	}
}

// writeRelayEvents stamps each record only after its own write succeeded. A
// mid-batch failure therefore leaves every record behind it unstamped and
// retryable on the next connection, instead of stamped and never sent.
func (client *HubClient) writeRelayEvents(events []hubClientEvent, write func(hubClientEvent) error) error {
	for index, event := range events {
		if err := write(event); err != nil {
			client.releaseRelayEvents(events[index:]...)
			return err
		}
		client.commitRelaySent(event)
	}
	return nil
}

// recordRelayPersisted retires an outbox row once the hub confirms handoffkeep
// owns the record. From here the scan skips it for good.
func (client *HubClient) recordRelayPersisted(message hubOutboundMessage) {
	if message.Kind == "lane.event" && message.Lane != "" && message.ProducerEventID != "" {
		key := message.Lane + "\x00" + message.ProducerEventID
		client.relayAckWaitersMu.Lock()
		waiter := client.relayAckWaiters[key]
		delete(client.relayAckWaiters, key)
		client.relayAckWaitersMu.Unlock()
		if waiter != nil {
			select {
			case waiter <- message:
			default:
			}
		}
	}
	if client.outbox == nil {
		return
	}
	key := relayOutboxKey{Kind: message.Kind, JobID: message.JobID, Epoch: message.Epoch, ReportPath: message.ReportPath, Reason: message.Reason, Lane: message.Lane, EventID: message.ProducerEventID}
	if err := client.outbox.RecordRelayPersisted(context.Background(), key, client.nowUTC()); err != nil {
		client.warnMessage("relay outbox persistence was not recorded")
	}
}

// EnqueueRelayEventForEmit waits briefly for the hub's durable acknowledgement
// so emit can report a route rewrite or an unrouted disposition accurately.
func (client *HubClient) EnqueueRelayEventForEmit(ctx context.Context, job hubScannedRelayEvent) (hubOutboundMessage, bool) {
	key := job.OwnerLane + "\x00" + job.EventID
	waiter := make(chan hubOutboundMessage, 1)
	client.relayAckWaitersMu.Lock()
	if client.relayAckWaiters == nil {
		client.relayAckWaiters = make(map[string]chan hubOutboundMessage)
	}
	client.relayAckWaiters[key] = waiter
	client.relayAckWaitersMu.Unlock()
	if !client.EnqueueRelayEvent(job) {
		client.relayAckWaitersMu.Lock()
		delete(client.relayAckWaiters, key)
		client.relayAckWaitersMu.Unlock()
		return hubOutboundMessage{}, false
	}
	select {
	case answer := <-waiter:
		return answer, true
	case <-ctx.Done():
		client.relayAckWaitersMu.Lock()
		delete(client.relayAckWaiters, key)
		client.relayAckWaitersMu.Unlock()
		return hubOutboundMessage{}, false
	}
}

// EnqueueRelayEvent is the immediate-send path behind `panewire emit`. It
// bypasses the ten-second scan without bypassing the outbox gate.
func (client *HubClient) EnqueueRelayEvent(job hubScannedRelayEvent) bool {
	// The emit request does not carry the final flag. The durable event file
	// it names does, so the immediate path sends the same payload under the
	// same outbox key as the scan (hk 5351).
	if ledgerFinalLost(client.jobsInboxRoot, job) {
		job.Final = true
	}
	event, ok := client.relayEventForSend(job)
	if !ok {
		return false
	}
	select {
	case client.events <- event:
		return true
	default:
		// The event file is still on disk; the next scan picks it up. A drop is
		// not a send, so the record keeps its unstamped outbox row and is
		// eligible again straight away rather than after the retry backoff.
		client.releaseRelayEvents(event)
		client.warnMessage("relay event queue is full")
		return false
	}
}

// EnqueueIdleWakeRouteRequest asks the hub to resolve one already-settled
// observation. It is not a delivery acknowledgement and never touches the R21
// outbox; only the later lane.event does that.
func (client *HubClient) EnqueueIdleWakeRouteRequest(request idleWakeRouteRequest) bool {
	if !validIdleWakeRouteRequest(request) {
		return false
	}
	payload, err := json.Marshal(request)
	if err != nil {
		return false
	}
	select {
	case client.events <- hubClientEvent{Kind: "idle-wake.route.request", Payload: payload}:
		return true
	default:
		client.warnMessage("idle-wake route queue is full")
		return false
	}
}

// warnMessage tolerates the directly-constructed clients used by fixtures,
// which do not go through NewHubClient's defaulting.
func (client *HubClient) warnMessage(message string) {
	if client.warn != nil {
		client.warn(message)
	}
}

// infoMessage is warnMessage's INFO twin: a fixture without an info sink is silent.
func (client *HubClient) infoMessage(message string) {
	if client.info != nil {
		client.info(message)
	}
}

// SetRelayOutbox attaches the node's durable outbox. The daemon calls it once
// its SQLite store is open.
func (client *HubClient) SetRelayOutbox(store *Store) {
	client.outboxMu.Lock()
	client.outbox = store
	client.outboxMu.Unlock()
	client.relayBusyManager().restore(context.Background())
}

// SetPanesAlive attaches the pane liveness lookup used to drop jobs whose pane
// is gone. A nil hook keeps the heartbeat's inbox-only active set.
func (client *HubClient) SetPanesAlive(panesAlive panesAliveFunc) {
	client.panesAliveMu.Lock()
	defer client.panesAliveMu.Unlock()
	client.panesAlive = panesAlive
}

// SetSessionSnapshot attaches the local herdr agent.list lookup used by the
// heartbeat. A nil hook preserves the pre-snapshot heartbeat shape.
func (client *HubClient) SetSessionSnapshot(collector func(context.Context) ([]HerdrAgentState, error)) {
	client.sessionMu.Lock()
	defer client.sessionMu.Unlock()
	client.sessionCollector = collector
}

func (client *HubClient) SetIdleWakeManager(manager *idleWakeManager) {
	client.idleWakeMu.Lock()
	client.idleWake = manager
	client.idleWakeMu.Unlock()
}

func (client *HubClient) idleWakeManager() *idleWakeManager {
	client.idleWakeMu.Lock()
	defer client.idleWakeMu.Unlock()
	return client.idleWake
}

func (client *HubClient) panesAliveHook() panesAliveFunc {
	client.panesAliveMu.Lock()
	defer client.panesAliveMu.Unlock()
	return client.panesAlive
}

func (client *HubClient) sessionSnapshotHook() func(context.Context) ([]HerdrAgentState, error) {
	client.sessionMu.Lock()
	defer client.sessionMu.Unlock()
	return client.sessionCollector
}

func hubClientWireEvent(event hubClientEvent) struct {
	Type    string          `json:"type"`
	Kind    string          `json:"kind"`
	Payload json.RawMessage `json:"payload"`
} {
	return struct {
		Type    string          `json:"type"`
		Kind    string          `json:"kind"`
		Payload json.RawMessage `json:"payload"`
	}{Type: "event", Kind: event.Kind, Payload: event.Payload}
}

func parseHubOutbound(payload []byte) (hubOutboundMessage, bool) {
	message, rejection := parseHubOutboundRejection(payload)
	return message, rejection.Class == ""
}

// parseHubOutboundRejection is parseHubOutbound with the reason a frame was
// refused. The drop path reports that class and answers the hub where the
// frame still names a request.
func parseHubOutboundRejection(payload []byte) (hubOutboundMessage, hubOutboundRejection) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || fields == nil {
		return hubOutboundMessage{}, hubOutboundRejection{Class: hubUnparsedJSON}
	}
	rawType, exists := fields["type"]
	if !exists {
		return hubOutboundMessage{}, hubOutboundRejection{Class: hubUnparsedJSON}
	}
	var message hubOutboundMessage
	if json.Unmarshal(rawType, &message.Type) != nil {
		return hubOutboundMessage{}, hubOutboundRejection{Class: hubUnparsedJSON}
	}
	reject := hubOutboundRejection{Class: hubUnparsedInvalidRequest, Type: message.Type}
	switch message.Type {
	case "ping", "pong", "redial":
		if len(fields) != 1 {
			return hubOutboundMessage{}, reject
		}
	case "failover":
		var emittedAt string
		if len(fields) != 4 || json.Unmarshal(fields["machine"], &message.Machine) != nil || json.Unmarshal(fields["phase"], &message.Phase) != nil || json.Unmarshal(fields["emitted_at"], &emittedAt) != nil || !parseHubFailoverEmittedAt(emittedAt, &message.EmittedAt) || !machineIDPattern.MatchString(message.Machine) || !validHubFailoverPhase(message.Phase) {
			return hubOutboundMessage{}, reject
		}
	case "job.revoked":
		if len(fields) != 3 || json.Unmarshal(fields["job_id"], &message.JobID) != nil || json.Unmarshal(fields["epoch"], &message.Epoch) != nil || !hubJobIDPattern.MatchString(message.JobID) || message.Epoch == 0 {
			return hubOutboundMessage{}, reject
		}
	case "job.assigned":
		if len(fields) != 3 || json.Unmarshal(fields["job_id"], &message.JobID) != nil || json.Unmarshal(fields["epoch"], &message.Epoch) != nil || !hubJobIDPattern.MatchString(message.JobID) || message.Epoch == 0 {
			return hubOutboundMessage{}, reject
		}
	case "hub.features":
		// Extra fields are a newer hub's; features alone is this node's business.
		if json.Unmarshal(fields["features"], &message.Features) != nil {
			return hubOutboundMessage{}, reject
		}
	case "relay.inject":
		if json.Unmarshal(fields["job_id"], &message.JobID) != nil || json.Unmarshal(fields["pane"], &message.Pane) != nil || json.Unmarshal(fields["text"], &message.Text) != nil || !hubJobIDPattern.MatchString(message.JobID) || message.Pane == "" || len(message.Pane) > 128 {
			return hubOutboundMessage{}, reject
		}
		if len(fields) == 4 {
			if !validHubNoteText(message.Text) {
				return hubOutboundMessage{}, reject
			}
		} else if len(fields) == 5 {
			var kind string
			if json.Unmarshal(fields["kind"], &kind) != nil || kind != "lane.event" || !validLaneRelayText(message.Text) {
				return hubOutboundMessage{}, reject
			}
		} else if len(fields) == 8 || len(fields) == 9 {
			if len(fields) == 9 {
				// The only ninth field is notify_type; null is not a string.
				var notifyType *string
				if json.Unmarshal(fields["notify_type"], &notifyType) != nil || notifyType == nil || !validRelayNotifyType(*notifyType) {
					return hubOutboundMessage{}, reject
				}
				message.NotifyType = *notifyType
			}
			if json.Unmarshal(fields["kind"], &message.Kind) != nil || (message.Kind != "lane.event" && message.Kind != "job.completed" && message.Kind != "job.escalate" && message.Kind != "job.joined") {
				return hubOutboundMessage{}, reject
			}
			if json.Unmarshal(fields["lane"], &message.Lane) != nil || json.Unmarshal(fields["event_id"], &message.EventID) != nil || json.Unmarshal(fields["deliver"], &message.DeliverPolicy) != nil || !validLaneReference(message.Lane) || message.EventID < 1 {
				return hubOutboundMessage{}, reject
			}
			if _, valid := parseRelayDeliveryPolicy(message.DeliverPolicy); !valid || !validRelayInjectedText(message.Kind, message.Text) {
				return hubOutboundMessage{}, reject
			}
		} else {
			return hubOutboundMessage{}, reject
		}
	case "relay.edit":
		if len(fields) != 3 || json.Unmarshal(fields["event_id"], &message.EventID) != nil || json.Unmarshal(fields["text"], &message.Text) != nil || message.EventID < 1 || !validRelayFinalText(message.Text) {
			return hubOutboundMessage{}, reject
		}
	case "relay.cancel":
		if len(fields) != 2 || json.Unmarshal(fields["event_id"], &message.EventID) != nil || message.EventID < 1 {
			return hubOutboundMessage{}, reject
		}
	case "relay.persisted", "pool.cooling.ack":
		if json.Unmarshal(fields["job_id"], &message.JobID) != nil || json.Unmarshal(fields["kind"], &message.Kind) != nil || json.Unmarshal(fields["epoch"], &message.Epoch) != nil || json.Unmarshal(fields["report_path"], &message.ReportPath) != nil || json.Unmarshal(fields["reason"], &message.Reason) != nil || json.Unmarshal(fields["event_id"], &message.EventID) != nil || !hubJobIDPattern.MatchString(message.JobID) || !(relayPersistedKinds[message.Kind] || message.Type == "pool.cooling.ack" && message.Kind == "job.lost") || message.EventID < 1 {
			return hubOutboundMessage{}, reject
		}
		if message.Kind == "lane.event" {
			// Older hubs acknowledge lane events with the shared relay
			// envelope only. The transport job_id still identifies the
			// producer's outbox row, so it is safe to retire that row below.
			if len(fields) != 7 && len(fields) < 9 {
				return hubOutboundMessage{}, reject
			}
			if raw, exists := fields["lane"]; exists && json.Unmarshal(raw, &message.Lane) != nil {
				return hubOutboundMessage{}, reject
			}
			if raw, exists := fields["producer_event_id"]; exists && json.Unmarshal(raw, &message.ProducerEventID) != nil {
				return hubOutboundMessage{}, reject
			}
			if len(fields) >= 9 && (!validLaneReference(message.Lane) || !validLaneEventID(message.ProducerEventID)) {
				return hubOutboundMessage{}, reject
			}
			if raw, exists := fields["no_route"]; exists && json.Unmarshal(raw, &message.NoRoute) != nil {
				return hubOutboundMessage{}, reject
			}
			if raw, exists := fields["routed_lane"]; exists && (json.Unmarshal(raw, &message.RoutedLane) != nil || !validLaneReference(message.RoutedLane)) {
				return hubOutboundMessage{}, reject
			}
		} else if len(fields) == 8 {
			// Newer hubs echo the producer's event identity so the
			// acknowledgement retires the exact event's outbox row. An
			// older seven-field acknowledgement leaves it empty and keeps
			// the legacy five-field match.
			if json.Unmarshal(fields["producer_event_id"], &message.ProducerEventID) != nil || len(message.ProducerEventID) > 240 {
				return hubOutboundMessage{}, reject
			}
		} else if len(fields) != 7 {
			return hubOutboundMessage{}, reject
		}
	case "idle-wake.route":
		for name := range fields {
			if name != "type" && name != "event_id" && name != "pane" && name != "eligible" && name != "lane" && name != "text" && name != "job_id" && name != "reason" {
				return hubOutboundMessage{}, reject
			}
		}
		if json.Unmarshal(fields["event_id"], &message.IdleWakeEventID) != nil || json.Unmarshal(fields["pane"], &message.Pane) != nil || json.Unmarshal(fields["eligible"], &message.Eligible) != nil {
			return hubOutboundMessage{}, reject
		}
		if raw, exists := fields["lane"]; exists && json.Unmarshal(raw, &message.Lane) != nil {
			return hubOutboundMessage{}, reject
		}
		if raw, exists := fields["text"]; exists && json.Unmarshal(raw, &message.Text) != nil {
			return hubOutboundMessage{}, reject
		}
		if raw, exists := fields["job_id"]; exists && json.Unmarshal(raw, &message.JobID) != nil {
			return hubOutboundMessage{}, reject
		}
		if raw, exists := fields["reason"]; exists && json.Unmarshal(raw, &message.Reason) != nil {
			return hubOutboundMessage{}, reject
		}
		if !validHubIdleWakeRouteEvent(hubIdleWakeRouteEvent{Type: message.Type, EventID: message.IdleWakeEventID, Pane: message.Pane, Eligible: message.Eligible, Lane: message.Lane, Text: message.Text, JobID: message.JobID, Reason: message.Reason}) {
			return hubOutboundMessage{}, reject
		}
	case "job.spawn.grant":
		if len(fields) != 3 || json.Unmarshal(fields["request_id"], &message.RequestID) != nil || !validHubSpawnRequestID(message.RequestID) || (string(fields["granted"]) != "true" && string(fields["granted"]) != "false") || json.Unmarshal(fields["granted"], &message.Granted) != nil {
			return hubOutboundMessage{}, reject
		}
	case "job.spawn":
		// Read the request id first: every refusal below can still answer the
		// hub for it, so the operation ends failed instead of at its deadline.
		_ = json.Unmarshal(fields["request_id"], &reject.RequestID)
		var brief hubSpawnBrief
		var briefFields map[string]json.RawMessage
		for name := range fields {
			if name != "type" && name != "request_id" && name != "cwd_key" && name != "brief" && name != "checkout" && name != "args" && name != "wait_seconds" && name != "deadline_ms" && name != "expires_ms" && name != "start_by_ms" && name != "operator_authorized" && name != "successor_eligible" {
				return hubOutboundMessage{}, reject
			}
		}
		if (len(fields) < 6 || len(fields) > 12) || json.Unmarshal(fields["request_id"], &message.RequestID) != nil || json.Unmarshal(fields["cwd_key"], &message.CWDKey) != nil || json.Unmarshal(fields["brief"], &brief) != nil || json.Unmarshal(fields["brief"], &briefFields) != nil || (len(briefFields) != 1) || json.Unmarshal(fields["args"], &message.Args) != nil || message.Args == nil || json.Unmarshal(fields["wait_seconds"], &message.WaitSeconds) != nil {
			return hubOutboundMessage{}, reject
		}
		if raw, ok := briefFields["inline"]; ok {
			if json.Unmarshal(raw, &brief.Inline) != nil {
				return hubOutboundMessage{}, reject
			}
		} else if raw, ok := briefFields["doc"]; ok {
			if json.Unmarshal(raw, &brief.Doc) != nil {
				return hubOutboundMessage{}, reject
			}
		} else {
			return hubOutboundMessage{}, reject
		}
		if raw, ok := fields["checkout"]; ok {
			var checkout hubSpawnCheckout
			if !decodeNodeCommandStrict(raw, &checkout) || !validHubSpawnCheckout(checkout) {
				return hubOutboundMessage{}, reject
			}
			message.Checkout = &checkout
		}
		if raw, ok := fields["deadline_ms"]; ok {
			if json.Unmarshal(raw, &message.DeadlineMS) != nil || message.DeadlineMS <= 0 {
				return hubOutboundMessage{}, reject
			}
		}
		if raw, ok := fields["expires_ms"]; ok {
			if json.Unmarshal(raw, &message.ExpiresMS) != nil || message.ExpiresMS <= 0 {
				return hubOutboundMessage{}, reject
			}
		}
		if raw, ok := fields["start_by_ms"]; ok {
			if json.Unmarshal(raw, &message.StartByMS) != nil || message.StartByMS <= 0 {
				return hubOutboundMessage{}, reject
			}
		}
		if raw, ok := fields["operator_authorized"]; ok {
			if json.Unmarshal(raw, &message.OperatorAuthorized) != nil || !message.OperatorAuthorized {
				return hubOutboundMessage{}, reject
			}
		}
		if raw, ok := fields["successor_eligible"]; ok {
			if (string(raw) != "true" && string(raw) != "false") || json.Unmarshal(raw, &message.SuccessorEligible) != nil {
				return hubOutboundMessage{}, reject
			}
		}
		message.BriefInline = brief.Inline
		message.BriefDoc = brief.Doc
		if !validHubSpawnRequestForMode(hubSpawnRequest{RequestID: message.RequestID, Machine: "machine-a", CWDKey: message.CWDKey, Brief: brief, Checkout: message.Checkout, Args: message.Args, WaitSeconds: message.WaitSeconds, DeadlineMS: message.DeadlineMS}, message.OperatorAuthorized) {
			if detail := spawnargs.Refusal(message.Args, message.OperatorAuthorized); detail != "" {
				reject.Class, reject.Detail = hubUnparsedArgumentPattern, detail
			}
			return hubOutboundMessage{}, reject
		}
	case "node.command":
		// Arguments are validated per op when the command runs, so a bad one
		// still answers invalid_args instead of leaving the hub to time out.
		if len(fields) != 4 || json.Unmarshal(fields["request_id"], &message.RequestID) != nil || !validHubRequestID(message.RequestID) || json.Unmarshal(fields["op"], &message.CommandOp) != nil || !knownNodeCommandOp(message.CommandOp) || len(fields["args"]) == 0 {
			return hubOutboundMessage{}, reject
		}
		message.CommandArgs = append(json.RawMessage(nil), fields["args"]...)
	default:
		return hubOutboundMessage{}, hubOutboundRejection{Class: hubUnparsedUnknownType, Type: message.Type}
	}
	return message, hubOutboundRejection{}
}

func validRelayInjectedText(kind, text string) bool {
	// The hub's normal lane ingress remains bounded by validLaneRelayText;
	// this receiving-side directive also admits the B3 single-item exception.
	return validRelayFinalText(text)
}

// parseHubFailoverEmittedAt accepts only the canonical RFC3339 UTC rendering
// produced by the hub. Its value is audit metadata, never a wake eligibility
// input.
func parseHubFailoverEmittedAt(value string, destination *time.Time) bool {
	if destination == nil || !strings.HasSuffix(value, "Z") {
		return false
	}
	parsed, err := time.Parse(time.RFC3339Nano, value)
	if err != nil || parsed.IsZero() || parsed.Format(time.RFC3339Nano) != value {
		return false
	}
	*destination = parsed.UTC()
	return true
}

func (client *HubClient) handleHubFailover(ctx context.Context, message hubOutboundMessage) {
	if client.failoverWakeOn == "" || message.Machine != client.failoverWakeOn || !validHubFailoverPhase(message.Phase) {
		return
	}
	client.failoverWakeMu.Lock()
	if message.Phase == hubFailoverPhaseUp {
		client.failoverWakeArmed = true
		client.failoverWakeMu.Unlock()
		return
	}
	if !client.failoverWakeArmed {
		client.failoverWakeMu.Unlock()
		return
	}
	client.failoverWakeArmed = false
	mac := append(net.HardwareAddr(nil), client.failoverWakeMAC...)
	destination := client.failoverWakeDest
	client.failoverWakeMu.Unlock()
	if err := sendHubFailoverWakePacket(ctx, destination, mac); err != nil {
		client.warn("failover wake unavailable")
	}
}

func (peer *hubClientConnection) write(ctx context.Context, value any) error {
	// Admission honors ctx, so a caller with a deadline never waits behind
	// another writer past it.
	if err := peer.writeMu.lockContext(ctx); err != nil {
		return err
	}
	defer peer.writeMu.Unlock()
	writeContext, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	return wsjson.Write(writeContext, peer.connection, value)
}

// relayPersistedKinds bounds the hub-originated acknowledgement to the
// relay record kinds. It is a closed set, not a passthrough.
var relayPersistedKinds = map[string]bool{"job.completed": true, "job.escalate": true, "job.joined": true, "job.lost": true, "job.revoked": true, "lane.event": true}

// ledgerFinalLost reports whether the durable event file a job.lost names
// records a final loss. The file is read the same way the scan reads it, so an
// immediate emit and the scan agree on finality (hk 5351).
func ledgerFinalLost(inboxRoot string, job hubScannedRelayEvent) bool {
	if job.Kind != "job.lost" || inboxRoot == "" || !hubJobIDPattern.MatchString(job.JobID) || job.EventID == "" || filepath.Base(job.EventID) != job.EventID {
		return false
	}
	contents, err := os.ReadFile(filepath.Join(inboxRoot, "jobs", job.JobID, "events", job.EventID))
	if err != nil {
		return false
	}
	var event struct {
		Payload struct {
			Final bool `json:"final"`
		} `json:"payload"`
	}
	return json.Unmarshal(contents, &event) == nil && event.Payload.Final
}

// markFeaturesReady releases the batches waiting on this connection's hub.features.
func (peer *hubClientConnection) markFeaturesReady() {
	if peer.featuresReady != nil {
		peer.featuresOnce.Do(func() { close(peer.featuresReady) })
	}
}
