package panewire

import (
	"context"
	"crypto/subtle"
	_ "embed"
	"encoding/json"
	"errors"
	"html/template"
	"io"
	"log/slog"
	"maps"
	"net"
	"net/http"
	"os"
	"regexp"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
	"github.com/getsentry/sentry-go"
	"github.com/mgh3326/panewire/internal/configkeys"
	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/sentrybound"
)

const (
	hubOperatorMachineID   = "operator"
	hubMachineIDHeader     = "X-Panewire-Machine-ID"
	hubAuthorizationHeader = "Authorization"
	hubMaxMessageBytes     = 32 << 10
	hubUIEventLimit        = 20
	hubVersion             = "panewire-r13"
	// nodeLoopHKTimeout bounds each message's synchronous handoffkeep work so
	// the websocket loop resumes and can process later node messages.
	nodeLoopHKTimeout = 5 * time.Second
	// hubOwnerForbiddenBackoff spaces owner writes that hk refuses with
	// job_host_forbidden for one grant, so heartbeats do not repeat them.
	hubOwnerForbiddenBackoff = 30 * time.Minute
)

var hubVersionPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// defaultHubConsultTimeout bounds one consult from request to answer.
const defaultHubConsultTimeout = 2 * time.Hour

const defaultLaunchFaultLane = "panewire-design"

// HubServerConfig contains only local, already-loaded static credentials. The
// operator credential is the HUB_TOKEN_operator entry; agent credentials use
// their own stable machine ID entries.
type HubServerConfig struct {
	// CLI defaults to the embedded receiving-lane policy and a durable hub DB.
	DeliveryPolicyPath string
	InboxStorePath     string
	// InboxDatabaseURL, when set, puts the inbox on MySQL instead of
	// InboxStorePath. It is a credential: never log it.
	InboxDatabaseURL string
	Tokens           map[string]string
	// Scopes holds the raw HUB_SCOPES_<client> lines: a client listed here is
	// a service (docs/hub-scopes.md), not a node. AuthPath, when set, names
	// the auth file the hub hot-reloads both maps from.
	Scopes   map[string]string
	AuthPath string
	// ControlPlaneLanesPath names the operator-owned JSON file listing the
	// authority lane bundle, hot-reloaded like the placement policy. It is the
	// production path: which lanes carry authority is deployment configuration,
	// never source. An empty path leaves direct lane writes unprotected, which
	// is what every installation that has not opted in still gets.
	ControlPlaneLanesPath string
	// ControlPlaneLanes injects the same set in process. It is a test seam and
	// a ControlPlaneLanesPath, when set, takes precedence over it.
	ControlPlaneLanes []string
	// AlertNodes is the optional watched-node allowlist. A nil map preserves
	// the original behavior and watches every authenticated node. A non-nil
	// map watches only its entries; all other authenticated nodes remain in
	// presence views but never enter the alert state machine.
	AlertNodes        map[string]struct{}
	Now               func() time.Time
	StaleAfter        time.Duration
	KeepaliveInterval time.Duration
	GracePeriod       time.Duration
	// OrphanGrace is the continuous disconnected period before jobs reported by
	// that node are marked orphaned. A zero value deliberately follows the
	// established presence grace rather than creating a second surprise timer.
	OrphanGrace time.Duration
	// UnworkedLandingGrace is how long after a spawn's deadline an idle pane
	// whose brief never landed may sit before a new submission closes it and
	// takes the task reservation (docs/hub-spawn-operations.md). Zero is
	// defaultUnworkedLandingGrace.
	UnworkedLandingGrace time.Duration
	// SpawnStartBy is how long a grant-required spawn frame may wait for its
	// start grant; SpawnStartByMargin is how long after that the hub fences an
	// ungranted attempt (hub_spawn_grant.go). Zero is the default.
	SpawnStartBy       time.Duration
	SpawnStartByMargin time.Duration
	// SpawnGrantDrain stops new grant-required bindings and new quota
	// hand-offs, to drain *_grant rows before a hub rollback
	// (docs/hub-spawn-operations.md, "Rolling the hub back past this change").
	SpawnGrantDrain bool
	// SpawnRollbackDrain freezes every spawn producer (client submissions,
	// quota hand-offs, consult spawns) while the coordinator keeps settling
	// the queue, before a rollback past parking (hk 4661,
	// docs/hub-spawn-operations.md#rolling-back-past-parking).
	SpawnRollbackDrain bool
	// SupersedeClose lets a landed implementer successor that named its parent
	// with --parent-job close that parent's pane through a durable pool
	// action (hk 5140, hk 5195). The hub command line defaults it on; a
	// config built in code leaves it off unless it asks.
	SupersedeClose bool
	Logger         *slog.Logger
	// PlacementPolicyPath is an optional operator-owned JSON policy. Placement
	// never changes pressure thresholds or dispatches work.
	PlacementPolicyPath string
	PrometheusURL       string
	PrometheusClient    *http.Client
	PrometheusBearer    string
	PrometheusBasicUser string
	PrometheusBasicPass string
	// UIAllowCFOnly deliberately requires an explicit operator opt-in before
	// serving the browser UI. Read-only UI requests must then originate on
	// loopback or carry a verified Cloudflare Access assertion.
	UIAllowCFOnly bool
	// CFAccessTeam and CFAccessAUD enable verification of the signed
	// Cf-Access-Jwt-Assertion header Cloudflare Access adds to requests that
	// cleared an Access application. Both must be set together; the browser
	// write surfaces require a verified assertion or an operator token.
	// CFAccessCertsURL overrides the derived team certs endpoint and
	// CFAccessHTTPClient overrides the fetch client; both exist for tests.
	CFAccessTeam       string
	CFAccessAUD        string
	CFAccessCertsURL   string
	CFAccessHTTPClient *http.Client
	// ReportRelayPath is an operator-owned route file. It is never sent to nodes.
	ReportRelayPath string
	// LanesNodeRowCap bounds how many lane rows one node credential may own —
	// routes whose machine equals the node's machine id. Zero selects
	// defaultLanesNodeRowCap; a negative value is rejected.
	LanesNodeRowCap int
	// PRStatusHost is the one machine that hosts mergewake and so the only
	// machine a pr.status node command may name. Empty selects
	// defaultPRStatusHost; a value that is not a machine id is rejected.
	PRStatusHost string
	// RelayAckTimeout bounds the time an injected relay may remain silent.
	RelayAckTimeout time.Duration
	// ConsultTimeout bounds one consult from request to answer. Zero is two
	// hours (docs/consult-on-request.md).
	ConsultTimeout time.Duration
	// AcceptingOverridesPath optionally makes operator acceptance choices durable.
	AcceptingOverridesPath string
	// BatterySpawnPath optionally makes the operator's battery spawn switches
	// durable (battery_spawn.go). Empty holds them in memory only.
	BatterySpawnPath string
	// PaneSweepInterval is how often the hub asks each node to close the panes of
	// jobs that ended at least PaneSweepAge ago (docs/pane-sweep.md). Zero keeps the
	// sweep off, so a config built without it never ticks.
	PaneSweepInterval time.Duration
	// PaneSweepAge is how long a job must have ended before its pane is closed.
	PaneSweepAge time.Duration
	// FleetStatusInterval is how often the hub writes the fleet status
	// snapshot to hk (docs/fleet-status.md). Zero keeps it off, so a config
	// built for a test never writes; a negative value is invalid.
	FleetStatusInterval time.Duration
	// OldRowsInterval is how often the hub looks for a new UTC date to list the
	// old rows that could be cleared (docs/hub-spawn-operations.md, "Old rows").
	// Zero keeps the list off, so a config built for a test never writes.
	OldRowsInterval time.Duration
	// OldRowsClearPath is the setting file that turns the clearing of old rows
	// on; empty keeps it off.
	OldRowsClearPath string
	// FleetStatusPublish replaces the hk document write in tests; nil writes
	// with fleet.PutHKDocument under the hub's hk credential.
	FleetStatusPublish func(context.Context, string) error
	// QuotaHistory turns on the hourly quota history (docs/quota-history.md),
	// which reads and writes hk documents. `hub run` sets it; a config built
	// for a test leaves it off.
	QuotaHistory bool
	// LoopsNoticeLane is the lane the loop-ledger silent-stop notice goes to
	// (docs/loops.md). Empty selects defaultLoopsNoticeLane.
	LoopsNoticeLane string
	// HostDiskNoticeLanes receive one notice per host and UTC date when free
	// space is below the floor (docs/host-disk.md). Nil turns the notice off.
	HostDiskNoticeLanes []string
	// CIRunnerSeatsPath is --ci-runner-seats, the dry-run CI runner seat
	// settings (docs/runner-seats.md). Empty keeps the feature off, as does a
	// refused file.
	CIRunnerSeatsPath string
	// LaunchFaultLane receives one blocked notice per host/reason fault episode.
	// Empty selects defaultLaunchFaultLane.
	LaunchFaultLane string
	// LoopsDocPublish replaces the daily loops-row hk write in tests; nil
	// writes with fleet.PutHKDocument under the hub's hk credential.
	LoopsDocPublish func(context.Context, string, string) error
	// LoopsDocExists reports whether a daily loops-row document already
	// exists; a non-nil error means the read itself failed for any reason
	// other than absence. Nil reads it with the hub's hk credential.
	LoopsDocExists func(context.Context, string) (bool, error)
	// FleetStatusPlans replaces the per-grade plan in tests; nil runs the
	// hub's own fleet App as a read-only dry run.
	FleetStatusPlans func(context.Context) []fleet.StatusPlan
	// handoffkeep is the durable relay-event store. It is package-private so the
	// hub's public configuration keeps no credential-bearing field.
	handoffkeep *handoffkeepRelayClient
}

// HubNode is the deliberately small presence view returned to authenticated
// operators. RemoteMeta records only protocol metadata, never credentials.
type HubNode struct {
	MachineID           string `json:"machine_id"`
	AlertClass          string `json:"alert_class"`
	Accepting           bool   `json:"accepting"`
	AcceptingEffective  bool   `json:"accepting_effective"`
	AcceptingOverride   string `json:"accepting_override"`
	Containment         string `json:"containment,omitempty"`
	ContainmentVerified bool   `json:"containment_verified"`
	// The power fields are the operator's view of the node's power (hk 7278,
	// docs/placement.md "Laptop power"). PowerRefusal is what placement applies.
	Laptop          bool                `json:"laptop"`
	PowerSource     string              `json:"power_source"`
	PowerReportedAt *time.Time          `json:"power_reported_at,omitempty"`
	AllowOnBattery  bool                `json:"allow_on_battery"`
	PowerRefusal    string              `json:"power_refusal"`
	ConnectedSince  time.Time           `json:"connected_since"`
	LastPingMS      int64               `json:"last_ping_ms"`
	LastNote        *HubLastNote        `json:"last_note,omitempty"`
	Load            *HubNodeLoad        `json:"load"`
	Memory          *HubHostMemory      `json:"memory"`
	RemoteMeta      map[string]string   `json:"remote_meta"`
	State           string              `json:"state"`
	SessionSnapshot *HubSessionSnapshot `json:"session_snapshot,omitempty"`
	// Checkouts is each allow-listed git checkout's revision from the last
	// heartbeat (node_checkout_pull.go); nil when the node reported none.
	Checkouts map[string]HubCheckoutRev `json:"checkouts,omitempty"`
	// Artifacts maps each declared artifact to its last reported installed head.
	Artifacts       map[string]string `json:"artifacts,omitempty"`
	ArtifactReports []artifactReport  `json:"artifact_reports,omitempty"`
}

// HubNodeLoad is the CPU-only console projection of a heartbeat host_load.
// It deliberately excludes burst-only swap and worker-process measurements.
// Every field is present when Load is non-nil; a nil value is an unavailable
// measurement rather than a fabricated zero.
type HubNodeLoad struct {
	Load1  *float64 `json:"load1"`
	Load5  *float64 `json:"load5"`
	Load15 *float64 `json:"load15"`
	NCPU   *int     `json:"ncpu"`
}

// HubLastNote is the most recent display-only note received from a node. It
// is intentionally in-memory only and has no relationship to alert state.
type HubLastNote struct {
	Text       string    `json:"text"`
	ReceivedAt time.Time `json:"received_at"`
}

type hubNodeRecord struct {
	artifactReports []artifactReport
	// appliedPending belongs to this registration and is guarded by HubServer.mu.
	// It is set from a capable hello until the applied report is settled, and
	// again while a report that arrived without one is being settled: a replay
	// walk skips the rows of a node whose appliedPending is set.
	appliedPending bool
	// appliedSettling is true from the moment a report claims this
	// registration until its rows are closed. It keeps expireAppliedReport
	// from releasing the registration mid-settlement.
	appliedSettling bool
	// appliedExpired is set by expireAppliedReport when it released the
	// registration. A report that arrives afterwards is refused (hk 4981): the
	// replay has already been told to re-offer those rows, and the next
	// registration's report closes what the node still lists.
	appliedExpired    bool
	appliedTimer      *time.Timer
	machineID         string
	accepting         bool
	capabilities      map[string]bool
	connectedSince    time.Time
	connectedEnd      time.Time
	lastPing          time.Time
	lastKeepaliveSent time.Time
	stateSince        time.Time
	remoteMeta        map[string]string
	state             string
	// lastHeartbeat is the last authenticated liveness proof: the hello that
	// created the session and each successfully decoded heartbeat event. Wake
	// confirmation keys on it, not on the looser "any message touched" state.
	lastHeartbeat time.Time
	agent         *hubAgent
	activeJobs    map[string]HubActiveJob
	// activeReported is true once a heartbeat has carried activeJobs since the
	// hello that created this record; the hello empties activeJobs until then.
	activeReported bool
	hostLoad       *HubHostLoad
	hostMemory     *HubHostMemory
	// hostActivity is the last heartbeat's user-input report, nil when the node
	// sent none (host_activity.go). It is recorded only.
	hostActivity *HubHostActivity
	// hostDisk is this session's latest reported free space, nil until the node
	// reports one (host_disk.go).
	hostDisk *HubHostDisk
	// hostDiskAt is when hostDisk arrived: a heartbeat without the field
	// keeps the reading, so its age is not the heartbeat's.
	hostDiskAt time.Time
	// checkouts is the last heartbeat's checkout revisions (node_checkout_pull.go).
	checkouts       map[string]HubCheckoutRev
	sessionSnapshot *hubSessionSnapshotRecord
	// powerSource and powerAt are the last power report (host_signals.go).
	powerSource string
	powerAt     time.Time
	// capabilityProbes is the node's latest probe reports by capability
	// (capability_probe_hub.go).
	capabilityProbes map[string]hubProbeReport
	// readiness is the last readiness report (hub_readiness.go); nil until
	// the node sends one, which publishes readiness_unknown.
	readiness   *fleet.Readiness
	readinessAt time.Time
}

type hubAgent struct {
	conn     *websocket.Conn
	lifetime context.Context // cancelled when this connection's handler exits
	// credential is the node token the websocket opened with; an auth reload
	// that no longer maps the machine to it closes the socket.
	credential string
	// machineID is the node this socket authenticated as. It is the sender
	// the lane inbox records for a lane.event the node relays.
	machineID   string
	writeMu     hubWriteMutex
	transient   bool
	failovers   chan hubFailoverEvent
	revocations chan hubJobRevokedEvent
	assignments chan hubJobAssignedEvent
	// featuresSent stops hub.features after the first (queueFeatures).
	featuresSent atomic.Bool
	// relayNotifyType is set from the connection's hello when the node decodes
	// notify_type on a relay.inject (queueRelay).
	relayNotifyType atomic.Bool
	relays          chan hubRelayInjectEvent
	persisted       chan hubRelayPersistedEvent
	idleRoutes      chan hubIdleWakeRouteEvent
}

// HubActiveJob is deliberately metadata-only. It is copied from a node's
// local jobs/*/events files, never from a brief or pane transcript.
type HubActiveJob struct {
	JobID          string `json:"job_id"`
	AgentLabel     string `json:"agent_label"`
	LastEventSeq   uint64 `json:"last_event_seq"`
	Epoch          uint64 `json:"epoch"`
	OwnerLane      string `json:"owner_lane,omitempty"`
	Label          string `json:"label,omitempty"`
	Host           string `json:"host,omitempty"`
	ReportPath     string `json:"report_path,omitempty"`
	ReportLastLine string `json:"report_last_line,omitempty"`
	Pane           string `json:"pane,omitempty"`
	Tier           string `json:"tier,omitempty"`
	Role           string `json:"role,omitempty"`
	// Profile is the profile (a catalog profile or a seat name) the job was
	// placed on, read from its own job.spawned receipt. A node's heartbeat
	// carries it so a direct `panewire spawn` counts toward the pool cap the
	// hub applies to its own spawns (hk 3399).
	Profile       string `json:"profile,omitempty"`
	StartedAt     string `json:"started_at,omitempty"`
	LastEventKind string `json:"last_event_kind,omitempty"`
	LastEventAt   string `json:"last_event_at,omitempty"`
}

type hubJobRecord struct {
	HubActiveJob
	Node      string
	LastSeen  time.Time
	Orphaned  bool
	Completed bool
	// LostSettled is set with Completed when the node's final job.lost ended
	// the job (its hk record is lost). Role admission reads it (hk 5351).
	LostSettled bool
	// EndInferred marks a Completed the hub inferred from a heartbeat that no
	// longer lists an orphaned job: nothing ended the owner assignment, so a
	// final job.lost still has the job to end (hk 9243).
	EndInferred bool
	// PaneGone is set once a reap, close, pane.close the hub issued or lost pane
	// recorded the job's pane gone. Completion alone never sets it. In memory
	// only (relay_route_pane.go).
	PaneGone       bool
	PaneGoneAt     time.Time
	PaneGoneReason string
	Reassigning    bool
	FencedNodes    map[string]uint64
	Reassignments  []hubJobReassignment
}

// hubJobReassignment is retained in-memory as an audit trail for every
// predecessor that must remain fenced across later redispatches.
type hubJobReassignment struct {
	From  string
	To    string
	Epoch uint64
	At    time.Time
}

type hubJobEventPayload struct {
	Late          bool   `json:"late,omitempty"`
	DeliveryClass string `json:"delivery_class,omitempty"`
	NotifyType    string `json:"notify_type,omitempty"`
	// Priority is an order's declared urgency (orderPriorities). Empty is an
	// unmarked order, which interrupts. Only a lane.event typed order carries it.
	Priority string `json:"priority,omitempty"`
	Cause    string `json:"cause,omitempty"`
	// Notice names the job an info lane.event is about (hk 5454). The job's
	// --owner-notify mode decides it in receiveInbox. Absent for every other event.
	Notice *ownerInfoNotice `json:"notice,omitempty"`
	// ResultID is the producer event id of the READY a job.completed concludes
	// (result_identity.go). It is never part of a dedupe key or a relay row.
	ResultID string `json:"result_id,omitempty"`
	// MergedCompletions is set only on a stored READY inbox item: one entry for
	// each completion folded into it (laneevent.MergedCompletionKey). The wire
	// decoders refuse or ignore the name, so only the hub writes it.
	MergedCompletions []string `json:"merged_completions,omitempty"`
	// SourceLane is written by the hub at receipt and is never trusted from a producer.
	SourceLane string `json:"source_lane,omitempty"`
	// RoutedLane records a hub rewrite from a job id to its registered lane.
	// OwnerLane remains the producer's original destination.
	RoutedLane string `json:"routed_lane,omitempty"`
	NoRoute    bool   `json:"-"`
	noDigest   bool
	// inboxID is the lane inbox row that holds this lane.event whole, set by
	// receiveInbox. The typed head points at it (laneEventRelayText).
	inboxID int64
	// quotaRefusalJob identifies a hub-owned quota decision that needs
	// a durable lane inbox receipt.
	quotaRefusalJob string
	// lane.event uses these relay-only fields. It deliberately never enters
	// the hub's job registration paths despite sharing the delivery envelope.
	EventID        string    `json:"event_id,omitempty"`
	Text           string    `json:"text,omitempty"`
	DeliverPolicy  string    `json:"deliver,omitempty"`
	Truncated      bool      `json:"truncated,omitempty"`
	JobID          string    `json:"job_id"`
	Node           string    `json:"node,omitempty"`
	From           string    `json:"from,omitempty"`
	To             string    `json:"to,omitempty"`
	Epoch          uint64    `json:"epoch"`
	AgentLabel     string    `json:"agent_label,omitempty"`
	LastSeen       time.Time `json:"last_seen,omitempty"`
	ResumeHint     string    `json:"resume_hint,omitempty"`
	OwnerLane      string    `json:"owner_lane,omitempty"`
	Label          string    `json:"label,omitempty"`
	Host           string    `json:"host,omitempty"`
	ReportPath     string    `json:"report_path,omitempty"`
	ReportLastLine string    `json:"report_last_line,omitempty"`
	Reason         string    `json:"reason,omitempty"`
	// Final is a job.lost whose hk record the node wrote lost (a node that
	// predates the field sends none, so the job is never settled by it).
	Final bool `json:"final,omitempty"`

	Question string `json:"question,omitempty"`
	PR       string `json:"pr,omitempty"`
	Head     string `json:"head,omitempty"`
	PaneID   string `json:"pane_id,omitempty"`
	// Replay marks a record a node had already sent before it restarted.
	Replay bool `json:"replay,omitempty"`
	// sinkOnly is set by hub-originated operator notices: relayLaneEvent
	// refuses them unless the lane resolves to a sink route.
	sinkOnly bool
	// operatorIngress marks an event the operator posted through the R24
	// HTTP ingress; the inbox-only rule leaves an immediate or untyped one as
	// before, and files a typed one that asks for neither (inboxOnlyExempt, hk 6338).
	operatorIngress bool
}

type relayAckPayload struct {
	JobID           string `json:"job_id"`
	Pane            string `json:"pane"`
	Reason          string `json:"reason,omitempty"`
	FinalText       string `json:"final_text,omitempty"`
	Edited          bool   `json:"edited,omitempty"`
	OriginalEventID int64  `json:"original_event_id,omitempty"`
}

type hubRelayInjectEvent struct {
	Type    string `json:"type"`
	Kind    string `json:"kind,omitempty"`
	JobID   string `json:"job_id,omitempty"`
	Pane    string `json:"pane,omitempty"`
	Text    string `json:"text,omitempty"`
	Lane    string `json:"lane,omitempty"`
	EventID int64  `json:"event_id,omitempty"`
	Deliver string `json:"deliver,omitempty"`
	// NotifyType is the relayed lane.event's notify_type. queueRelay removes it
	// for a node that did not announce hubCapabilityRelayNotifyType.
	NotifyType string `json:"notify_type,omitempty"`
	// Delivered, when set, runs once the writer has written the event to the
	// node. It is never sent on the wire (hub_drain_wake.go).
	Delivered func() `json:"-"`
}

type hubJobRevokedEvent struct {
	Type  string `json:"type"`
	JobID string `json:"job_id"`
	Epoch uint64 `json:"epoch"`
}

// hubRelayPersistedEvent tells a node that handoffkeep now owns this record,
// so the node may retire it from its local outbox. It carries the same dedupe
// fields the node keyed the outbox row by.
type hubRelayPersistedEvent struct {
	Type            string `json:"type"`
	JobID           string `json:"job_id"`
	Kind            string `json:"kind"`
	Epoch           uint64 `json:"epoch"`
	ReportPath      string `json:"report_path"`
	Reason          string `json:"reason"`
	EventID         int64  `json:"event_id"`
	Lane            string `json:"lane,omitempty"`
	ProducerEventID string `json:"producer_event_id,omitempty"`
	NoRoute         bool   `json:"no_route,omitempty"`
	RoutedLane      string `json:"routed_lane,omitempty"`
}

// hubJobAssignedEvent is the hub-issued epoch a redispatched owner must use.
// It deliberately carries no work body or execution instruction.
type hubJobAssignedEvent struct {
	Type  string `json:"type"`
	JobID string `json:"job_id"`
	Epoch uint64 `json:"epoch"`
}

type hubEvent struct {
	MachineID string          `json:"machine_id"`
	Kind      string          `json:"kind"`
	Payload   json.RawMessage `json:"payload"`
	Received  time.Time       `json:"received_at"`
}

type hubEventSubscriber struct {
	conn     *websocket.Conn
	ctx      context.Context
	cancel   context.CancelFunc
	messages chan hubSubscriptionMessage
}

// hubUIEvent is a closed, display-only event record. It never retains event
// payloads, so data intended for an authenticated operator websocket cannot
// accidentally become browser-visible.
type hubUIEvent struct {
	Kind      string    `json:"kind"`
	Phase     string    `json:"phase"`
	MachineID string    `json:"machine_id"`
	JobID     string    `json:"job_id,omitempty"`
	At        time.Time `json:"at"`
}

// hubSubscriptionMessage keeps the operator event stream's vocabulary
// explicit. Agent events retain their existing envelope; server-originated
// failover messages have their own fixed four-field shape.
type hubSubscriptionMessage struct {
	event    *hubEvent
	failover *hubFailoverEvent
}

// HubServer relays presence and events. Accepted spawns and lane inbox work
// live in the configured durable store; presence and legacy job fences do not.
type HubServer struct {
	// Set before listeners serve. A failed prior checkpoint leaves it false.
	instanceID     string
	stopNodesValid bool
	stopNodes      []string

	artifactPassMu         sync.Mutex
	artifactTargets        map[string]*hubArtifactTarget
	artifactOrders         map[hubArtifactOrderKey]hubArtifactOrder
	artifactRollouts       map[hubArtifactRolloutKey]*hubArtifactRollout
	artifactRolloutSeen    map[hubArtifactRolloutKey]*hubArtifactRollout // settled heads too
	artifactLatestDelivery map[hubArtifactLaneKey]hubArtifactTold
	artifactParents        map[hubArtifactRolloutKey]map[string]bool
	artifactNotify         func(hubJobEventPayload) bool
	// Rows the artifact pass still has to write, and whether the stored ones
	// have been read (hub_artifact_rollout_store.go).
	artifactChanged     map[hubArtifactRolloutKey]bool
	artifactToldChanged map[hubArtifactLaneKey]bool
	artifactLoaded      bool
	artifactLoadFailed  bool
	artifactEarlyLanes  map[string]time.Time // registered while the stored rows were unread

	// replayMu excludes registration changes and report settlement from replay walks.
	replayMu             sync.RWMutex
	undeliverableMu      sync.Mutex
	inbox                *hubInbox
	dbHealth             *hubDatabaseHealth
	spawnTraceOnce       sync.Once
	spawnSentry          *sentry.Client
	spawnEventBound      sentrybound.Limiter
	spawnCoordinatorOnce sync.Once
	poolActionOnce       sync.Once
	poolStoreWarningOnce sync.Once
	spawnNewApp          func(io.Writer, io.Writer) (*fleet.App, error)
	// spawnNoticeRelayFilter, when set, holds an outbox row unrouted for a pass
	// while it returns true, as a failed relay does. Tests use it to fail one
	// notice's relay; it is nil in production.
	spawnNoticeRelayFilter func(eventID string) bool
	// consultPlan resolves a consult seat and its spawn submission. Nil uses
	// the hub's own fleet App (fleet.App.PlanConsult); tests inject one.
	consultPlan func(context.Context, fleet.ConsultPlanInput) (fleet.ConsultPlan, error)
	// consultTaskBinding reads the job a task is bound to, the repository
	// evidence of a consult whose author job is unknown. Nil uses
	// fleet.TaskBinding; tests inject one.
	consultTaskBinding func(context.Context, string) (string, error)
	// quotaReplacePoll overrides how often a quota-stop replacement looks for
	// its successor's outcome; zero uses quotaReplacePoll.
	quotaReplacePoll time.Duration
	// quotaMarkBackoff overrides the wait between tries to write the stopped
	// job's record; zero uses quotaMarkBackoff.
	quotaMarkBackoff time.Duration
	// quotaRetryBudget bounds one pass over stored quota settlements.
	quotaRetryBudget time.Duration
	// quotaScanBudget overrides how long one reconcile scan keeps starting
	// successors; zero uses quotaScanBudget.
	quotaScanBudget time.Duration
	// quotaVisited is when the reconcile scan last started on each successor job
	// (guarded by mu). It is not stored: a restart starts empty.
	quotaVisited map[string]time.Time
	// quotaLocalTried is when a settlement pass without hk last tried each
	// confirmed row (guarded by mu). It is not stored.
	quotaLocalTried map[quotaSettlementKey]time.Time
	// quotaWait overrides how long a replacement waits for its successor; zero
	// uses quotaReplaceWait.
	quotaWait time.Duration
	// handoverInputs, when set, replaces the hk reads of the quota policy and
	// the task a pool hand-over decides by (tests).
	handoverInputs func(context.Context, string) handoverInputs
	// staleReplaySpawn, when set, replaces the spawn-store read that names a
	// worker job's design owner and task for the stale replay notice (tests).
	staleReplaySpawn func(context.Context, string) (staleReplaySpawn, bool)
	// quotaReplaceBudget overrides the hard bound on one replacement; zero uses
	// quotaReplaceBudget.
	quotaReplaceBudget time.Duration
	spawnKick          chan struct{}
	// spawnWakes are the park reasons an event named since the coordinator's
	// last wake (hub_spawn_park.go); spawnRand draws the back-off spread
	// (nil: math/rand).
	spawnWakeMu sync.Mutex
	spawnWakes  map[string]bool
	spawnRand   func() float64
	// spawnWakeCounts counts each reason's noted events, so a park can tell
	// one raced it; spawnWakeHeld holds the next batch for a timer tick.
	spawnWakeCounts map[string]uint64
	spawnWakeHeld   bool
	spawnWorkers    sync.WaitGroup
	placementKick   chan struct{}
	placementAsync  atomic.Bool
	// placementRecordClient is the App the outbox delivers hk placement
	// records through; built on first use by placementRecordApp.
	placementRecordClient *fleet.App
	placementAppMu        sync.Mutex
	// placementAppFn builds the delivery App in tests; nil uses fleet.New.
	placementAppFn func() (*fleet.App, error)
	// placementDeliveryKey is the delivery JSON the cached client was built
	// for; a snapshot row with different settings gets a fresh App.
	placementDeliveryKey string
	// placementDeferredSaves holds trace saves the store refused; the flush
	// retries the row insert so the spooled record they belong to is picked
	// up instead of orphaned without a pending row. The same list is kept
	// in the inbox's deferred file so a restart does not lose it.
	placementDeferredSaves  []placementDeferredSave
	placementDeferredLoaded bool
	placementDeferredCursor int
	placementTraceBases     map[placementTraceBaseKey]placementDeferredBase
	quotaRefresh            hubQuotaRefreshScheduler
	spawnActions            hubSpawnActions
	spawnAdmissions         hubKeyedLocks
	// commandcodeSeatLocks serializes the busy check and the bind for one
	// commandcode account: the account is shared by every host, so two
	// admissions on it must not both see an empty seat (hk 5124).
	commandcodeSeatLocks hubKeyedLocks
	// accountJobsLookupFails counts the current streak of failed account
	// occupancy lookups: one warn per streak, reset on success (hk 5124).
	accountJobsLookupFails int
	jobFenceLegacy         bool
	ownerTransferDir       string
	ownerWork              hubOwnerWork
	poolActionLocks        hubKeyedLocks
	poolActionMu           sync.Mutex

	// quotaRevoked holds the owner revocations a quota-stop withdrawal resumes from.
	quotaRevokedMu sync.Mutex
	quotaRevoked   map[string]quotaOwnerRevocation

	// poolActionObserved avoids repeating inventory logs while an action is active.
	poolActionObserved sync.Map
	// testAgentHandlerDone, when set by a test, signals after an accepted node
	// websocket handler has finished its cleanup. It is nil in production.
	testAgentHandlerDone func(string)
	placementTraces      hubKeyedLocks
	// placementStalls holds the reason last logged for each attempt whose
	// record is still undelivered (hub_placement_stall.go).
	placementStallMu sync.Mutex
	placementStalls  map[placementTraceBaseKey]string
	// drain is the SIGTERM state (hub_drain.go).
	drain hubDrain
	// spawnOrphanProbed is when the hub last probed each stranded request's
	// node for a labelled pane (hub_spawn_orphan.go); guarded by mu.
	spawnOrphanProbed map[string]time.Time
	// auth is swapped whole on an auth-file reload; read it through
	// currentAuth on authentication paths and auth.Load() elsewhere.
	auth              atomic.Pointer[hubAuthSet]
	authPath          string
	authMu            sync.Mutex
	authObserved      os.FileInfo
	authFailed        os.FileInfo
	authFailedMissing bool
	alertNodes        map[string]struct{}
	now               func() time.Time
	// waitingMu guards the start-condition check's poll time and its
	// once-per-outage read failure log (hub_spawn_start_conditions.go).
	waitingMu         sync.Mutex
	waitingCheckedAt  time.Time
	waitingReadFailed bool
	// spawnTaskFailMu guards the spawn-failure task comment's once-per-streak
	// post failure log and its per-row retry counts (hub_spawn_task_fail.go).
	// The next attempt itself lives on the row's task_fail_notice_outbox
	// entry (retry_ms), so the sweep's due filter and restarts both respect it.
	// spawnTaskFailBackoffBase is the first retry delay for a row hk did not
	// take; zero is the default. It doubles per consecutive failure to a
	// 10-minute cap.
	spawnTaskFailMu          sync.Mutex
	spawnTaskFailWarned      bool
	spawnTaskFailBackoffBase time.Duration
	spawnTaskFailFails       map[string]int
	// parkNoticeMu guards the parked-request owner notice's poll time and its
	// candidate cursor (hub_spawn_park_notice.go).
	parkNoticeMu         sync.Mutex
	parkNoticeCheckedAt  time.Time
	parkNoticeCursor     spawnParkNoticeCursor
	parkDeskNoticeCursor spawnParkNoticeCursor
	// fleetEvents writes a fleet event. Tests substitute a recorder; production
	// leaves it nil and events go to the state directory (emitFleet).
	fleetEvents func(time.Time, fleetEvent) bool
	// heldLoop counts held role reservations per role key; heldLoopMu guards it
	// separately from mu because a Sentry send must not run under the hub lock.
	heldLoopMu        sync.Mutex
	ladderMu          sync.Mutex
	ladderPlan        func(context.Context, fleet.Submission) error
	ladderPRTransport http.RoundTripper
	// Barriers around the ladder's first close and its bound settlement (hk
	// 7934, 7982): a test runs a reassignment while capture is done, moves the
	// clock past a cutoff, or changes the holder or the task at the fence
	// reply, after the lost mark, before the final task check and inside the
	// release transaction. The two commit hooks return an error to simulate a
	// crash: ladderInCommit before the release or the owed mutation is
	// durable (the transaction rolls back), ladderAfterCommit after the
	// release or the activation is durable and before its event is relayed.
	// ladderInBind runs inside an owed binding's transaction, just before its
	// cutoff sample.
	ladderBeforeBind      func()
	ladderInBind          func()
	ladderAfterCapture    func()
	ladderAfterBind       func()
	ladderBeforeSend      func()
	ladderBeforeFence     func()
	ladderAfterVerdict    func()
	ladderAfterMarkLost   func()
	ladderBeforeTaskCheck func()
	ladderInCommit        func() error
	ladderAfterCommit     func() error
	heldLoop              map[string]*spawnHeldLoop
	heldLoopOrder         lruIndex[string]
	consultTimeout        time.Duration
	staleAfter            time.Duration
	keepaliveInterval     time.Duration
	gracePeriod           time.Duration
	orphanGrace           time.Duration
	alertObservations     int
	logger                *slog.Logger
	// logFile is the optional --log-file sink; the hub owns it once the CLI
	// constructor succeeds and Close releases it.
	logFile *os.File

	mu                             sync.Mutex
	nodes                          map[string]*hubNodeRecord
	lastNotes                      map[string]*HubLastNote
	subscribers                    map[*hubEventSubscriber]struct{}
	alerts                         map[string]*hubAlertState
	unknownMessages                uint64
	unfencedCompletions            uint64
	startedAt                      time.Time
	uiAllowCFOnly                  bool
	cfAccess                       *hubCFAccessVerifier
	uiEvents                       []hubUIEvent
	jobs                           map[string]*hubJobRecord
	pendingRevocations             map[string]map[string]hubJobRevokedEvent
	placementPolicyPath            string
	placementPolicy                PlacementPolicy
	placementPolicyModTime         time.Time
	placementPolicyObservedModTime time.Time
	placementPolicyLoaded          bool
	placementPolicyStatus          string
	placementPolicyLastFailure     string
	routeHits                      hubRouteHits
	prometheusURL                  string
	prometheusClient               *http.Client
	prometheusBearer               string
	prometheusBasicUser            string
	prometheusBasicPass            string
	placementCache                 placementCache
	poolCooling                    map[string]time.Time
	poolSweep                      poolSweepState
	// accountCreditMarks holds the provider credit rejections read on one
	// account (hk 5138). accountCreditLoadMu guards the one-time (retrying)
	// load from the hub store, accountCreditLoaded marks a successful read,
	// and accountCreditRead is a test seam for that read.
	accountCreditMarks      map[string]accountCreditMark
	accountCreditLoadMu     sync.Mutex
	accountCreditLoaded     bool
	accountCreditLoadFailed bool
	accountCreditLoadErr    error
	accountCreditRetryAt    time.Time
	accountCreditLoadRetry  time.Duration
	accountCreditRead       func(context.Context) (map[string]accountCreditMark, error)
	accountCreditDelete     func(context.Context, string, time.Time) error
	// accountCreditPending holds lifted marks whose durable delete failed; it
	// is retried without making the mark active again (hk 5138 review).
	accountCreditPending []accountCreditMark
	relayControl         hubRelayControlState
	// batterySpawn holds the machines whose battery spawn switch is on, and
	// batterySpawnPath is the file they persist to (battery_spawn.go).
	batterySpawn map[string]bool
	// capabilityProbeSeen is the last pass or fail each (machine, capability) was
	// announced with. capabilityProbeOutbox holds the state changes the relay has
	// not durably accepted, and capabilityProbeNoticeMu serializes their delivery
	// (capability_probe_hub.go). capabilityProbeNotify is a test seam for the relay.
	capabilityProbeSeen              map[string]string
	capabilityProbeOutbox            []capabilityProbeFlip
	capabilityProbeNoticeMu          sync.Mutex
	capabilityProbeNotify            func(hubJobEventPayload) bool
	batterySpawnPath                 string
	reportRelayPath                  string
	lanesNodeRowCap                  int
	prStatusHost                     string
	laneLife                         laneLiveness
	laneReleaseGrace                 time.Duration
	laneReleaseInterval              time.Duration
	lanesWriteOps                    lanesWriteOps
	controlPlaneLanesPath            string
	controlPlaneLanes                map[string]struct{}
	controlPlaneLanesModTime         time.Time
	controlPlaneLanesObservedModTime time.Time
	controlPlaneLanesLoaded          bool
	controlPlaneLanesStatus          string
	controlPlaneLanesLastFailure     string

	// paneSweepInterval and paneSweepAge drive runPaneSweep (hub_pane_sweep.go); a
	// zero interval keeps the sweep off.
	paneSweepInterval time.Duration
	paneSweepAge      time.Duration
	// poolTriggerInterval drives runPoolTriggers (hub_pool_triggers.go); a zero
	// interval keeps the retired-pool and credit-exhausted triggers off.
	poolTriggerInterval time.Duration
	// relayDedupe is an active injection claim. lanePersisted keeps the durable
	// row ID while that claim is deliberately released between lane retries.
	relayDedupe        map[string]int64
	relayHeld          map[int64]hubRelayHeldProjection
	lanePersisted      map[string]int64
	lanePersistedOrder lruIndex[string]
	// laneEventSHA remembers the durable payload fingerprint behind each
	// lane.event dedupe key, so a resend under a different body is recorded
	// as a mismatch even on paths that never reach a second POST (#725).
	laneEventSHA         map[string]string
	laneEventSHAOrder    lruIndex[string]
	replayExhausted      map[int64]struct{}
	replayExhaustedOrder lruIndex[int64]

	// staleReplayLookupFails counts the failed owner lookups of each held stale
	// replay row (hk 6994). Guarded by mu.
	staleReplayLookupFails map[int64]int

	// replayRetired remembers durable rows this process already retired, so
	// overlapping replays — the startup replay and one per node hello —
	// cannot announce the same retire twice (#658).
	replayRetired      map[int64]struct{}
	replayRetiredOrder lruIndex[int64]
	// replayUnrouted remembers the undelivered rows a replay walk already found
	// unroutable and announced, so every later walk stays quiet about them
	// (relay_unrouted_replay.go, hk 5307).
	replayUnrouted      map[int64]struct{}
	replayUnroutedOrder lruIndex[int64]
	// quietTimings are the time limits of the design-lane filters
	// (inbox_design_filter.go).
	quietTimings designQuietTimings

	// legacyNotices spaces delivery-unconfirmed notices (hk 3431) on a hub with
	// no inbox store; with one, the store's incidents do (hk 6821).
	legacyNotices               legacyNoticeWindows
	handoffkeep                 *handoffkeepRelayClient
	unpersistedRelayEvents      uint64
	replayExhaustedEvents       uint64
	alreadyDeliveredRelayEvents uint64
	relayPayloadMismatches      uint64
	spawnRecords                map[string]*hubSpawnRecord
	nodeCommands                map[string]*hubNodeCommandPending
	unworkedLandingGrace        time.Duration
	// reviewerEndLogged is the refusal each reviewer job last logged in the
	// posted-result pass, so a job that keeps failing for the same reason logs
	// once, not once a pass (hub_spawn_reviewer_end.go).
	reviewerEndLogged map[string]string
	// reviewerEndSettled holds the reviewer jobs the pass found ended, so it
	// reads each hk record once while the job stays in its window.
	reviewerEndSettled map[string]bool
	// reviewerEndSkip holds the operations (by request id) the pass judged
	// once and never needs to read again while they stay in its window: a spawn
	// that is not a reviewer and a reviewer job found ended (hk 6394).
	// reviewerEndLastRead is what the latest pass read from the store.
	reviewerEndSkip     map[string]bool
	reviewerEndLastRead reviewerEndRead
	spawnStartBy        time.Duration
	spawnStartByMargin  time.Duration
	spawnGrantDrain     bool
	spawnRollbackDrain  bool
	supersedeClose      bool
	// supersedeWarned keeps a retried landing from repeating its warn. In
	// memory only; the durable intent is the supersede_landings row.
	supersedeWarned sync.Map
	// supersedeKick wakes the landing loop (wakeSupersedeLandings).
	supersedeKick    chan struct{}
	nodeCommandWait  time.Duration // fixture seam; zero is hubNodeCommandWait.
	checkoutPullWait time.Duration // fixture seam; zero is hubCheckoutPullWait.
	nodeAgentsWait   time.Duration // fixture seam; zero is hubNodeAgentsWait.

	// laneStallMu is TryLock'd so at most one lane-stall observation runs and
	// is held for the run's whole life: once Close has taken it and set
	// laneStallClosing, no new run can start and any in-flight one is already
	// over. laneStallSweeps lets Close wait out an in-flight run (fixtures
	// too).
	laneStallMu      sync.Mutex
	laneStallClosing bool
	laneStallSweeps  sync.WaitGroup
	// obligations keeps at most one delivery-obligation pass running
	// (delivery_obligation_reconcile.go).
	obligations obligationSweep
	// drainWake is each design lane's drain-wake state (hub_drain_wake.go),
	// owned by the lane-stall sweep goroutine under laneStallMu.
	drainWake map[string]*drainWakeLane
	// wakeLines maps the transport id of each wake line this hub queued to
	// when it was last queued (wake_line_ack.go); guarded by wakeLinesMu.
	wakeLinesMu sync.Mutex
	wakeLines   map[string]time.Time
	// drainWakeDelivered carries the writer's confirmation of a drain line back
	// to the sweep goroutine. Created by the first sweep.
	drainWakeDelivered chan drainWakeDelivery
	// laneHeldCountProbe is a test hook laneHeldCountLocked fires once per
	// scan, so a test can tell the count ran only on an activating
	// observation.
	laneHeldCountProbe func()
	// maintenanceCtx is the RunMaintenance context each lane-stall run
	// derives its budget from, so SIGTERM shortens an in-flight observation.
	// It stays nil when only tests drive Sweep, which then falls back to
	// context.Background. Guarded by mu.
	maintenanceCtx context.Context
	// closeCtx is cancelled by Close before it waits out an in-flight inbox
	// flush, so a flush parked inside its handoffkeep write sees it between
	// batches — the wait is then bounded by the cancellation, not by
	// handoffkeepTimeout. Only the inbox digest path consumes it; every
	// other relay keeps context.Background(). The pair is assigned once in
	// NewHubServer, so the flush goroutine reads it without a lock.
	closeCtx    context.Context
	closeCancel context.CancelFunc
	// fleetState is the latest-value store behind /v1/state; fleetLoadMu
	// keeps at most one load publication in flight (docs/fleet-state.md).
	fleetState     *fleetStateStore
	fleetStateOnce sync.Once
	// loops is the hub loop ledger (hk 5116, docs/loops.md): one row per hub
	// mechanism. Guarded by loopsMu, never by mu. loopsLane, loopsDocPublish
	// and loopsDocExists are the --loops-notice-lane value and the hk test
	// seams.
	loopsMu         sync.Mutex
	loops           *loopLedgerState
	loopsLane       string
	loopsDocPublish func(context.Context, string, string) error
	loopsDocExists  func(context.Context, string) (bool, error)
	// hostDisk is the host disk record and its owed notices (hk 10915,
	// host_disk_ledger.go), under its own lock. hostDiskLanes are the
	// --host-disk-notice-lanes; hostDiskDocRead is the hk read test seam.
	hostDisk        hostDiskState
	hostDiskLanes   []string
	hostDiskDocRead func(context.Context, string) (string, bool, error)
	// oldRows is the daily old-rows list (hub_old_rows.go).
	oldRows hubOldRows
	// runnerSeats is the CI runner seat decision (hk 10942,
	// runner_seats_record.go), nil when off. runnerSeatDocRead is the hk read
	// test seam.
	runnerSeats       *runnerSeatState
	runnerSeatDocRead func(context.Context, string) (string, bool, error)
	// fleetStatusInterval is how often the fleet status snapshot is written;
	// zero disables it. fleetStatusPublish and fleetStatusPlanFn are the
	// test seams for the hk write and the per-grade plan (fleet_status.go).
	fleetStatusInterval time.Duration
	fleetStatusPublish  func(context.Context, string) error
	fleetStatusPlanFn   func(context.Context) []fleet.StatusPlan
	// quotaHistory is owned by the quota history loop alone
	// (quota_history.go). quotaHistoryRead replaces the hk document read in
	// tests.
	quotaHistoryOn   bool
	quotaHistory     quotaHistoryState
	quotaHistoryRead func(context.Context, string) (string, bool, error)
	// launchBackoffs counts consecutive launch failures per (machine, kind),
	// guarded by mu (hub_readiness.go).
	launchBackoffs  map[launchKey]*launchBackoff
	launchFaultLane string
	// placementCounts are the jobs decided onto a host and not yet claimed by
	// it, guarded by mu (placement_count.go).
	placementCounts map[string]placementCount
	// placementGate admits one spawn decision at a time (placement_count.go).
	placementGate decisionGate
	// oneTimeActions are the first-run needs already told to the operator, kept
	// durable in the hub store, and guarded by oneTimeMu
	// (hub_one_time_action.go, hub_one_time_action_store.go).
	oneTimeMu      sync.Mutex
	oneTimeActions map[oneTimeActionKey]oneTimeActionState
	// loginNeeds is each machine's standing login_missing kinds (sorted), kept
	// in memory by refreshLoginNeedsLocked and read by the readiness publish. It
	// has its own lock, never held across storage I/O, and publishes hold it so
	// an older snapshot cannot be published after a newer one (hub_readiness.go).
	loginNeedMu sync.Mutex
	loginNeeds  map[string][]string
	// oneTimeDSN is the panewire Sentry DSN the ACTION NEEDED events go to; ""
	// when reporting is not configured. oneTimeNotify, when set, replaces the
	// Sentry send (tests only). oneTimeQueue feeds the one notice worker that
	// owns those sends (hub_one_time_notice.go).
	oneTimeDSN    string
	oneTimeNotify oneTimeNotifier
	oneTimeQueue  oneTimeNotices
	// oneTimeWaitQueue feeds the wait worker that owns every handoffkeep write for
	// a told need (hub_one_time_wait.go); it stops after the notice worker.
	oneTimeWaitQueue oneTimeWaitQueue
	fleetLoadMu      sync.Mutex
	fleetLoadAt      time.Time // guarded by fleetLoadMu
	// closeMu serializes Close so concurrent callers cannot race the logFile
	// handoff; closed makes every call after the first return nil at once.
	closeMu    sync.Mutex
	closed     bool
	stallBeats map[string]*hubStallBeatState
}

// hubStallBeatState is the hub's half of the detector no-data contract. It
// records the last advancing beat and when the hub saw it advance, so a
// frozen beat_ms and a vanished field are both observable problems.
type hubStallBeatState struct {
	seen          bool
	lastBeatMS    int64
	lastAdvance   time.Time
	intervalMS    int64
	degradedSince time.Time
}

// NewHubServer validates a complete static-token configuration. Tokens remain
// private to the server and are never included in errors or logs.
func NewHubServer(config HubServerConfig) (*HubServer, error) {
	if len(config.Tokens) == 0 {
		return nil, errors.New("hub token configuration is required")
	}
	tokens := make(map[string]string, len(config.Tokens))
	for machineID, token := range config.Tokens {
		if !machineIDPattern.MatchString(machineID) || !validHubToken(token) {
			return nil, errors.New("hub token configuration is invalid")
		}
		tokens[machineID] = token
	}
	if !validHubToken(tokens[hubOperatorMachineID]) {
		return nil, errors.New("hub operator token is required")
	}
	if config.LaunchFaultLane == "" {
		config.LaunchFaultLane = defaultLaunchFaultLane
	}
	if !LaneNamePattern.MatchString(config.LaunchFaultLane) {
		return nil, errors.New("hub launch fault lane is invalid")
	}
	authSet, err := newHubAuthSet(tokens, config.Scopes)
	if err != nil {
		return nil, errors.New("hub token configuration is invalid")
	}
	var alertNodes map[string]struct{}
	if config.AlertNodes != nil {
		alertNodes = make(map[string]struct{}, len(config.AlertNodes))
		for machineID := range config.AlertNodes {
			if machineID == hubOperatorMachineID || !machineIDPattern.MatchString(machineID) {
				return nil, errors.New("hub alert node configuration is invalid")
			}
			if _, exists := authSet.tokens[machineID]; !exists {
				return nil, errors.New("hub alert node configuration is invalid")
			}
			alertNodes[machineID] = struct{}{}
		}
	}
	if config.Now == nil {
		config.Now = time.Now
	}
	if config.Logger == nil {
		config.Logger = slog.Default()
	}
	if config.StaleAfter <= 0 {
		config.StaleAfter = 30 * time.Second
	}
	if config.KeepaliveInterval <= 0 {
		config.KeepaliveInterval = 10 * time.Second
	}
	if config.ConsultTimeout <= 0 {
		config.ConsultTimeout = defaultHubConsultTimeout
	}
	if config.GracePeriod <= 0 {
		config.GracePeriod = defaultHubGracePeriod
	}
	if config.SpawnStartBy <= 0 {
		config.SpawnStartBy = defaultSpawnStartBy
	}
	if config.SpawnStartByMargin <= 0 {
		config.SpawnStartByMargin = defaultSpawnStartByMargin
	}
	if config.UnworkedLandingGrace <= 0 {
		config.UnworkedLandingGrace = defaultUnworkedLandingGrace
	}
	if config.OrphanGrace <= 0 {
		config.OrphanGrace = config.GracePeriod
	}
	placementPolicy := DefaultPlacementPolicy()
	var placementPolicyModTime time.Time
	var placementPolicyObservedModTime time.Time
	placementPolicyLoaded := true
	placementPolicyStatus := "default"
	placementPolicyLastFailure := ""
	if config.PlacementPolicyPath != "" {
		policy, modTime, err := LoadPlacementPolicy(config.PlacementPolicyPath)
		if err != nil {
			return nil, errors.New("hub placement policy is invalid")
		} else {
			configkeys.Warn(config.Logger, config.PlacementPolicyPath, policy.ignoredKeys)
			placementPolicy, placementPolicyModTime = policy, modTime
			placementPolicyObservedModTime = modTime
			placementPolicyStatus = "current"
		}
	}
	if config.RelayAckTimeout <= 0 {
		config.RelayAckTimeout = relayAckTimeoutFromEnv()
	}
	overrides, ignoredOverrideKeys, err := loadAcceptingOverrides(config.AcceptingOverridesPath)
	if err != nil {
		return nil, errors.New("hub accepting overrides are invalid")
	}
	configkeys.Warn(config.Logger, config.AcceptingOverridesPath, ignoredOverrideKeys)
	batterySpawn, err := loadBatterySpawnSwitches(config.BatterySpawnPath)
	if err != nil {
		return nil, errors.New("hub battery spawn switches are invalid")
	}
	if config.LanesNodeRowCap < 0 {
		return nil, errors.New("hub lanes node row cap is invalid")
	}
	if config.FleetStatusInterval < 0 {
		return nil, errors.New("hub fleet status interval is invalid")
	}
	if config.LanesNodeRowCap == 0 {
		config.LanesNodeRowCap = defaultLanesNodeRowCap
	}
	if config.PRStatusHost == "" {
		config.PRStatusHost = defaultPRStatusHost
	}
	if !machineIDPattern.MatchString(config.PRStatusHost) || config.PRStatusHost == hubOperatorMachineID {
		return nil, errors.New("hub pr-status host is invalid")
	}
	var cfAccess *hubCFAccessVerifier
	if (config.CFAccessTeam == "") != (config.CFAccessAUD == "") {
		return nil, errors.New("hub Cloudflare Access configuration is invalid")
	}
	if config.CFAccessTeam != "" {
		verifier, err := newHubCFAccessVerifier(config.CFAccessTeam, config.CFAccessAUD, config.CFAccessCertsURL, config.CFAccessHTTPClient, config.Now, config.Logger)
		if err != nil {
			return nil, err
		}
		cfAccess = verifier
	}
	controlPlaneLanes := make(map[string]struct{}, len(config.ControlPlaneLanes))
	for _, lane := range config.ControlPlaneLanes {
		if !LaneNamePattern.MatchString(lane) {
			return nil, errors.New("hub control-plane lanes are invalid")
		}
		if _, duplicate := controlPlaneLanes[lane]; duplicate {
			return nil, errors.New("hub control-plane lanes are invalid")
		}
		controlPlaneLanes[lane] = struct{}{}
	}
	var controlPlaneLanesModTime time.Time
	var controlPlaneLanesObservedModTime time.Time
	controlPlaneLanesLoaded := true
	controlPlaneLanesStatus := "default"
	controlPlaneLanesLastFailure := ""
	if len(controlPlaneLanes) != 0 {
		controlPlaneLanesStatus = "current"
	}
	if config.ControlPlaneLanesPath != "" {
		// Unlike the placement policy this does not refuse to start: an
		// authority set that has never loaded is a fail-closed state the hub
		// has to be running to report, not a reason to leave the hub down.
		controlPlaneLanesLoaded = false
		controlPlaneLanesStatus = "invalid"
		controlPlaneLanesLastFailure = controlPlaneLanesFailureReason(config.ControlPlaneLanesPath)
		controlPlaneLanes = make(map[string]struct{})
		if lanes, modTime, err := LoadControlPlaneLanes(config.ControlPlaneLanesPath); err == nil {
			controlPlaneLanes, controlPlaneLanesModTime = lanes, modTime
			controlPlaneLanesObservedModTime = modTime
			controlPlaneLanesLoaded = true
			controlPlaneLanesStatus = "current"
			controlPlaneLanesLastFailure = ""
		}
	}
	inbox, err := newHubInbox(config.DeliveryPolicyPath, config.InboxStorePath, config.InboxDatabaseURL)
	if err != nil {
		return nil, err
	}
	if inbox != nil {
		configkeys.Warn(config.Logger, config.DeliveryPolicyPath, inbox.policy.ignoredKeys)
		if marked := inbox.store.succeededNoticesMarked; marked != nil {
			config.Logger.Info("hub backfilled succeeded spawn notifications as telemetry-recorded", "rows", *marked)
		}
		if batches := inbox.store.spawnBoundBackfilled; batches != nil {
			rows := 0
			for _, read := range batches {
				rows += read
			}
			config.Logger.Info("hub backfilled the drain columns of bound spawn operations", "rows", rows, "batches", len(batches))
		}
		if marked := inbox.store.earlierCopiesMarked; marked > 0 {
			config.Logger.Info("hub marked the working-expired copies an earlier build made as revived", "rows", marked)
		}
		if repaired := inbox.store.spawnBoundRepaired; repaired > 0 {
			config.Logger.Info("hub repaired the drain columns of spawn operations in flight", "rows", repaired)
		}
	}
	closeCtx, closeCancel := context.WithCancel(context.Background())
	hub := &HubServer{
		inbox: inbox, supersedeKick: make(chan struct{}, 1), spawnKick: make(chan struct{}, 1), placementKick: make(chan struct{}, 1),
		authPath: config.AuthPath, alertNodes: alertNodes, relayControl: newHubRelayControlState(config, overrides), batterySpawn: batterySpawn, batterySpawnPath: config.BatterySpawnPath, now: config.Now, consultTimeout: config.ConsultTimeout, staleAfter: config.StaleAfter, keepaliveInterval: config.KeepaliveInterval,
		gracePeriod: config.GracePeriod, orphanGrace: config.OrphanGrace, unworkedLandingGrace: config.UnworkedLandingGrace, spawnStartBy: config.SpawnStartBy, spawnStartByMargin: config.SpawnStartByMargin, spawnGrantDrain: config.SpawnGrantDrain, spawnRollbackDrain: config.SpawnRollbackDrain, supersedeClose: config.SupersedeClose, alertObservations: defaultHubAlertObservations, logger: config.Logger,
		paneSweepInterval: config.PaneSweepInterval, paneSweepAge: config.PaneSweepAge,
		poolTriggerInterval: defaultPoolTriggerInterval,
		placementPolicyPath: config.PlacementPolicyPath, placementPolicy: placementPolicy, placementPolicyModTime: placementPolicyModTime, placementPolicyObservedModTime: placementPolicyObservedModTime, placementPolicyLoaded: placementPolicyLoaded, placementPolicyStatus: placementPolicyStatus, placementPolicyLastFailure: placementPolicyLastFailure, prometheusURL: config.PrometheusURL, prometheusClient: config.PrometheusClient, prometheusBearer: config.PrometheusBearer, prometheusBasicUser: config.PrometheusBasicUser, prometheusBasicPass: config.PrometheusBasicPass,
		nodes: make(map[string]*hubNodeRecord), lastNotes: make(map[string]*HubLastNote), subscribers: make(map[*hubEventSubscriber]struct{}), alerts: make(map[string]*hubAlertState), startedAt: config.Now().UTC(), uiAllowCFOnly: config.UIAllowCFOnly, jobs: make(map[string]*hubJobRecord), pendingRevocations: make(map[string]map[string]hubJobRevokedEvent), reportRelayPath: config.ReportRelayPath, lanesNodeRowCap: config.LanesNodeRowCap, prStatusHost: config.PRStatusHost, controlPlaneLanesPath: config.ControlPlaneLanesPath, controlPlaneLanes: controlPlaneLanes, controlPlaneLanesModTime: controlPlaneLanesModTime, controlPlaneLanesObservedModTime: controlPlaneLanesObservedModTime, controlPlaneLanesLoaded: controlPlaneLanesLoaded, controlPlaneLanesStatus: controlPlaneLanesStatus, controlPlaneLanesLastFailure: controlPlaneLanesLastFailure, relayDedupe: make(map[string]int64), relayHeld: make(map[int64]hubRelayHeldProjection), lanePersisted: make(map[string]int64), laneEventSHA: make(map[string]string), replayExhausted: make(map[int64]struct{}), handoffkeep: config.handoffkeep, cfAccess: cfAccess, spawnRecords: make(map[string]*hubSpawnRecord), stallBeats: make(map[string]*hubStallBeatState), closeCtx: closeCtx, closeCancel: closeCancel,
	}
	hub.ownerTransferDir = defaultHubOwnerTransferDir(config.InboxStorePath, inbox != nil && config.InboxDatabaseURL == "")
	hub.auth.Store(&authSet)
	hub.oneTimeDSN = os.Getenv(crashReportDSNEnv)
	hub.loadOneTimeActions()
	hub.fleetStatusInterval = config.FleetStatusInterval
	hub.fleetStatusPublish = config.FleetStatusPublish
	hub.oldRows.every = config.OldRowsInterval
	hub.oldRows.clearPath = config.OldRowsClearPath
	hub.fleetStatusPlanFn = config.FleetStatusPlans
	hub.quotaHistoryOn = config.QuotaHistory
	hub.loops = newLoopLedgerState()
	hub.loopsLane = config.LoopsNoticeLane
	hub.launchFaultLane = config.LaunchFaultLane
	hub.loopsDocPublish = config.LoopsDocPublish
	hub.loopsDocExists = config.LoopsDocExists
	hub.hostDiskLanes = config.HostDiskNoticeLanes
	if config.CIRunnerSeatsPath != "" {
		// A settings mistake never stops the hub: the feature stays off.
		if settings, err := loadRunnerSeatSettings(config.CIRunnerSeatsPath); err != nil {
			config.Logger.Error("ci runner seats are off: the settings file is refused", "error", err)
		} else {
			hub.runnerSeats = newRunnerSeatState(settings)
		}
	}
	hub.fleetState = newFleetStateStore()
	hub.quietTimings = defaultDesignQuietTimings()
	if hub.inbox != nil {
		cleared, err := hub.inbox.store.clearReviewerReservations()
		if err != nil {
			hub.closeCancel()
			_ = hub.inbox.store.close()
			return nil, err
		}
		if cleared > 0 {
			hub.logger.Info("hub cleared reviewer role reservations", "rows", cleared)
		}
	}
	if err := hub.initSupersedeFence(); err != nil {
		hub.closeCancel()
		if hub.inbox != nil {
			_ = hub.inbox.store.close()
		}
		return nil, err
	}
	if hub.inbox != nil {
		hub.inbox.store.landingIntent = hub.supersedeLandingOf
		hub.dbHealth = newHubDatabaseHealth(hub)
	}
	hub.prepareInbox()
	if hub.inbox != nil {
		hub.inbox.store.spawnRetryDelay = hub.spawnRetryDelay
		hub.inbox.store.spawnFrozen = hub.spawnRollbackDrain
	}
	if err := hub.restorePlacementCounts(); err != nil {
		hub.closeCancel()
		_ = hub.inbox.store.close()
		return nil, err
	}
	if hub.handoffkeep == nil && hub.inbox != nil {
		// No hk client to post through: rows already terminal never post, so
		// enabling hk later posts only failures that turn final afterwards.
		// This runs while the hub is still single-threaded, so the judged
		// set is exactly the pre-start backlog — never a row that turns
		// final later.
		if judged, err := hub.inbox.store.judgeSpawnTaskFailBacklog(context.Background(), hub.now().UTC()); err != nil {
			hub.logger.Warn("hub spawn task comment backlog not judged", "error", err)
		} else if judged > 0 {
			hub.logger.Info("hub spawn task comment backlog judged without posting: no hk client", "rows", judged)
		}
	}
	return hub, nil
}

func (h *HubServer) alertClass(machineID string) string {
	if h.alertNodes == nil {
		return "watched"
	}
	if _, watched := h.alertNodes[machineID]; watched {
		return "watched"
	}
	return "presence-only"
}

func (h *HubServer) watchesAlerts(machineID string) bool {
	return h.alertClass(machineID) == "watched"
}

func validHubToken(token string) bool {
	return token != "" && len(token) <= 512 && !strings.ContainsAny(token, "\x00\r\n\t ")
}

// Close bars new lane-stall runs, waits for in-flight runs, and releases the
// optional log sink. closeMu makes concurrent and repeated calls safe.
func (h *HubServer) Close() error {
	h.closeMu.Lock()
	defer h.closeMu.Unlock()
	if h.closed {
		return nil
	}
	h.closed = true
	// The signal must precede the waits: an in-flight inbox flush holds
	// flushMu for life and can never observe a closing flag — closeCtx is
	// what reaches it, both between batches and inside the in-flight
	// handoffkeep write.
	if h.closeCancel != nil {
		h.closeCancel()
	}
	h.artifactPassMu.Lock()
	h.artifactPassMu.Unlock()
	h.closeOwnerWork()
	// The notice worker stops accepting observations, cancels its request and
	// is joined here, so it releases its Sentry client before the store closes.
	h.closeOneTimeNotices()
	h.closeOneTimeWaits()
	h.closeQuotaRefreshes()
	// The mutex is held for a run's whole life, so taking it here waits the
	// run out; the flag it then leaves set keeps every later TryLock from
	// counting a fresh run against the WaitGroup after Close has begun.
	h.laneStallMu.Lock()
	h.laneStallClosing = true
	h.laneStallMu.Unlock()
	h.laneStallSweeps.Wait()
	// An obligation pass is waited out before the store it writes closes.
	h.obligations.close()
	h.spawnWorkers.Wait()
	h.flushSpawnTrace()
	if h.inbox != nil {
		// An in-flight flush may sit in a store call on a stalled database;
		// abort ends that call so taking flushMu cannot wait on it.
		h.inbox.store.abort()
		h.inbox.flushMu.Lock()
		_ = h.inbox.store.close()
		h.inbox.flushMu.Unlock()
	}
	if h.logFile == nil {
		return nil
	}
	file := h.logFile
	h.logFile = nil
	return file.Close()
}

// Handler exposes the v1 hub endpoints. The caller is responsible for
// binding it only on loopback; hubListenAddress enforces that CLI invariant.
func (h *HubServer) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.handleHealthz)
	mux.HandleFunc("GET /v1/health/database", h.handleDatabaseHealth)
	mux.HandleFunc("GET /ui", h.handleUI)
	mux.HandleFunc("GET /ui/data.json", h.handleUIData)
	mux.HandleFunc("GET /v1/nodes", h.handleNodes)
	mux.HandleFunc("GET /v1/capabilities", h.handleCapabilities)
	mux.HandleFunc("GET /v1/lanes", h.handleLanes)
	mux.HandleFunc("PUT /v1/lanes/{lane}", h.handlePutLane)
	mux.HandleFunc("DELETE /v1/lanes/{lane}", h.handleDeleteLane)
	mux.HandleFunc("POST /v1/nodes/{machine}/accepting", h.handleAcceptingOverride)
	mux.HandleFunc("POST /v1/nodes/{machine}/battery-spawn", h.handleBatterySpawn)
	mux.HandleFunc("GET /v1/placement", h.handlePlacement)
	mux.HandleFunc("GET /v1/state", h.handleFleetStateSnapshot)
	mux.HandleFunc("GET /v1/state/account-credit", h.handleAccountCreditMarks)
	mux.HandleFunc("GET "+hubRestartGatePath, h.handleRestartGate)
	mux.HandleFunc("POST "+hubRestartGatePath, h.handleRestartGate)
	mux.HandleFunc("GET "+hubReadyNodesPath, h.handleReadyNodes)
	mux.HandleFunc("GET "+hubDeployReadyNodesPath, h.handleReadyNodes)
	mux.HandleFunc("GET /v1/jobs", h.handleJobs)
	mux.HandleFunc("GET /v1/jobs/mine", h.handleMyJobs)
	mux.HandleFunc("POST /v1/jobs/reap", h.handleJobReap)
	mux.HandleFunc("POST /v1/jobs/close", h.handleJobClose)
	mux.HandleFunc("GET /v1/jobs/orphaned", h.handleOrphanedJobs)
	mux.HandleFunc("POST /v1/jobs/reassign", h.handleReassignJob)
	mux.HandleFunc("POST /v1/jobs/escalate-author", h.handleEscalateAuthor)
	mux.HandleFunc("POST /v1/consults", h.handleConsultRequest)
	mux.HandleFunc("GET /v1/consults/{id}", h.handleConsultGet)
	mux.HandleFunc("GET /v1/agent", h.handleAgent)
	mux.HandleFunc("GET /v1/events", h.handleEvents)
	mux.HandleFunc("POST /v1/relay/events", h.handleRelayIngress)
	mux.HandleFunc("GET /v1/inbox", h.handleInboxList)
	mux.HandleFunc("GET /v1/inbox/count", h.handleInboxCount)
	mux.HandleFunc("GET /v1/inbox/wait", h.handleInboxWait)
	mux.HandleFunc("GET /v1/inbox/ack-state", h.handleInboxAckState)
	mux.HandleFunc("POST /v1/inbox/{id}/read", h.handleInboxRead)
	mux.HandleFunc("POST /v1/inbox/ack", h.handleInboxAck)
	mux.HandleFunc("POST /v1/spawns", h.handleSpawnSubmit)
	mux.HandleFunc("POST /v1/spawns/plan", h.handleSpawnPlan)
	mux.HandleFunc("GET /v1/spawns/features", h.handleSpawnFeatures)
	mux.HandleFunc("GET /v1/spawns/live", h.handleSpawnLive)
	mux.HandleFunc("GET /v1/spawns/{request_id}", h.handleSpawnOperation)
	mux.HandleFunc("POST /v1/spawns/{request_id}/abandon", h.handleSpawnAbandon)
	mux.HandleFunc("POST /v1/ladder/stages/{request_id}/release", h.handleLadderRelease)
	mux.HandleFunc("POST /v1/spawns/{request_id}/withdraw", h.handleSpawnWithdraw)
	mux.HandleFunc("POST /v1/spawn", h.handleSpawn)
	mux.HandleFunc("GET /v1/spawn/{request_id}", h.handleSpawnGet)
	mux.HandleFunc("GET /v1/nodes/agents", h.handleNodesAgents)
	mux.HandleFunc("POST /v1/fleet/checkout-pull", h.handleCheckoutPull)
	mux.HandleFunc("POST /v1/nodes/{machine}/command", h.handleNodeCommand)
	return h.drainGuard(h.countRoutes(mux))
}

//go:embed hub_ui.html
var hubUIHTML string

var hubUITemplate = template.Must(template.New("hub-ui").Parse(hubUIHTML))

type hubUIData struct {
	SchemaVersion int          `json:"schema_version"`
	Hub           hubUIHub     `json:"hub"`
	Nodes         []hubUINode  `json:"nodes"`
	Events        []hubUIEvent `json:"events"`
}

type hubUIHub struct {
	Version                string               `json:"version"`
	UptimeMS               int64                `json:"uptime_ms"`
	UnknownMessages        uint64               `json:"unknown_messages"`
	UnfencedCompletions    uint64               `json:"unfenced_completions"`
	RelayPayloadMismatches uint64               `json:"relay_payload_mismatches"`
	Obligations            *hubObligationCounts `json:"obligations,omitempty"`
}

type hubUINode struct {
	MachineID          string    `json:"machine_id"`
	State              string    `json:"state"`
	StateSince         time.Time `json:"state_since"`
	AlertClass         string    `json:"alert_class"`
	Accepting          bool      `json:"accepting"`
	AcceptingEffective bool      `json:"accepting_effective"`
	AcceptingOverride  string    `json:"accepting_override"`
	LastPingMS         int64     `json:"last_ping_ms"`
	Version            string    `json:"version"`
}

func (h *HubServer) handleUI(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeUI(request) {
		http.NotFound(writer, request)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writer.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := hubUITemplate.Execute(writer, nil); err != nil {
		h.logger.Error("hub ui template failed")
	}
}

func (h *HubServer) handleUIData(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeUI(request) {
		http.NotFound(writer, request)
		return
	}
	writer.Header().Set("Cache-Control", "no-store")
	writeJSON(writer, http.StatusOK, h.uiData())
}

// authorizeUI gates the read-only /ui surface. It deliberately does not trust
// forwarded-address or unsigned identity headers — any client can set them. A
// request is trusted when it carries a Cf-Access-Jwt-Assertion that verifies
// against the configured Access team (signature, audience, expiry), or when
// the peer is genuinely loopback — where a request presenting Cloudflare
// routing headers must also carry the Access identity header, because that is
// how the same-host cloudflared connector arrives. Non-loopback peers without
// a verified assertion are always denied; unsigned identity headers never
// grant anything. Loopback is only a read gate: it trusts that same-host
// processes may observe hub status. State-changing surfaces never use this
// gate — see authorizeChat.
func (h *HubServer) authorizeUI(request *http.Request) bool {
	if !h.uiAllowCFOnly {
		return false
	}
	if h.cfAccess != nil && h.cfAccess.verify(request) {
		return true
	}
	host, _, err := net.SplitHostPort(request.RemoteAddr)
	if err != nil {
		host = request.RemoteAddr
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return false
	}
	accessIdentity := strings.TrimSpace(request.Header.Get("Cf-Access-Authenticated-User-Email")) != ""
	cloudflareRouted := strings.TrimSpace(request.Header.Get("Cf-Ray")) != "" || strings.TrimSpace(request.Header.Get("Cf-Connecting-Ip")) != ""
	if cloudflareRouted {
		return accessIdentity
	}
	return true
}

// authorizeChat gates the operator-chat surface, which includes state changes
// that inject lane directives. Unlike the read-only /ui gate it never trusts
// the transport: loopback alone is not proof, because local processes are not
// trusted. A request must present either the operator bearer token or a
// verified Cf-Access-Jwt-Assertion.
func (h *HubServer) authorizeChat(request *http.Request) bool {
	return h.authorizeOperator(request) || (h.cfAccess != nil && h.cfAccess.verify(request))
}

func (h *HubServer) uiData() hubUIData {
	now := h.now().UTC()
	obligations := h.obligationCounts()
	h.mu.Lock()
	defer h.mu.Unlock()
	nodes := make([]hubUINode, 0, len(h.nodes))
	for _, record := range h.nodes {
		age := now.Sub(record.lastPing)
		if age < 0 {
			age = 0
		}
		alertClass := "unwatched"
		if h.watchesAlerts(record.machineID) {
			alertClass = "watched"
		}
		effective := h.acceptingEffectiveLocked(record.machineID, record.accepting)
		nodes = append(nodes, hubUINode{MachineID: record.machineID, State: record.state, StateSince: record.stateSince, AlertClass: alertClass, Accepting: effective, AcceptingEffective: effective, AcceptingOverride: h.acceptingOverrideLocked(record.machineID), LastPingMS: age.Milliseconds(), Version: record.remoteMeta["version"]})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].MachineID < nodes[j].MachineID })
	events := append([]hubUIEvent(nil), h.uiEvents...)
	uptime := now.Sub(h.startedAt)
	if uptime < 0 {
		uptime = 0
	}
	return hubUIData{SchemaVersion: 1, Hub: hubUIHub{Version: hubVersion, UptimeMS: uptime.Milliseconds(), UnknownMessages: h.unknownMessages, UnfencedCompletions: h.unfencedCompletions, RelayPayloadMismatches: h.relayPayloadMismatches, Obligations: obligations}, Nodes: nodes, Events: events}
}

func (h *HubServer) handleOrphanedJobs(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeOperator(request) {
		hubUnauthorized(writer)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Jobs []hubJobEventPayload `json:"jobs"`
	}{Jobs: h.orphanedJobs()})
}

func (h *HubServer) handleJobs(writer http.ResponseWriter, request *http.Request) {
	caller := h.authenticate(request)
	lane := request.URL.Query().Get("owner_lane")
	if caller.kind != hubCallerOperator && caller.kind != hubCallerNode {
		hubUnauthorized(writer)
		return
	}
	if caller.kind == hubCallerNode && lane == "" {
		hubUnauthorized(writer)
		return
	}
	if lane != "" && !validLaneReference(lane) {
		http.Error(writer, "invalid owner_lane", http.StatusBadRequest)
		return
	}
	if caller.kind == hubCallerNode {
		route, exists := loadReportRelayRoutes(h.reportRelayPath)[lane]
		if !exists || route.Machine != caller.id {
			http.Error(writer, "forbidden", http.StatusForbidden)
			return
		}
	}
	machine := request.URL.Query().Get("machine")
	if machine != "" && !machineIDPattern.MatchString(machine) {
		http.Error(writer, "invalid machine", http.StatusBadRequest)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Jobs []hubConsoleJob `json:"jobs"`
	}{Jobs: h.consoleJobs(machine, lane, caller.kind == hubCallerNode || request.URL.Query().Get("include_completed") == "true")})
}

func (h *HubServer) handleReassignJob(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeOperator(request) {
		hubUnauthorized(writer)
		return
	}
	var requestBody struct {
		JobID string `json:"job_id"`
		To    string `json:"to"`
	}
	decoder := json.NewDecoder(http.MaxBytesReader(writer, request.Body, 4096))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&requestBody) != nil {
		http.Error(writer, "invalid job reassignment", http.StatusBadRequest)
		return
	}
	result, err := h.reassignJob(requestBody.JobID, requestBody.To)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusConflict)
		return
	}
	writeJSON(writer, http.StatusOK, result)
}

// handleHealthz keeps the pre-consolidation wire bytes: a literal backslash-n
// and no WriteHeader. Do not route it through writeJSON; see hub_healthz_test.go.
func (h *HubServer) handleHealthz(writer http.ResponseWriter, _ *http.Request) {
	writer.Header().Set("Content-Type", "application/json")
	_, _ = writer.Write([]byte(`{"status":"ok"}\n`))
}

func (h *HubServer) handleNodes(writer http.ResponseWriter, request *http.Request) {
	if access := h.authorize(request, hubScopeNodesAgentsRead, ""); access != hubAccessGranted {
		writeHubAccessDenied(writer, access)
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Nodes []HubNode `json:"nodes"`
	}{Nodes: h.Nodes()})
}

// hubLaneProjection is the intentionally narrow operator view of a lanes.json
// entry. It must not expose the loader's internal representation directly.
type hubLaneProjection struct {
	Lane    string              `json:"lane"`
	Machine string              `json:"machine"`
	Pane    string              `json:"pane"`
	Parent  string              `json:"parent"`
	Sink    bool                `json:"sink"`
	Standby *reportRelayStandby `json:"standby,omitempty"`
}

func (h *HubServer) handleLanes(writer http.ResponseWriter, request *http.Request) {
	nodeMachine, ok := h.authorizeLanesCaller(request)
	if !ok {
		hubUnauthorized(writer)
		return
	}
	routes, control, controlReadable, err := loadReportRelayRoutesAndControlResult(h.reportRelayPath)
	if err != nil {
		writeJSON(writer, http.StatusInternalServerError, struct {
			Error string `json:"error"`
		}{Error: "lanes_invalid"})
		return
	}
	lanes := make([]hubLaneProjection, 0, len(routes))
	for lane, route := range routes {
		if nodeMachine != "" && route.Machine != nodeMachine {
			continue
		}
		lanes = append(lanes, hubLaneProjection{
			Lane: lane, Machine: route.Machine, Pane: route.Pane, Parent: route.Parent, Sink: route.Sink, Standby: route.Standby,
		})
	}
	sort.Slice(lanes, func(i, j int) bool {
		return lanes[i].Lane < lanes[j].Lane
	})
	if nodeMachine != "" {
		// A node's envelope carries only its own machine's lanes and none of
		// the control-plane fields the operator envelope has.
		writeJSON(writer, http.StatusOK, struct {
			Lanes []hubLaneProjection `json:"lanes"`
		}{Lanes: lanes})
		return
	}
	writeJSON(writer, http.StatusOK, struct {
		Lanes                   []hubLaneProjection `json:"lanes"`
		ControlEpoch            uint64              `json:"control_epoch"`
		ControlOwner            string              `json:"control_owner"`
		ControlState            string              `json:"control_state"`
		LastRequestID           string              `json:"last_request_id"`
		AuthorityLaneProtection string              `json:"authority_lane_protection"`
	}{
		Lanes: lanes, ControlEpoch: control.Epoch, ControlOwner: control.Owner,
		ControlState: string(control.State), LastRequestID: control.LastRequestID,
		AuthorityLaneProtection: h.authorityLaneProtection(controlReadable),
	})
}

func (h *HubServer) handleAgent(writer http.ResponseWriter, request *http.Request) {
	machineID, ok := h.authorizeAgent(request)
	if !ok {
		hubUnauthorized(writer)
		return
	}
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	defer func() {
		h.mu.Lock()
		done := h.testAgentHandlerDone
		h.mu.Unlock()
		if done != nil {
			done(machineID)
		}
	}()
	connection.SetReadLimit(max(hubMaxMessageBytes, laneEventFrameMax))
	agentContext, agentCancel := context.WithCancel(request.Context())
	agent := &hubAgent{conn: connection, lifetime: agentContext, machineID: machineID, credential: hubRequestBearerToken(request), failovers: make(chan hubFailoverEvent, 64), revocations: make(chan hubJobRevokedEvent, 64), assignments: make(chan hubJobAssignedEvent, 64), relays: make(chan hubRelayInjectEvent, 64), persisted: make(chan hubRelayPersistedEvent, 64), idleRoutes: make(chan hubIdleWakeRouteEvent, 64)}
	defer connection.CloseNow()
	defer agentCancel()
	go agent.writeFailovers(agentContext)
	go agent.writeRevocations(agentContext)
	go agent.writeAssignments(agentContext)
	go agent.writeRelays(agentContext)
	go agent.writePersisted(agentContext)
	go agent.writeIdleWakeRoutes(agentContext)
	for {
		messageType, payload, err := connection.Read(request.Context())
		if err != nil {
			// Nothing else says why a node session ended (hk 4981). The class
			// and the node's close code are enough; the remote address and the
			// error text are not logged.
			reason, closeCode := hubNodeSessionEndReason(err)
			h.logger.Warn("node session ended", "machine", machineID, "reason", reason, "close_code", closeCode)
			h.disconnect(machineID, agent)
			return
		}
		// The check before a message refuses a revoked credential; the one
		// after closes the gap where a reload lands between that check and a
		// hello registering the agent, which the reload sweep cannot see yet.
		if !h.agentCredentialCurrent(machineID, agent) {
			h.closeRevokedAgent(machineID, agent)
			return
		}
		if messageType != websocket.MessageText {
			h.countUnknownMessage()
			continue
		}
		ctx, cancel := context.WithTimeout(request.Context(), nodeLoopHKTimeout)
		h.handleAgentMessageContext(ctx, machineID, request.RemoteAddr, agent, payload)
		cancel()
		if !h.agentCredentialCurrent(machineID, agent) {
			h.closeRevokedAgent(machineID, agent)
			return
		}
	}
}

func (h *HubServer) handleAgentMessage(machineID, remoteAddr string, agent *hubAgent, payload []byte) {
	h.handleAgentMessageContext(context.Background(), machineID, remoteAddr, agent, payload)
}

func (h *HubServer) handleAgentMessageContext(ctx context.Context, machineID, remoteAddr string, agent *hubAgent, payload []byte) {
	if result, ok := parseHubSpawnResult(payload); ok {
		h.resolveSpawn(machineID, result)
		return
	}
	if nodeID, ok := parseHubSpawnClaim(payload); ok {
		h.answerSpawnClaim(ctx, machineID, agent, nodeID)
		return
	}
	if nodeID, ok := parseHubSpawnStarted(payload); ok {
		h.noteSpawnStarted(ctx, machineID, nodeID)
		return
	}
	if result, ok := parseHubNodeCommandResult(payload); ok {
		h.resolveNodeCommand(machineID, agent, result)
		return
	}
	message, ok := parseHubInbound(payload)
	if !ok {
		// An undecodable relay ack would otherwise be counted like any other
		// unknown message; it is a delivery report the hub failed to read, so
		// name it (#989).
		var envelope struct {
			Type string `json:"type"`
			Kind string `json:"kind"`
		}
		if json.Unmarshal(payload, &envelope) == nil && envelope.Type == "event" && (envelope.Kind == "relay.delivered" || envelope.Kind == "relay.unconfirmed") {
			h.logger.Warn("relay ack could not be decoded", "machine", machineID, "kind", envelope.Kind)
		}
		h.countUnknownMessage()
		return
	}
	switch message.Type {
	case "hello":
		if message.MachineID != machineID || !machineIDPattern.MatchString(message.MachineID) || !hubVersionPattern.MatchString(message.Version) {
			h.countUnknownMessage()
			return
		}
		if agent.transient {
			h.countUnknownMessage()
			return
		}
		if message.Transient {
			agent.transient = true
			return
		}
		h.connect(machineID, message.Version, remoteAddr, agent, message.Accepting, message.Capabilities)
	case "ping", "pong":
		if agent.transient {
			h.countUnknownMessage()
			return
		}
		if !h.touch(machineID, agent) {
			h.countUnknownMessage()
			return
		}
		if message.Type == "ping" {
			// hub.features is written before the pong, so a node that sees the
			// pong already knows the hub's feature state (laneEventsKnown).
			agent.queueFeatures()
			_ = agent.writeJSON(hubOutbound{Type: "pong"})
		}
	case "applied":
		if agent.transient || !h.touch(machineID, agent) {
			h.countUnknownMessage()
			return
		}
		h.mu.Lock()
		registration := h.nodes[machineID]
		if registration == nil || registration.agent != agent {
			h.mu.Unlock()
			return
		}
		h.mu.Unlock()
		go h.handleAppliedReport(machineID, registration, message.Applied)
	case "event":
		if message.Kind == "relay.delivered" || message.Kind == "relay.unconfirmed" {
			// A relay ack carries the machine's word about what its pane
			// showed, not connection state: a report arriving on a superseded
			// connection is still this row's answer, and the entitlement
			// checks inside already bind it to this machine (#989).
			h.handleRelayAckContext(ctx, machineID, message)
			return
		}
		if !agent.transient && !h.touch(machineID, agent) {
			h.countUnknownMessage()
			return
		}
		received := h.now().UTC()
		if message.Kind == "state" {
			// Fleet state is served at /v1/state; it is not broadcast to
			// /v1/events subscribers.
			publish, valid := decodeFleetStatePublish(message.Payload)
			if !valid || !h.publishFleetStateFromNode(machineID, publish, received) {
				h.countUnknownMessage()
			}
			return
		}
		if message.Kind == "heartbeat" {
			heartbeat, valid := decodeHubHeartbeatPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			h.mu.Lock()
			var disk *HubHostDisk
			if record := h.nodes[machineID]; record != nil && record.agent == agent {
				record.lastHeartbeat = received
				if heartbeat.HostDisk != nil {
					disk, record.hostDisk = heartbeat.HostDisk, heartbeat.HostDisk
					record.hostDiskAt = received
				}
				record.hostLoad = cloneHubHostLoad(heartbeat.HostLoad)
				record.hostActivity = heartbeat.HostActivity
				record.checkouts = heartbeat.Checkouts
				h.observeHostSignalsLocked(record, heartbeat.HostSignals, received)
				var artifacts []artifactReport
				if heartbeat.HostSignals != nil && record.capabilities[artifactInstallCapability] {
					artifacts = heartbeat.HostSignals.Artifacts
				}
				h.observeArtifactsLocked(record, artifacts)
				h.observeReadinessLocked(record, heartbeat.Readiness, received)
				if !equalHubHostMemory(record.hostMemory, heartbeat.HostMemory) {
					record.hostMemory = cloneHubHostMemory(heartbeat.HostMemory)
					h.placementCache = placementCache{}
				}
				if heartbeat.SnapshotStatus != "" {
					record.sessionSnapshot = hubSessionSnapshotRecordFromHeartbeat(heartbeat, received)
				}
			}
			h.mu.Unlock()
			h.startCapabilityProbeNotices()
			h.startArtifactPass(true)
			h.noteReadinessActions(machineID, heartbeat.Readiness, received)
			h.publishFleetPublisher(machineID, received)
			h.publishFleetReadiness(machineID, received)
			h.observeHeartbeatAlerts(machineID, heartbeat)
			h.observeActiveJobsContext(ctx, machineID, heartbeat.ActiveJobs, received)
			h.observeNodeLoops(machineID, heartbeat.Loops, received)
			h.observeHostDisk(machineID, disk, received)
			h.sendHeartbeatDirectives(machineID, agent)
		}
		if message.Kind == "job.completed" {
			completion, valid := decodeHubJobCompletionPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			// R14 fencing answers "may this job be redispatched"; R18 relay
			// answers "must this report reach its lane". They are different
			// questions, so a completion the hub never registered - a job that
			// finished before any heartbeat carried it, or one outside the
			// node-side active-scan cap - is still relayed. `job.escalate` and
			// `job.joined` below are relayed on the same terms.
			if !h.observeJobCompletion(machineID, completion, received) {
				h.countUnfencedCompletion()
				h.logger.Info("completion relayed without job registration", "job", completion.JobID, "node", machineID)
				h.lateRegisterJobCompletion(machineID, completion, received)
			}
			if completion.Replay {
				h.logger.Info("relay record replayed after node restart", "job", completion.JobID, "kind", message.Kind, "node", machineID)
			}
			h.relayJobCompletionFromContext(ctx, machineID, completion)
		}
		if message.Kind == "job.escalate" || message.Kind == "job.joined" || relayTerminalSignalKinds[message.Kind] {
			event, truncated, valid := decodeHubJobEscalationPayloadDetailed(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			for _, field := range truncated {
				h.logger.Warn("relay payload truncated", "field", field, "job", event.JobID)
			}
			if event.Replay {
				h.logger.Info("relay record replayed after node restart", "job", event.JobID, "kind", message.Kind, "node", machineID)
			}
			if message.Kind == "job.revoked" {
				// A node-reported revocation is terminal for the job record
				// under the same epoch fencing as a completion — without it the
				// console would keep a closed job "active" forever. The relay
				// itself runs either way; job.lost is not terminal and never
				// takes this branch.
				h.noteQuotaOwnerRevocation(machineID, event)
				if !h.observeJobRevocation(machineID, event, received) {
					h.lateRegisterJobCompletion(machineID, event, received)
				}
				// A quota-stop successor of the revoked job is withdrawn (hk 9016), only
				// for a revocation the current node and epoch own: a delayed one from a
				// former owner withdraws nothing. A revocation the lock wait refused
				// still fences by the registered record.
				h.startQuotaSuccessorWithdrawal(machineID, event)
			}
			unsettledLoss := false
			if message.Kind == "job.lost" && event.Final {
				// A final job.lost ends the job and frees its task role (hk 5351).
				// It does not delete routes on the pane: pane-close and the
				// fresh-snapshot lane sweep retire those, so a successor's route
				// survives a delayed or replayed loss.
				outcome := h.observeJobLost(machineID, event, received)
				if outcome == finalLossStale {
					outcome = h.lateRegisterJobEnd(machineID, event, received, true)
				}
				unsettledLoss = outcome == finalLossRetry
			}
			cooled := message.Kind == "job.lost" && h.observeJobLostCooling(machineID, event, received)
			persisted := hubRelayPersistedEvent{Type: "pool.cooling.ack", JobID: event.JobID, Kind: message.Kind, Epoch: event.Epoch, ReportPath: event.ReportPath, Reason: event.Reason, EventID: 1, ProducerEventID: event.EventID}
			// relayLoss files the event as a loss for its owner lane: what every
			// job.lost gets, except an announced quota stop the hub carries on.
			relayLoss := func(ctx context.Context) {
				if cooled && !validLaneReference(event.OwnerLane) {
					// This acknowledges in-memory cooling, not durable relay persistence.
					agent.queuePersisted(persisted)
				}
				h.relayJobEventFromContext(ctx, machineID, message.Kind, event)
			}
			if message.Kind == "job.lost" && !event.Final && h.inbox != nil && isQuotaStopReason(event.Reason) {
				// An announced quota stop is a control event (hk 5690, hk 5780): the
				// hub carries a reviewer on and hands an implementer over, and the
				// owner hears only a give-up or a refusal. Filing it as a loss would
				// tell the owner of a carry-over that succeeds, so the worker files
				// it only for a job it does not carry on. The role is read from the
				// stored submission by the worker, never here: this is the node's
				// websocket reader and must not wait on the store. Its node's outbox
				// is acknowledged only once the hand-over is durable (the successor
				// claimed or the row stored, or the stop settled with nothing more to
				// do): a hub that exits before that leaves the row unacknowledged,
				// and the node's resend after the restart starts it again.
				h.startQuotaStop(machineID, event, func() { agent.queuePersisted(persisted) }, relayLoss)
			} else if !unsettledLoss {
				// An unsettled final loss is not filed, because filing it is what
				// acknowledges it and the node would drop the event (hk 9243).
				relayLoss(ctx)
			}
		}
		if message.Kind == "lane.event" {
			event, valid := decodeHubLaneEventPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			h.relayLaneEventContext(ctx, event, agent)
		}
		if message.Kind == "idle-wake.route.request" {
			request, valid := decodeIdleWakeRouteRequest(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			agent.queueIdleWakeRoute(h.idleWakeRoute(machineID, request))
			go h.redeliverWorkingExpiredOnIdle(machineID, request)
		}
		if message.Kind == "relay.held" {
			held, valid := decodeRelayHeldPayload(message.Payload)
			if !valid || !h.rememberRelayHeld(machineID, held) {
				h.countUnknownMessage()
				return
			}
			h.recordInboxStageByRelayID(held.EventID, laneInboxStageHeld, held.Reason, machineID, held.Pane)
		}
		if message.Kind == "relay.released" {
			released, valid := decodeRelayReleasedPayload(message.Payload)
			if !valid || !h.releaseRelayHeld(machineID, released) {
				h.countUnknownMessage()
				return
			}
			h.recordInboxStageByRelayID(released.OriginalEventID, laneInboxStageTyped, "", machineID, released.Pane)
		}
		if message.Kind == "relay.cancelled" {
			cancelled, valid := decodeRelayCancelledPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			h.forgetRelayHeld(cancelled.OriginalEventID)
		}
		if message.Kind == "relay.batched" {
			if _, valid := decodeRelayBatchedPayload(message.Payload); !valid {
				h.countUnknownMessage()
				return
			}
		}
		if message.Kind == "relay.uncertain_batch" {
			batch, valid := decodeRelayUncertainBatchPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			h.observeRelayUncertainBatch(machineID, batch)
		}
		if message.Kind == "relay.dropped" {
			dropped, valid := decodeRelayDroppedPayload(message.Payload)
			if !valid {
				h.countUnknownMessage()
				return
			}
			pending, accepted := h.consumeRelayDropped(machineID, dropped)
			if !accepted {
				h.countUnknownMessage()
				return
			}

			h.recordInboxStageByRelayID(dropped.OriginalEventID, laneInboxStageDropped, dropped.Reason, machineID, dropped.Pane)
			h.observeRelayDropped(machineID, dropped)
			h.noteObligationDrop(ctx, machineID, dropped)
			if pending.dropReason != "" {
				go h.expireRelayAckWindow(relayPendingKey(dropped.OriginalEventID, dropped.JobID), pending.armToken)
			}
			// With an inbox store the next obligation pass tells the design
			// lane, from the row's incident.
			if h.inbox == nil {
				h.escalateLegacyUnconfirmedRelay(ctx, machineID, dropped)
			}
		}
		if message.Kind == "job.revocation.ack" {
			ack, valid := decodeHubJobCompletionPayload(message.Payload)
			if !valid || !h.acknowledgeRevocation(machineID, ack) {
				h.countUnknownMessage()
				return
			}
		}
		if message.Kind == "note" {
			// `note` was reserved before R9 and may be consumed by existing
			// subscribers with their own payload. Only the canonical text shape
			// updates the display state; every valid event object still follows
			// the established broadcast path.
			if note, valid := decodeHubNotePayload(message.Payload); valid {
				h.recordNote(machineID, note.Text, received)
			}
		}
		h.broadcast(hubEvent{MachineID: machineID, Kind: message.Kind, Payload: append(json.RawMessage(nil), message.Payload...), Received: received})
	default:
		h.countUnknownMessage()
	}
}

// handleRelayAck consumes one node's delivery report. It runs above the
// connection's touch gate: the ack window is memory only (#650), so a
// relay.delivered that misses it still closes the durable row through
// recordLateRelayDelivery. Every delivered ack the hub cannot record leaves
// a WARN naming the reason — a silent drop is how #989's pane-mismatch rows
// stayed undelivered and replayed at every restart.
func (h *HubServer) handleRelayAck(machineID string, message hubInbound) {
	h.handleRelayAckContext(context.Background(), machineID, message)
}

func (h *HubServer) handleRelayAckContext(ctx context.Context, machineID string, message hubInbound) {
	received := h.now().UTC()
	ack, valid := decodeRelayAckPayload(message.Payload)
	if !valid {
		h.logger.Warn("relay ack could not be decoded", "machine", machineID, "kind", message.Kind)
		h.countUnknownMessage()
		return
	}
	if message.Kind == "relay.unconfirmed" {
		// Persist the retry before retiring the live acknowledgement window.
		key, pending, acknowledged := h.peekRelayPending(machineID, ack)
		if !acknowledged {
			h.logger.Warn("relay unconfirmed report matched no live window", "machine", machineID, "job", ack.JobID, "pane", ack.Pane, "reason", ack.Reason)
			h.countUnknownMessage()
			return
		}
		rearm := false
		if awaitsIdleWake(ack.Reason) && h.inbox != nil {
			rearm = h.retainIdleWakeReason(key, pending, ack.Reason)
		}
		write := h.scheduleRelayRetry(ctx, pending, obligationFaultFor(ack.Reason))
		if write == relayFaultFailed {
			if rearm {
				h.armRelayAckEvent(pending.eventID, pending.event.JobID)
			}
			return
		}
		wake, finished := h.finishUnconfirmedWindow(key, pending, ack, write)
		if !finished {
			return
		}
		h.observeRelayUnconfirmed(pending, ack)
		h.recordInboxStage(relayEventDedupeKey(pending.kind, pending.event), laneInboxStageUnconfirmed, ack.Reason, machineID, pending.pane)
		// Logging it keeps a dropped-ack diagnosis greppable.
		h.logger.Warn("relay delivery unconfirmed", "machine", machineID, "job", ack.JobID, "pane", ack.Pane, "event_id", pending.eventID, "reason", ack.Reason)
		h.broadcast(hubEvent{MachineID: machineID, Kind: message.Kind, Payload: append(json.RawMessage(nil), message.Payload...), Received: received})
		if wake.Pane != "" {
			go h.redeliverWorkingExpiredOnIdle(pending.machine, wake)
		}
		return
	}
	// Anything but relay.unconfirmed is a delivery the pane accepted (hk 11019).
	h.releaseAccountPromptNotice(ctx, machineID, ack.Pane)
	pending, acknowledged := h.acknowledgeRelayPending(machineID, ack)
	if !acknowledged {
		// A wake line has no row, so its ack is dropped without a read
		// (wake_line_ack.go). A live window above always wins.
		if h.isWakeLineAck(ack) {
			return
		}
		// A delivery that outlived its window (unconfirmed first, a restart,
		// a late ack) is still a delivery, and handoffkeep must hear it or
		// replay re-sends it.
		if !h.recordLateRelayDeliveryContext(ctx, machineID, ack) {
			h.countUnknownMessage()
			return
		}
	} else if !h.markRelayEventDeliveredContext(ctx, pending) {
		// The window is spent but the durable write failed; the row is
		// still undelivered, and claiming it in the feed would hide that.
		h.countUnknownMessage()
		return
	}
	h.broadcast(hubEvent{MachineID: machineID, Kind: message.Kind, Payload: append(json.RawMessage(nil), message.Payload...), Received: received})
}

type hubInbound struct {
	Type         string
	MachineID    string
	Version      string
	Transient    bool
	Accepting    bool
	Capabilities []string
	// Applied is the node's delivery report (hk 3435), type "applied".
	Applied map[string][]int64
	Kind    string
	Payload json.RawMessage
}

type hubHeartbeatPayload struct {
	Status          string                    `json:"status"`
	Checks          map[string]HubCheckStatus `json:"checks"`
	HostLoad        *HubHostLoad              `json:"host_load,omitempty"`
	HostMemory      *HubHostMemory            `json:"host_memory,omitempty"`
	ActiveJobs      []HubActiveJob            `json:"active_jobs,omitempty"`
	HostSignals     *HubHostSignals           `json:"host_signals,omitempty"`
	HostActivity    *HubHostActivity          `json:"host_activity,omitempty"`
	Readiness       *fleet.Readiness          `json:"readiness,omitempty"`
	Sessions        *[]HubSession             `json:"sessions,omitempty"`
	PaneIDs         *[]string                 `json:"pane_ids,omitempty"`
	PaneIDsComplete *bool                     `json:"pane_ids_complete,omitempty"`
	SnapshotStatus  string                    `json:"snapshot_status,omitempty"`
	Truncated       bool                      `json:"truncated,omitempty"`
	StallDetect     *hubStallBeatPayload      `json:"stall_detect,omitempty"`
	// EndedPanes is the node sweep's count of ended-job panes still open past a
	// day (hubFeatureEndedPanes). It is nil when the node has not measured one:
	// null must never read as zero, which is what clears the hub's alarm.
	EndedPanes *int `json:"ended_panes,omitempty"`
	// Checkouts is the node's allow-listed checkout revisions (node_checkout_pull.go).
	Checkouts map[string]HubCheckoutRev `json:"checkouts,omitempty"`
	// Loops is the node's current-day loop ledger bucket (node_loop_ledger.go,
	// hubFeatureNodeLoops). It is nil when the node has not measured one or
	// predates the ledger: null must never read as zero activity, which is
	// what clears a machine's row to idle.
	Loops *hubNodeLoopsPayload `json:"loops,omitempty"`
	// HostDisk is the free space of the node's inbox file system
	// (hubFeatureHostDisk). It is nil when not reported, never zero.
	HostDisk *HubHostDisk `json:"host_disk,omitempty"`
}

// hubEndedPanesMax bounds the ended-pane count a node may report: a sweep's
// own job count is far below it, and the bound keeps a broken node from
// sending a value no alarm reader can use.
const hubEndedPanesMax = 1 << 20

// hubStallBeatPayload is the node detector's no-data contract. beat_ms is the
// last completed scan; the hub alerts when it stops advancing or the field
// vanishes from a node that was previously reporting it. panes is nullable on
// purpose: null (or degraded=true) means the cycle could not observe, which
// is a degraded signal — never to be read as "zero panes seen".
type hubStallBeatPayload struct {
	BeatMS     int64 `json:"beat_ms"`
	IntervalMS int64 `json:"interval_ms"`
	Panes      *int  `json:"panes"`
	Degraded   bool  `json:"degraded"`
}

type hubNotePayload struct {
	Text string `json:"text"`
}

func validHubNoteText(text string) bool {
	return len(text) <= 512 && !strings.ContainsAny(text, "\r\n")
}

func decodeHubNotePayload(payload []byte) (hubNotePayload, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || len(fields) != 1 {
		return hubNotePayload{}, false
	}
	rawText, exists := fields["text"]
	if !exists {
		return hubNotePayload{}, false
	}
	var note hubNotePayload
	if json.Unmarshal(rawText, &note.Text) != nil || !validHubNoteText(note.Text) {
		return hubNotePayload{}, false
	}
	return note, true
}

func decodeHubHeartbeatPayload(payload []byte) (hubHeartbeatPayload, bool) {
	var fields map[string]json.RawMessage
	if json.Unmarshal(payload, &fields) != nil || fields == nil {
		return hubHeartbeatPayload{}, false
	}
	for name := range fields {
		if name != "status" && name != "checks" && name != "host_load" && name != "load_error" && name != "host_memory" && name != "quota" && name != "active_jobs" && name != "holds_active" && name != "host_signals" && name != "host_activity" && name != "readiness" && name != "sessions" && name != "snapshot_status" && name != "truncated" && name != "stall_detect" && name != "pane_ids" && name != "pane_ids_complete" && name != "checkouts" && name != "ended_panes" && name != "loops" && name != "host_disk" {
			return hubHeartbeatPayload{}, false
		}
	}
	rawStatus, exists := fields["status"]
	if !exists {
		return hubHeartbeatPayload{}, false
	}
	var heartbeat hubHeartbeatPayload
	if json.Unmarshal(rawStatus, &heartbeat.Status) != nil || heartbeat.Status != "alive" {
		return hubHeartbeatPayload{}, false
	}
	heartbeat.Checks = make(map[string]HubCheckStatus)
	if rawChecks, exists := fields["checks"]; exists {
		if json.Unmarshal(rawChecks, &heartbeat.Checks) != nil || heartbeat.Checks == nil {
			return hubHeartbeatPayload{}, false
		}
	}
	if rawLoad, exists := fields["host_load"]; exists {
		var loadFields map[string]json.RawMessage
		if json.Unmarshal(rawLoad, &loadFields) != nil {
			return hubHeartbeatPayload{}, false
		}
		for name := range loadFields {
			if name != "load1" && name != "load5" && name != "swap_used_gb" && name != "worker_procs" && name != "load15" && name != "ncpu" {
				return hubHeartbeatPayload{}, false
			}
		}
		// load1 and load15 are retired: still accepted, no longer required.
		for _, name := range []string{"load5", "swap_used_gb", "worker_procs"} {
			if _, exists := loadFields[name]; !exists {
				return hubHeartbeatPayload{}, false
			}
		}
		var load HubHostLoad
		if json.Unmarshal(rawLoad, &load) != nil || !load.valid() {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.HostLoad = &load
	}
	if rawMemory, exists := fields["host_memory"]; exists {
		var memoryFields map[string]json.RawMessage
		if json.Unmarshal(rawMemory, &memoryFields) != nil {
			return hubHeartbeatPayload{}, false
		}
		// compressed_mb, swap_used_mb and psi_some_avg10 are retired: still
		// accepted, no longer required.
		for _, name := range []string{"free_pct", "source"} {
			if _, exists := memoryFields[name]; !exists {
				return hubHeartbeatPayload{}, false
			}
		}
		for name := range memoryFields {
			if name != "free_pct" && name != "compressed_mb" && name != "swap_used_mb" && name != "swap_total_mb" && name != "psi_some_avg10" && name != "source" && name != "swap_in_per_s" && name != "swap_out_per_s" && name != "pressure" {
				return hubHeartbeatPayload{}, false
			}
		}
		// swap_total_mb is optional (absent: not reported), but null must never
		// read as a zero total, so it is refused rather than left nil.
		if rawTotal, exists := memoryFields["swap_total_mb"]; exists && isJSONNull(rawTotal) {
			return hubHeartbeatPayload{}, false
		}
		var memory HubHostMemory
		if json.Unmarshal(rawMemory, &memory) != nil || !memory.valid() {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.HostMemory = &memory
	}
	// An older node still sends quota, load_error and holds_active; the names
	// stay admitted so the heartbeat is accepted, and the values are dropped
	// unread. A hub that advertises host_signals reads them leniently.
	if rawSignals, exists := fields["host_signals"]; exists {
		heartbeat.HostSignals = decodeHubHostSignals(rawSignals)
	}
	if rawActivity, exists := fields["host_activity"]; exists {
		heartbeat.HostActivity = decodeHubHostActivity(rawActivity)
	}
	if rawReadiness, exists := fields["readiness"]; exists {
		heartbeat.Readiness = decodeHubReadiness(rawReadiness)
	}
	if rawStall, exists := fields["stall_detect"]; exists {
		var stallFields map[string]json.RawMessage
		if json.Unmarshal(rawStall, &stallFields) != nil || len(stallFields) != 4 {
			return hubHeartbeatPayload{}, false
		}
		for _, name := range []string{"beat_ms", "interval_ms", "panes", "degraded"} {
			if _, exists := stallFields[name]; !exists {
				return hubHeartbeatPayload{}, false
			}
		}
		var beat hubStallBeatPayload
		if json.Unmarshal(rawStall, &beat) != nil || beat.BeatMS < 0 || beat.IntervalMS < 0 || (beat.Panes != nil && *beat.Panes < 0) {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.StallDetect = &beat
	}
	if rawEnded, exists := fields["ended_panes"]; exists {
		var open int
		if isJSONNull(rawEnded) || json.Unmarshal(rawEnded, &open) != nil || open < 0 || open > hubEndedPanesMax {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.EndedPanes = &open
	}
	rawIDs, hasIDs := fields["pane_ids"]
	rawIDsComplete, hasIDsComplete := fields["pane_ids_complete"]
	if hasIDs != hasIDsComplete {
		return hubHeartbeatPayload{}, false
	}
	if hasIDs {
		var ids []string
		var complete bool
		if isJSONNull(rawIDs) || json.Unmarshal(rawIDs, &ids) != nil || ids == nil || isJSONNull(rawIDsComplete) || json.Unmarshal(rawIDsComplete, &complete) != nil {
			return hubHeartbeatPayload{}, false
		}
		for i, id := range ids {
			if !validIdleWakePane(id) || (i > 0 && ids[i-1] >= id) {
				return hubHeartbeatPayload{}, false
			}
		}
		heartbeat.PaneIDs, heartbeat.PaneIDsComplete = &ids, &complete
	}
	if rawCheckouts, exists := fields["checkouts"]; exists {
		checkouts, valid := decodeHubCheckoutRevs(rawCheckouts)
		if !valid {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.Checkouts = checkouts
	}
	if rawLoops, exists := fields["loops"]; exists {
		loops, valid := decodeHubNodeLoops(rawLoops)
		if !valid {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.Loops = loops
	}
	if rawDisk, exists := fields["host_disk"]; exists {
		disk, valid := decodeHubHostDisk(rawDisk)
		if !valid {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.HostDisk = disk
	}
	rawSnapshotStatus, hasSnapshotStatus := fields["snapshot_status"]
	if hasSnapshotStatus {
		if json.Unmarshal(rawSnapshotStatus, &heartbeat.SnapshotStatus) != nil || (heartbeat.SnapshotStatus != hubSnapshotStatusOK && heartbeat.SnapshotStatus != hubSnapshotStatusUnavailable) {
			return hubHeartbeatPayload{}, false
		}
	}
	rawTruncated, hasTruncated := fields["truncated"]
	if hasTruncated {
		if !hasSnapshotStatus || isJSONNull(rawTruncated) || json.Unmarshal(rawTruncated, &heartbeat.Truncated) != nil {
			return hubHeartbeatPayload{}, false
		}
	}
	rawSessions, hasSessions := fields["sessions"]
	if hasSessions {
		sessions, valid := decodeHubSessionSnapshots(rawSessions)
		if !valid {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.Sessions = &sessions
	}
	if hasIDs && (!hasSnapshotStatus || heartbeat.SnapshotStatus != hubSnapshotStatusOK) {
		return hubHeartbeatPayload{}, false
	}
	if hasSnapshotStatus {
		switch heartbeat.SnapshotStatus {
		case hubSnapshotStatusOK:
			if !hasSessions || isJSONNull(rawSessions) {
				return hubHeartbeatPayload{}, false
			}
		case hubSnapshotStatusUnavailable:
			if (hasSessions && !isJSONNull(rawSessions)) || heartbeat.Truncated {
				return hubHeartbeatPayload{}, false
			}
		}
	} else if hasSessions || hasTruncated {
		return hubHeartbeatPayload{}, false
	}
	if rawJobs, exists := fields["active_jobs"]; exists {
		var rawActive []map[string]json.RawMessage
		if json.Unmarshal(rawJobs, &rawActive) != nil || len(rawActive) > 32 {
			return hubHeartbeatPayload{}, false
		}
		heartbeat.ActiveJobs = make([]HubActiveJob, 0, len(rawActive))
		seen := make(map[string]struct{}, len(heartbeat.ActiveJobs))
		for _, rawJob := range rawActive {
			if len(rawJob) < 3 {
				return hubHeartbeatPayload{}, false
			}
			for name := range rawJob {
				if name != "job_id" && name != "agent_label" && name != "last_event_seq" && name != "push_sha" && name != "epoch" && name != "owner_lane" && name != "pane" && name != "tier" && name != "role" && name != "profile" && name != "started_at" && name != "last_event_kind" && name != "last_event_at" {
					return hubHeartbeatPayload{}, false
				}
			}
			// last_event_seq and push_sha are retired: still accepted, unread.
			for _, name := range []string{"job_id", "agent_label", "epoch"} {
				if _, present := rawJob[name]; !present {
					return hubHeartbeatPayload{}, false
				}
			}
			encoded, _ := json.Marshal(rawJob)
			var job HubActiveJob
			if json.Unmarshal(encoded, &job) != nil {
				return hubHeartbeatPayload{}, false
			}
			if !validHubActiveJob(job) {
				return hubHeartbeatPayload{}, false
			}
			normalizeHubActiveJobMetadata(&job)
			if _, duplicate := seen[job.JobID]; duplicate {
				return hubHeartbeatPayload{}, false
			}
			seen[job.JobID] = struct{}{}
			heartbeat.ActiveJobs = append(heartbeat.ActiveJobs, job)
		}
	}
	for name, status := range heartbeat.Checks {
		if !hubCheckNamePattern.MatchString(name) || !status.valid() {
			return hubHeartbeatPayload{}, false
		}
	}
	return heartbeat, true
}

type hubOutbound struct {
	Type string `json:"type"`
}

// parseHubInbound accepts only the v1 envelope vocabulary. Unknown fields,
// kinds, malformed JSON, and messages with an invalid payload are ignored by
// the caller rather than terminating an otherwise authenticated connection.
func parseHubInbound(payload []byte) (hubInbound, bool) {
	var fields map[string]json.RawMessage
	if len(payload) == 0 || json.Unmarshal(payload, &fields) != nil || fields == nil {
		return hubInbound{}, false
	}
	var message hubInbound
	if rawType, exists := fields["type"]; !exists || json.Unmarshal(rawType, &message.Type) != nil {
		return hubInbound{}, false
	}
	allowed := func(names ...string) bool {
		for name := range fields {
			known := false
			for _, allowedName := range names {
				if name == allowedName {
					known = true
					break
				}
			}
			if !known {
				return false
			}
		}
		return true
	}
	switch message.Type {
	case "hello":
		if !allowed("type", "machine_id", "version", "transient", "accepting", "capabilities") || json.Unmarshal(fields["machine_id"], &message.MachineID) != nil || json.Unmarshal(fields["version"], &message.Version) != nil || message.MachineID == "" || message.Version == "" {
			return hubInbound{}, false
		}
		if rawTransient, exists := fields["transient"]; exists && json.Unmarshal(rawTransient, &message.Transient) != nil {
			return hubInbound{}, false
		}
		if rawAccepting, exists := fields["accepting"]; exists && json.Unmarshal(rawAccepting, &message.Accepting) != nil {
			return hubInbound{}, false
		}
		if rawCapabilities, exists := fields["capabilities"]; exists && json.Unmarshal(rawCapabilities, &message.Capabilities) != nil {
			return hubInbound{}, false
		}
	case "ping", "pong":
		if !allowed("type") {
			return hubInbound{}, false
		}
	case "applied":
		if !allowed("type", "applied") {
			return hubInbound{}, false
		}
		if rawApplied, exists := fields["applied"]; exists {
			applied, valid := decodeHubAppliedReport(rawApplied)
			if !valid {
				return hubInbound{}, false
			}
			message.Applied = applied
		}
	case "event":
		if !allowed("type", "kind", "payload") || json.Unmarshal(fields["kind"], &message.Kind) != nil || message.Kind == "" {
			return hubInbound{}, false
		}
		rawPayload, exists := fields["payload"]
		if !exists || len(rawPayload) == 0 || !json.Valid(rawPayload) {
			return hubInbound{}, false
		}
		var object map[string]json.RawMessage
		if json.Unmarshal(rawPayload, &object) != nil || object == nil {
			return hubInbound{}, false
		}
		if !knownHubEventKind(message.Kind) {
			return hubInbound{}, false
		}
		if message.Kind == "heartbeat" {
			if _, valid := decodeHubHeartbeatPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "job.completed" || message.Kind == "job.revocation.ack" {
			if _, valid := decodeHubJobCompletionPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "job.escalate" || message.Kind == "job.joined" || relayTerminalSignalKinds[message.Kind] {
			if _, valid := decodeHubJobEscalationPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "lane.event" {
			if _, valid := decodeHubLaneEventPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "state" {
			if _, valid := decodeFleetStatePublish(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "idle-wake.route.request" {
			if _, valid := decodeIdleWakeRouteRequest(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.delivered" || message.Kind == "relay.unconfirmed" {
			if _, valid := decodeRelayAckPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.held" {
			if _, valid := decodeRelayHeldPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.released" {
			if _, valid := decodeRelayReleasedPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.cancelled" {
			if _, valid := decodeRelayCancelledPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.batched" {
			if _, valid := decodeRelayBatchedPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.uncertain_batch" {
			if _, valid := decodeRelayUncertainBatchPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		if message.Kind == "relay.dropped" {
			if _, valid := decodeRelayDroppedPayload(rawPayload); !valid {
				return hubInbound{}, false
			}
		}
		message.Payload = append(json.RawMessage(nil), rawPayload...)
	default:
		return hubInbound{}, false
	}
	return message, true
}

func knownHubEventKind(kind string) bool {
	switch kind {
	case "heartbeat", "state", "note", "job.completed", "job.escalate", "job.joined", "job.lost", "job.revoked", "lane.event", "idle-wake.route.request", "job.revocation.ack", "relay.delivered", "relay.unconfirmed", "relay.held", "relay.released", "relay.cancelled", "relay.batched", "relay.dropped", "relay.uncertain_batch":
		return true
	}
	return false
}

func (h *HubServer) connect(machineID, version, remoteAddr string, agent *hubAgent, accepting bool, capabilityLists ...[]string) {
	h.replayMu.Lock()
	defer h.replayMu.Unlock()
	// A node registration is the safe no-restart retry trigger for durable
	// lane.event rows whose route was absent or disconnected when produced.
	var reportsApplied bool
	// sameAgent marks a capability-free re-hello on the registration the same
	// session already holds: the node's fallback when a pong is late. It must
	// not start a second full replay (hk 4981); the capable re-hello that
	// follows the pong carries the applied report and releases that replay.
	var sameAgent bool
	if len(capabilityLists) > 0 {
		reportsApplied = slices.Contains(capabilityLists[0], hubCapabilityApplied)
	}
	defer func() {
		go func() {
			// A wake an inbox-only lane is owed because its pane was not
			// reachable is retried at once, not at its window's end (hk 3602).
			h.retryUnroutedInboxWakes()
			// A node that advertises the applied report sends it right behind
			// its hello; the replay waits for it (handleAppliedReport), so the
			// replay and its gap summary count only rows the node has not shown.
			if !reportsApplied && !sameAgent {
				h.replayUndeliveredLaneEvents(context.Background())
			}
		}()
	}()
	now := h.now().UTC()
	var previous *hubAgent
	var previousSnapshot *hubSessionSnapshotRecord
	var previousReadiness *fleet.Readiness
	var previousReadinessAt time.Time
	var previousProbes map[string]hubProbeReport
	var previousCapabilities map[string]bool
	h.mu.Lock()
	var existing *hubNodeRecord
	if existing = h.nodes[machineID]; existing != nil {
		if existing.appliedTimer != nil {
			existing.appliedTimer.Stop()
		}
		previous, previousReadiness, previousReadinessAt = existing.agent, existing.readiness, existing.readinessAt
		previousProbes = existing.capabilityProbes
		previousSnapshot = cloneHubSessionSnapshotRecord(existing.sessionSnapshot)
		previousCapabilities = existing.capabilities
		sameAgent = previous == agent && existing.state == "connected"
	}
	var capabilities []string
	if len(capabilityLists) > 0 {
		capabilities = capabilityLists[0]
	}
	capabilitySet := make(map[string]bool, len(capabilities))
	for _, capability := range capabilities {
		if capability != "" && len(capability) <= 64 {
			capabilitySet[capability] = true
		}
	}
	if sameAgent && len(capabilitySet) == 0 {
		// The capability-free hello is a compatibility retry for a hub that
		// did not acknowledge the capable hello. On this live session it must
		// retain the registration's features; a first hello without features
		// remains an old-node record.
		for capability := range previousCapabilities {
			capabilitySet[capability] = true
		}
	}
	record := &hubNodeRecord{
		machineID: machineID, accepting: accepting, connectedSince: now, lastPing: now, appliedPending: reportsApplied,
		capabilities: capabilitySet,
		remoteMeta:   map[string]string{"version": version, "remote_addr": remoteAddr},
		state:        "connected", stateSince: now, lastHeartbeat: now, agent: agent, activeJobs: make(map[string]HubActiveJob), sessionSnapshot: previousSnapshot,
		readiness: previousReadiness, readinessAt: previousReadinessAt,
		capabilityProbes: previousProbes,
	}
	if existing != nil && capabilitySet[artifactInstallCapability] {
		record.artifactReports = existing.artifactReports
	}
	if existing != nil && existing.agent == agent {
		// A repeated hello on the same connection (a node re-registering a
		// changed capability, hk 4632) is a new registration (its applied
		// report is keyed on the record), but keeps what the connection
		// already reported: the active jobs, load, memory, power and checkout
		// reports and their timestamps. A woken placement then never sees the
		// node's pools as free or its last refusal as unknown.
		record.connectedSince, record.lastHeartbeat = existing.connectedSince, existing.lastHeartbeat
		if existing.state == "connected" {
			record.stateSince = existing.stateSince
		}
		maps.Copy(record.activeJobs, existing.activeJobs)
		record.activeReported = existing.activeReported
		record.hostLoad, record.hostMemory, record.hostActivity = existing.hostLoad, existing.hostMemory, existing.hostActivity
		record.checkouts = existing.checkouts
		record.hostDisk, record.hostDiskAt = existing.hostDisk, existing.hostDiskAt
		record.powerSource, record.powerAt = existing.powerSource, existing.powerAt
	}
	// Stored before the record is published: a relay queued for this
	// registration already sees it.
	if agent != nil {
		agent.relayNotifyType.Store(capabilitySet[hubCapabilityRelayNotifyType])
	}
	h.nodes[machineID] = record
	if reportsApplied {
		registration := h.nodes[machineID]
		registration.appliedTimer = time.AfterFunc(hubAppliedReportTimeout, func() {
			h.expireAppliedReport(machineID, registration)
		})
	}
	h.placementCache = placementCache{}
	h.recordUIEventLocked("presence", "connected", machineID, now)
	h.mu.Unlock()
	// A node that connects may be the candidate a parked request lacked.
	h.noteSpawnWake(spawnParkNodeDisconnected, spawnParkHostFull, spawnParkNoEligibleHost)
	h.tryPendingRevocations(machineID)
	if previous != nil && previous != agent {
		_ = previous.conn.Close(websocket.StatusPolicyViolation, "replaced")
	}
}

func (h *HubServer) touch(machineID string, agent *hubAgent) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	record := h.nodes[machineID]
	if record == nil || record.agent != agent {
		return false
	}
	record.lastPing = h.now().UTC()
	if record.state != "connected" {
		record.stateSince = record.lastPing
		h.recordUIEventLocked("presence", "connected", machineID, record.lastPing)
	}
	record.state = "connected"
	return true
}

func (h *HubServer) recordNote(machineID, text string, received time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.lastNotes[machineID] = &HubLastNote{Text: text, ReceivedAt: received}
}

// hubNodeSessionEndReason names the class of failure that ended a node session
// and the node's close code when it sent one. close_code is 0 when the read
// failed without a close frame (a broken socket). The error's text and the
// node's address stay out of the log.
func hubNodeSessionEndReason(err error) (string, int) {
	if code := websocket.CloseStatus(err); code != -1 {
		return "closed_by_node", int(code)
	}
	switch {
	case errors.Is(err, net.ErrClosed):
		return "closed_locally", 0
	case errors.Is(err, context.DeadlineExceeded):
		return "read_timeout", 0
	case errors.Is(err, context.Canceled):
		return "shutdown", 0
	}
	return "read", 0
}

// disconnect marks the record disconnected and fails the agent's pending
// spawns and node commands in one critical section, so no new request can
// observe the dying agent and attach a command after the sweep. Waiters are
// woken after the lock is released.
func (h *HubServer) disconnect(machineID string, agent *hubAgent) {
	h.mu.Lock()
	spawnWaiters, lost := h.disconnectLocked(machineID, agent)
	h.mu.Unlock()
	h.publishFleetPublisher(machineID, h.now().UTC())
	wakeLostSpawns(spawnWaiters)
	wakeLostNodeCommands(lost)
	h.kickSpawnPlacement()
}

// disconnectLocked is disconnect's critical section; the caller wakes the
// returned waiters after releasing h.mu.
func (h *HubServer) disconnectLocked(machineID string, agent *hubAgent) ([]chan hubSpawnResult, []*hubNodeCommandPending) {
	var spawnWaiters []chan hubSpawnResult
	if record := h.nodes[machineID]; record != nil && record.agent == agent {
		spawnWaiters = h.loseSpawnsLocked(machineID)
	}
	lost := h.loseNodeCommandsLocked(agent)
	if record := h.nodes[machineID]; record != nil && record.agent == agent {
		if record.appliedTimer != nil {
			record.appliedTimer.Stop()
		}
		record.agent = nil
		now := h.now().UTC()
		if record.state == "connected" {
			record.stateSince = now
			record.connectedEnd = record.connectedThrough(now, h.staleAfter)
		}
		record.state = "disconnected"
		h.recordUIEventLocked("presence", "disconnected", machineID, now)
	}
	return spawnWaiters, lost
}

func (h *HubServer) broadcast(event hubEvent) {
	h.broadcastSubscriptionMessage(hubSubscriptionMessage{event: &event})
}

func (h *HubServer) broadcastFailover(event hubFailoverEvent) {
	h.recordUIEvent("failover", event.Phase, event.Machine, event.EmittedAt)
	h.broadcastSubscriptionMessage(hubSubscriptionMessage{failover: &event})
	h.mu.Lock()
	agents := make([]*hubAgent, 0, len(h.nodes))
	for _, record := range h.nodes {
		if record.agent != nil {
			agents = append(agents, record.agent)
		}
	}
	h.mu.Unlock()
	for _, agent := range agents {
		agent.queueFailover(event)
	}
}

func (h *HubServer) recordUIEvent(kind, phase, machineID string, at time.Time) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.recordUIEventLocked(kind, phase, machineID, at)
}

func (h *HubServer) recordUIEventLocked(kind, phase, machineID string, at time.Time) {
	h.recordUIEventWithJobLocked(kind, phase, machineID, "", at)
}

func (h *HubServer) recordUIEventWithJobLocked(kind, phase, machineID, jobID string, at time.Time) {
	if at.IsZero() {
		at = h.now().UTC()
	}
	h.uiEvents = append(h.uiEvents, hubUIEvent{Kind: kind, Phase: phase, MachineID: machineID, JobID: jobID, At: at.UTC()})
	if len(h.uiEvents) > hubUIEventLimit {
		h.uiEvents = append([]hubUIEvent(nil), h.uiEvents[len(h.uiEvents)-hubUIEventLimit:]...)
	}
}

func (h *HubServer) broadcastSubscriptionMessage(message hubSubscriptionMessage) {
	h.mu.Lock()
	var slow []*hubEventSubscriber
	for subscriber := range h.subscribers {
		select {
		case subscriber.messages <- message:
		default:
			slow = append(slow, subscriber)
		}
	}
	h.mu.Unlock()
	for _, subscriber := range slow {
		subscriber.cancel()
	}
}

// authorizeAgent admits nodes only: services are not in the node token map,
// so a service credential never opens the node websocket or acts as a node
// anywhere else. It stays independent of the operator check, as before
// scopes existed, so a node is admitted on its own token whatever that is.
func (h *HubServer) authorizeAgent(request *http.Request) (string, bool) {
	machineID := strings.TrimSpace(request.Header.Get(hubMachineIDHeader))
	if machineID == hubOperatorMachineID || !machineIDPattern.MatchString(machineID) {
		return "", false
	}
	expected, exists := h.currentAuth().tokens[machineID]
	if !exists || !hubTokenMatches(expected, hubRequestBearerToken(request)) {
		return "", false
	}
	return machineID, true
}

func (h *HubServer) authorizeOperator(request *http.Request) bool {
	return h.authenticate(request).kind == hubCallerOperator
}

func hubTokenMatches(expected, received string) bool {
	if expected == "" || received == "" || len(expected) != len(received) {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(expected), []byte(received)) == 1
}

func hubRequestBearerToken(request *http.Request) string {
	value := request.Header.Get(hubAuthorizationHeader)
	scheme, token, found := strings.Cut(value, " ")
	if !found || !strings.EqualFold(scheme, "Bearer") || !validHubToken(token) {
		return ""
	}
	return token
}

func hubUnauthorized(writer http.ResponseWriter) {
	writer.Header().Set("WWW-Authenticate", "Bearer")
	http.Error(writer, "unauthorized", http.StatusUnauthorized)
}

func (h *HubServer) countUnknownMessage() {
	h.mu.Lock()
	h.unknownMessages++
	h.mu.Unlock()
}

// countUnfencedCompletion records a terminal record that arrived for a job the
// hub had not registered. It is deliberately not an unknown message: the
// message was well-formed and its report was relayed.
func (h *HubServer) countUnfencedCompletion() {
	h.mu.Lock()
	h.unfencedCompletions++
	h.mu.Unlock()
}

// countUnpersistedRelayEvent records a relay event handoffkeep refused or was
// unreachable for. The record was neither injected nor dropped: the node keeps
// it in its outbox and retries.
func (h *HubServer) countUnpersistedRelayEvent() {
	h.mu.Lock()
	h.unpersistedRelayEvents++
	h.mu.Unlock()
}

// countAlreadyDeliveredRelayEvent records a resend the hub answered without
// re-injecting because handoffkeep already holds the row as delivered.
func (h *HubServer) countAlreadyDeliveredRelayEvent() {
	h.mu.Lock()
	h.alreadyDeliveredRelayEvents++
	h.mu.Unlock()
}

// AlreadyDeliveredRelayEventCount exists for local monitoring and tests.
func (h *HubServer) AlreadyDeliveredRelayEventCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.alreadyDeliveredRelayEvents
}

// countReplayExhaustedEvent records a durable row the replay refused to
// re-inject because it had already spent its delivery attempts. The bounded
// remembered set keeps both this metric and the operator broadcast one per row.
func (h *HubServer) countReplayExhaustedEvent(eventID int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, already := h.replayExhausted[eventID]; already {
		h.replayExhaustedOrder.touch(eventID, relayReplayExhaustedMaxEntries)
		return false
	}
	if h.replayExhausted == nil {
		h.replayExhausted = make(map[int64]struct{})
	}
	_, evicted, overflowed := h.replayExhaustedOrder.touch(eventID, relayReplayExhaustedMaxEntries)
	if overflowed {
		// Forgetting an old durable row can only repeat its operator broadcast
		// and count if it is encountered again; replay remains attempt-gated.
		delete(h.replayExhausted, evicted)
	}
	h.replayExhausted[eventID] = struct{}{}
	h.replayExhaustedEvents++
	return true
}

// claimReplayRetire marks a durable row as retired by this process. The
// startup replay and every node-hello replay run concurrently, and each lists
// the same rows before any retire lands — without the claim every one of them
// marked, logged and broadcast the same retire (#658). A held claim survives a
// successful retire: a row the undelivered listing somehow returns again was
// already announced. The bounded set mirrors replayExhausted; eviction can
// only repeat an operator broadcast, never re-deliver.
func (h *HubServer) claimReplayRetire(eventID int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, already := h.replayRetired[eventID]; already {
		h.replayRetiredOrder.touch(eventID, relayReplayRetiredMaxEntries)
		return false
	}
	if h.replayRetired == nil {
		h.replayRetired = make(map[int64]struct{})
	}
	_, evicted, overflowed := h.replayRetiredOrder.touch(eventID, relayReplayRetiredMaxEntries)
	if overflowed {
		delete(h.replayRetired, evicted)
	}
	h.replayRetired[eventID] = struct{}{}
	return true
}

// releaseReplayRetire frees a claim whose retire write was rejected, so the
// next replay retries it instead of dropping the row.
func (h *HubServer) releaseReplayRetire(eventID int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	delete(h.replayRetired, eventID)
	h.replayRetiredOrder.forget(eventID)
}

// ReplayExhaustedEventCount exists for local monitoring and tests.
func (h *HubServer) ReplayExhaustedEventCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.replayExhaustedEvents
}

// UnpersistedRelayEventCount exists for local monitoring and tests.
func (h *HubServer) UnpersistedRelayEventCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unpersistedRelayEvents
}

// countRelayPayloadMismatch records a lane.event resend whose body disagrees
// with the durable row's — the one case where dedupe would otherwise hide a
// payload change behind a shared identity (#725).
func (h *HubServer) countRelayPayloadMismatch() {
	h.mu.Lock()
	h.relayPayloadMismatches++
	h.mu.Unlock()
}

// RelayPayloadMismatchCount exists for local monitoring and tests.
func (h *HubServer) RelayPayloadMismatchCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.relayPayloadMismatches
}

// UnfencedCompletionCount exists for local monitoring and tests.
func (h *HubServer) UnfencedCompletionCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unfencedCompletions
}

// UnknownMessageCount exists for local monitoring and tests. It intentionally
// exposes only a count so malformed remote input cannot be reflected in logs.
func (h *HubServer) UnknownMessageCount() uint64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.unknownMessages
}

// Nodes returns a point-in-time sorted presence view. Disconnected entries are
// retained so a recent disconnect is visible until the hub process restarts.
func (h *HubServer) Nodes() []HubNode {
	now := h.now().UTC()
	h.mu.Lock()
	defer h.mu.Unlock()
	h.reloadPlacementPolicyLocked()
	policy := h.placementPolicy
	nodes := make([]HubNode, 0, len(h.nodes))
	for _, record := range h.nodes {
		age := now.Sub(record.lastPing)
		if age < 0 {
			age = 0
		}
		remoteMeta := make(map[string]string, len(record.remoteMeta))
		for key, value := range record.remoteMeta {
			remoteMeta[key] = value
		}
		var lastNote *HubLastNote
		if note := h.lastNotes[record.machineID]; note != nil {
			lastNote = &HubLastNote{Text: note.Text, ReceivedAt: note.ReceivedAt}
		}
		effective := h.acceptingEffectiveLocked(record.machineID, record.accepting)
		power := h.powerViewLocked(policy, record.machineID, record, now)
		nodes = append(nodes, HubNode{
			MachineID: record.machineID, AlertClass: h.alertClass(record.machineID), Accepting: effective, AcceptingEffective: effective, AcceptingOverride: h.acceptingOverrideLocked(record.machineID), Containment: h.relayControl.acceptingOverride[record.machineID].Containment, ContainmentVerified: h.relayControl.acceptingOverride[record.machineID].ContainmentVerified, Laptop: power.Laptop, PowerSource: power.PowerSource, PowerReportedAt: powerReportedAt(power.ReportedAt), AllowOnBattery: power.AllowOnBattery, PowerRefusal: power.Refusal, ConnectedSince: record.connectedSince, LastPingMS: age.Milliseconds(), LastNote: lastNote, Load: hubNodeLoadFromHostLoad(record.hostLoad), Memory: cloneHubHostMemory(record.hostMemory), RemoteMeta: remoteMeta, State: record.state,
			SessionSnapshot: hubSessionSnapshotView(record.sessionSnapshot, record.state == "stale" || record.state == "disconnected"),
			Checkouts:       cloneHubCheckoutRevs(record.checkouts),
			Artifacts:       artifactInstalledHeads(record.artifactReports),
			ArtifactReports: slices.Clone(record.artifactReports),
		})
	}
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].MachineID < nodes[j].MachineID })
	return nodes
}

func hubNodeLoadFromHostLoad(load *HubHostLoad) *HubNodeLoad {
	if load == nil {
		return nil
	}
	load5 := load.Load5
	view := &HubNodeLoad{Load5: &load5}
	if load.Load1 != nil {
		value := *load.Load1
		view.Load1 = &value
	}
	if load.Load15 != nil {
		value := *load.Load15
		view.Load15 = &value
	}
	if load.NCPU != nil {
		value := *load.NCPU
		view.NCPU = &value
	}
	return view
}

// Sweep updates stale state and sends the server side of the application
// keepalive. Tests call it with an injected clock; production invokes it from
// RunMaintenance.
func (h *HubServer) Sweep() {
	now := h.now().UTC()
	type pendingPing struct{ agent *hubAgent }
	var pings []pendingPing
	var notifications []hubNotification
	var failovers []hubFailoverEvent
	var staleSpawnWaiters []chan hubSpawnResult
	h.mu.Lock()
	for _, record := range h.nodes {
		if record.agent != nil && now.Sub(record.lastPing) >= h.staleAfter && record.state != "stale" {
			record.connectedEnd = record.connectedThrough(now, h.staleAfter)
			record.state = "stale"
			record.stateSince = now
			h.recordUIEventLocked("presence", "stale", record.machineID, now)
			// A dispatch bound to this socket would otherwise wait out its
			// deadline for a node that is not answering; wake it now so the
			// operation is requeued at once (hub_drain.go).
			staleSpawnWaiters = append(staleSpawnWaiters, h.loseSpawnsLocked(record.machineID)...)
		}
		recordNotifications, recordFailovers := h.observeNodeAlertLocked(now, record)
		notifications = append(notifications, recordNotifications...)
		failovers = append(failovers, recordFailovers...)
		if record.agent != nil && (record.lastKeepaliveSent.IsZero() || now.Sub(record.lastKeepaliveSent) >= h.keepaliveInterval) {
			record.lastKeepaliveSent = now
			pings = append(pings, pendingPing{agent: record.agent})
		}
	}
	h.mu.Unlock()
	wakeLostSpawns(staleSpawnWaiters)
	h.sweepFleetState(now)
	h.startFleetLoadPublish(now)
	h.logRouteHits(now)
	h.sweepOrphanedJobs(now)
	h.startLaneStallSweep(now)
	h.startObligationReconcile()
	h.startArtifactPass(false)
	for _, failover := range failovers {
		h.broadcastFailover(failover)
	}
	h.dispatchHubNotifications(notifications)
	for _, ping := range pings {
		_ = ping.agent.writeJSON(hubOutbound{Type: "ping"})
	}
}

// RunMaintenance keeps the testable state transition separate from a real
// ticker. It returns promptly when the containing HTTP server is shutting down.
func (h *HubServer) RunMaintenance(ctx context.Context) {
	// The lane-stall runs Sweep launches derive their budget from this
	// context, so SIGTERM shortens an in-flight observation instead of
	// leaving Close to wait out the whole sweep budget.
	h.mu.Lock()
	h.maintenanceCtx = ctx
	h.mu.Unlock()
	go h.runInbox(ctx)
	go h.runStaleReplayNotice(ctx)
	go h.runLaneRelease(ctx.Done())
	go h.runPaneSweep(ctx)
	if h.dbHealth != nil {
		go h.runDatabaseHealth(ctx)
	}
	go h.runReviewerEnd(ctx)
	go h.runEagerRoleRelease(ctx)
	go h.runPoolTriggers(ctx)
	if h.inbox != nil && h.inbox.store != nil {
		go h.runLaunchFaultOutbox(ctx)
	}
	h.startPoolActions(ctx)
	go h.runFleetStatus(ctx)
	go h.runQuotaHistory(ctx)
	go h.runHostDisk(ctx)
	go h.runOldRows(ctx)
	go h.runRunnerSeats(ctx)
	h.startSpawnCoordinator(ctx)
	h.startConsultCoordinator(ctx)
	// Only persisted assignments are eligible to adopt legacy hk records.
	// HK availability must not delay startup or a later assignment's sweep.
	go h.sweepOwnerAssignments(ctx)
	// Startup replay runs once, before the first keepalive tick: whatever
	// handoffkeep still holds as undelivered predates this process.
	h.replayUndeliveredRelayEvents(ctx)
	interval := h.keepaliveInterval
	if halfStale := h.staleAfter / 2; halfStale > 0 && halfStale < interval {
		interval = halfStale
	}
	if interval <= 0 {
		interval = time.Second
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.Sweep()
			h.maybeWriteLoopsRow(ctx)
			h.maybeSendLoopsNotice(ctx)
			// An idle hub serves no authenticated request to notice an auth
			// file change, so the tick checks it too: a revoked node token's
			// websocket closes within one interval without HTTP traffic.
			h.currentAuth()
		}
	}
}

func (agent *hubAgent) queueFailover(event hubFailoverEvent) {
	if agent == nil || agent.failovers == nil {
		return
	}
	select {
	case agent.failovers <- event:
	default:
		if agent.conn != nil {
			_ = agent.conn.Close(websocket.StatusPolicyViolation, "slow")
		}
	}
}

func (agent *hubAgent) writeFailovers(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.failovers:
			if err := agent.writeJSON(event); err != nil {
				return
			}
		}
	}
}

func (agent *hubAgent) writeRevocations(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.revocations:
			if err := agent.writeJSON(event); err != nil {
				return
			}
		}
	}
}

func (agent *hubAgent) queueAssignment(event hubJobAssignedEvent) {
	if agent == nil || agent.assignments == nil {
		return
	}
	select {
	case agent.assignments <- event:
	default:
		// Directives are idempotent. Preserve a current assignment rather than
		// disconnecting a healthy node because heartbeat writes lag briefly.
		select {
		case <-agent.assignments:
		default:
		}
		select {
		case agent.assignments <- event:
		default:
		}
	}
}

func (agent *hubAgent) writeAssignments(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.assignments:
			if err := agent.writeJSON(event); err != nil {
				return
			}
		}
	}
}

func (agent *hubAgent) queueRelay(event hubRelayInjectEvent) bool {
	if agent == nil || agent.relays == nil {
		return false
	}
	// Every send path passes here. An older node's parser rejects the extra
	// field and would lose the relay.
	if !agent.relayNotifyType.Load() {
		event.NotifyType = ""
	}
	select {
	case agent.relays <- event:
		return true
	default:
		return false
	}
}

func (agent *hubAgent) queuePersisted(event hubRelayPersistedEvent) bool {
	if agent == nil || agent.persisted == nil {
		return false
	}
	select {
	case agent.persisted <- event:
		return true
	default:
		return false
	}
}

func (agent *hubAgent) writePersisted(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.persisted:
			if err := agent.writeJSON(event); err != nil {
				return
			}
		}
	}
}

func (agent *hubAgent) queueIdleWakeRoute(event hubIdleWakeRouteEvent) bool {
	if agent == nil || agent.idleRoutes == nil {
		return false
	}
	select {
	case agent.idleRoutes <- event:
		return true
	default:
		return false
	}
}

func (agent *hubAgent) writeIdleWakeRoutes(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.idleRoutes:
			if err := agent.writeJSON(event); err != nil {
				return
			}
		}
	}
}

func (agent *hubAgent) writeRelays(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event := <-agent.relays:
			if err := agent.writeJSON(event); err != nil {
				return
			}
			if event.Delivered != nil {
				event.Delivered()
			}
		}
	}
}

func (h *HubServer) handleEvents(writer http.ResponseWriter, request *http.Request) {
	if !h.authorizeOperator(request) {
		hubUnauthorized(writer)
		return
	}
	connection, err := websocket.Accept(writer, request, nil)
	if err != nil {
		return
	}
	connection.SetReadLimit(max(hubMaxMessageBytes, laneEventFrameMax))
	ctx, cancel := context.WithCancel(request.Context())
	subscriber := &hubEventSubscriber{conn: connection, ctx: ctx, cancel: cancel, messages: make(chan hubSubscriptionMessage, 64)}
	h.mu.Lock()
	h.subscribers[subscriber] = struct{}{}
	h.mu.Unlock()
	defer func() {
		cancel()
		h.mu.Lock()
		delete(h.subscribers, subscriber)
		h.mu.Unlock()
		_ = connection.CloseNow()
	}()
	go subscriber.writeLoop()
	for {
		if _, _, err := connection.Read(ctx); err != nil {
			return
		}
		// Operator clients subscribe only; inbound data is intentionally ignored.
	}
}

func (subscriber *hubEventSubscriber) writeLoop() {
	for {
		select {
		case <-subscriber.ctx.Done():
			return
		case message := <-subscriber.messages:
			var value any
			switch {
			case message.event != nil:
				value = message.event
			case message.failover != nil:
				value = message.failover
			default:
				continue
			}
			writeContext, cancel := context.WithTimeout(subscriber.ctx, 5*time.Second)
			err := wsjson.Write(writeContext, subscriber.conn, value)
			cancel()
			if err != nil {
				subscriber.cancel()
				return
			}
		}
	}
}

// hubAgentMachineID is the node behind a socket, or "" for the hub's own
// relays, which carry no agent.
func hubAgentMachineID(agent *hubAgent) string {
	if agent == nil {
		return ""
	}
	return agent.machineID
}
