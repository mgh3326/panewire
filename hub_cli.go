package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"

	"github.com/mgh3326/panewire/internal/hubretry"
	"github.com/mgh3326/panewire/internal/textbound"
)

// loadHubAuthFile accepts the intentionally small server-side token format:
// HUB_TOKEN_operator, one HUB_TOKEN_<id> for each node or service, and a
// HUB_SCOPES_<id> line for each service (docs/hub-scopes.md). It shares the
// repository's no-symlink, exact-mode-0600 reader and never reflects a token
// value in an error. The map holds every token, services included; the hub
// tells the two apart through the scopes loadHubAuthConfig parses.
func loadHubAuthFile(path string) (map[string]string, error) {
	tokens, _, err := readHubAuthFile(path)
	return tokens, err
}

func hubListenAddress(raw string) (string, error) {
	host, portText, err := net.SplitHostPort(raw)
	ip := net.ParseIP(host)
	if err != nil || ip == nil || (!ip.IsLoopback() && !isTailnetIPv4(ip)) {
		return "", errors.New("hub listen address must be loopback or tailnet IP:PORT")
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 0 || port > 65535 || strconv.Itoa(port) != portText {
		return "", errors.New("hub listen address must be 127.0.0.1:PORT")
	}
	return net.JoinHostPort(host, portText), nil
}

func isTailnetIPv4(ip net.IP) bool {
	v4 := ip.To4()
	return v4 != nil && v4[0] == 100 && v4[1] >= 64 && v4[1] <= 127
}

type hubListenValues []string

func (values *hubListenValues) String() string { return strings.Join(*values, ",") }
func (values *hubListenValues) Set(raw string) error {
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item == "" {
			return errors.New("hub listen address is required")
		}
		*values = append(*values, item)
	}
	return nil
}

type hubServerCLIDeps struct {
	AllowInsecureForTests bool
	HandoffkeepHTTPClient *http.Client
	ChatHTTPClient        *http.Client
	Now                   func() time.Time
}

func newHubServerForCLI(args []string, logger *slog.Logger) (*HubServer, string, int, error) {
	return newHubServerForCLIWithDeps(args, logger, hubServerCLIDeps{})
}

func newHubServerForCLIWithDeps(args []string, logger *slog.Logger, deps hubServerCLIDeps) (*HubServer, string, int, error) {
	flags := flag.NewFlagSet("panewire hub", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	var listens hubListenValues
	flags.Var(&listens, "listen", "repeatable loopback or tailnet listen address")
	authPath := flags.String("hub-auth", "", "mode-0600 HUB_TOKEN_<machine_id> file")
	gracePeriod := flags.Duration("hub-grace", defaultHubGracePeriod, "continuous disconnected/stale grace period")
	paneSweepInterval := flags.Duration("pane-sweep-interval", defaultHubPaneSweepInterval, "how often the hub asks each node to close panes of jobs that ended (0 turns the sweep off)")
	paneSweepAge := flags.Duration("pane-sweep-age", defaultHubPaneSweepAge, "how long a job must have ended before its pane is closed")
	fleetStatusInterval := flags.Duration("fleet-status-interval", defaultFleetStatusInterval, "how often the hub writes the fleet status snapshot to hk (0 turns it off); see docs/fleet-status.md")
	loopsNoticeLane := flags.String("loops-notice-lane", defaultLoopsNoticeLane, "lane the loop-ledger silent-stop notice goes to; see docs/loops.md")
	hostDiskNoticeLanes := flags.String("host-disk-notice-lanes", defaultHostDiskNoticeLanes, "comma-separated lanes told when a host's free disk space is below the floor (empty turns the notice off); see docs/host-disk.md")
	ciRunnerSeats := flags.String("ci-runner-seats", "", "JSON file of CI runner seats to decide, dry run only (empty turns it off); see docs/runner-seats.md")
	launchFaultLane := flags.String("launch-fault-lane", defaultLaunchFaultLane, "lane that receives blocked host launch-fault notices")
	consultTimeout := flags.Duration("consult-timeout", defaultHubConsultTimeout, "how long one consult may take from request to answer")
	alertNodesCSV := flags.String("alert-nodes", "", "comma-separated authenticated machine IDs to alert on")
	placementPolicyPath := flags.String("placement-policy", "/etc/panewire/placement.json", "operator-owned JSON placement policy (hot-reloaded)")
	supersedeClose := flags.Bool("supersede-close", true, "let a landed implementer successor that named its parent with --parent-job close that parent's pane through a durable action (hk 5140, hk 5195); --supersede-close=false turns it off")
	spawnRollbackDrain := flags.Bool("spawn-rollback-drain", false, "accept no spawn submission and start no quota hand-off or consult spawn, while queued spawns settle, before a hub rollback past parking")
	spawnGrantDrain := flags.Bool("spawn-grant-drain", false, "bind no new grant-required spawn and start no quota hand-off, to drain *_grant rows before a hub rollback")
	uiAllowCFOnly := flags.Bool("ui-allow-cf-only", false, "serve /ui only to Cloudflare Access identities or loopback clients")
	cfAccessTeam := flags.String("cf-access-team", "", "Cloudflare Access team name for Cf-Access-Jwt-Assertion verification (requires --cf-access-aud)")
	cfAccessAUD := flags.String("cf-access-aud", "", "Cloudflare Access application AUD tag for Cf-Access-Jwt-Assertion verification (requires --cf-access-team)")
	cfAccessCertsURL := flags.String("cf-access-certs-url", "", "override the derived https://<team>.cloudflareaccess.com certs endpoint (staging/tests)")
	oldRowsClearPath := flags.String("old-rows-clear", defaultOldRowsClear, `JSON file {"max_rows_per_day": N} that turns on the daily clearing of old brief texts and placement snapshot bodies, which cannot be undone; a missing file or 0 keeps it off (docs/hub-spawn-operations.md)`)
	lanesPath := flags.String("lanes", "/etc/panewire/lanes.json", "operator-owned lane routing JSON (hot-reloaded)")
	lanesNodeRowCap := flags.Int("lanes-node-row-cap", defaultLanesNodeRowCap, "maximum lane rows one node credential may own in the --lanes file")
	prStatusHost := flags.String("pr-status-host", defaultPRStatusHost, "machine that hosts mergewake: the only machine a pr.status node command may name")
	// The default is empty, not /etc/panewire/control-plane-lanes.json: the
	// authority guard is fail-closed, so defaulting to a path would block every
	// lane write on each existing deployment that does not have the file yet.
	controlPlaneLanesPath := flags.String("control-plane-lanes", "", "operator-owned JSON authority lane set, e.g. /etc/panewire/control-plane-lanes.json (hot-reloaded)")
	reportRelayPath := flags.String("report-relay-routes", "", "deprecated alias for --lanes")
	acceptingOverridesPath := flags.String("accepting-overrides", "", "optional accepting override JSON (updated by operator POST)")
	batterySpawnPath := flags.String("battery-spawn-switches", "", "optional battery spawn switch JSON (updated by operator POST /v1/nodes/<machine>/battery-spawn); empty holds the switches in memory only")
	handoffkeepEnvPath := flags.String("handoffkeep-env", "", "optional mode-0600 HANDOFFKEEP_URL/HANDOFFKEEP_TOKEN_SVC_PANEWIRE env file enabling durable relay events (legacy HANDOFFKEEP_TOKEN accepted)")
	// PANEWIRE_DELIVERY_POLICY is the env-var kill switch equal to the flag:
	// "off" restores pre-policy pane delivery without editing the unit's
	// arguments. An explicit --delivery-policy always wins.
	deliveryPolicyDefault := os.Getenv("PANEWIRE_DELIVERY_POLICY")
	if deliveryPolicyDefault == "" {
		deliveryPolicyDefault = "default"
	}
	deliveryPolicyPath := flags.String("delivery-policy", deliveryPolicyDefault, "default embedded YAML, YAML file, or off to disable the inbox (env PANEWIRE_DELIVERY_POLICY)")
	inboxStorePath := flags.String("inbox-store", defaultHubInboxPath(), "durable hub inbox SQLite file, used when "+hubDatabaseURLEnv+" (a mysql:// URL) is unset; empty disables the inbox")
	logFilePath := flags.String("log-file", "", "optional hub log file, appended with mode 0640; stderr/journal output is unchanged")
	// Retired for one release: existing hub units still pass these; the v2
	// quota shadow store is gone and both values are ignored.
	quotaV2StorePath := flags.String("quota-v2-store", "", "deprecated, ignored")
	quotaV2ClockSkew := flags.Duration("quota-v2-clock-skew", 0, "deprecated, ignored")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return nil, "", ExitUsage, errors.New("invalid hub flags")
	}
	deprecatedQuotaV2 := *quotaV2StorePath != "" || *quotaV2ClockSkew != 0
	if *authPath == "" {
		return nil, "", ExitUsage, errors.New("hub auth file is required")
	}
	var logFile *os.File
	if *logFilePath != "" {
		var err error
		logFile, err = openHubLogFile(*logFilePath)
		if err != nil {
			return nil, "", ExitConditionInvalid, fmt.Errorf("hub log file is invalid: %s", hubLogFileErrorClass(err))
		}
		defer func() {
			if logFile != nil {
				_ = logFile.Close()
			}
		}()
		logger = slog.New(hubLogTeeHandler{primary: logger.Handler(), file: slog.NewTextHandler(logFile, nil)})
	}
	// Warn after the log-file tee is installed so it lands in both sinks.
	if deprecatedQuotaV2 {
		logger.Warn("deprecated hub flags ignored; remove from the unit", "flag", "--quota-v2-store/--quota-v2-clock-skew", "store", *quotaV2StorePath)
	}
	if len(listens) == 0 {
		listens = append(listens, "127.0.0.1:9377")
	}
	address, err := hubListenAddress(listens[0])
	if err != nil {
		return nil, "", ExitConditionInvalid, err
	}
	tokens, scopes, err := readHubAuthFile(*authPath)
	if err != nil {
		return nil, "", ExitConditionInvalid, errors.New("hub auth file is invalid")
	}
	authSet, err := newHubAuthSet(tokens, scopes)
	if err != nil {
		return nil, "", ExitConditionInvalid, errors.New("hub auth file is invalid")
	}
	if *lanesNodeRowCap < 0 {
		return nil, "", ExitConditionInvalid, errors.New("hub lanes node row cap must not be negative")
	}
	if *fleetStatusInterval < 0 {
		return nil, "", ExitConditionInvalid, errors.New("hub fleet status interval must not be negative")
	}
	if !machineIDPattern.MatchString(*prStatusHost) || *prStatusHost == hubOperatorMachineID {
		return nil, "", ExitConditionInvalid, errors.New("hub pr-status host is not a machine id")
	}
	if *gracePeriod <= 0 {
		return nil, "", ExitConditionInvalid, errors.New("hub grace period must be positive")
	}
	var alertNodes map[string]struct{}
	alertNodesSet := false
	placementPolicySet := false
	flags.Visit(func(flag *flag.Flag) {
		if flag.Name == "alert-nodes" {
			alertNodesSet = true
		}
		if flag.Name == "placement-policy" {
			placementPolicySet = true
		}
	})
	if alertNodesSet {
		alertNodes, err = parseHubAlertNodes(*alertNodesCSV, authSet.tokens)
		if err != nil {
			return nil, "", ExitConditionInvalid, errors.New("hub alert nodes are invalid")
		}
	}
	placementPath := *placementPolicyPath
	if _, err := os.Stat(placementPath); !placementPolicySet && os.IsNotExist(err) {
		placementPath = ""
	}
	routePath := *lanesPath
	if *reportRelayPath != "" {
		routePath = *reportRelayPath
	}
	var handoffkeep *handoffkeepRelayClient
	if *handoffkeepEnvPath != "" {
		env, err := loadHubHandoffkeepEnv(*handoffkeepEnvPath)
		if err != nil {
			return nil, "", ExitConditionInvalid, errors.New("hub handoffkeep env is invalid")
		}
		handoffkeep, err = newHandoffkeepRelayClient(env, deps.HandoffkeepHTTPClient)
		if err != nil {
			return nil, "", ExitConditionInvalid, errors.New("hub handoffkeep configuration is invalid")
		}
	}
	if !*supersedeClose && (*deliveryPolicyPath == "off" || (*inboxStorePath == "" && os.Getenv(hubDatabaseURLEnv) == "")) {
		// A start that runs without the inbox (the kill switch never opens
		// the database; an empty --inbox-store with no database URL opens
		// none) could not record the revocation that --supersede-close=false
		// promises (supersede_fence, hk 5195), and a later start on the same
		// store would resume what it meant to revoke. Start once with the
		// inbox.
		return nil, "", ExitUsage, errors.New("--supersede-close=false cannot be recorded when the hub runs without its inbox database (--delivery-policy=off, or an empty --inbox-store with no " + hubDatabaseURLEnv + "); start once with the inbox")
	}
	if *paneSweepInterval < 0 || (*paneSweepInterval > 0 && *paneSweepInterval < minTaskPaneSweepInterval) || *paneSweepAge < 0 || *paneSweepAge > time.Duration(nodePaneSweepMaxAgeSeconds)*time.Second {
		return nil, "", ExitConditionInvalid, errors.New("hub pane sweep flags are invalid")
	}
	diskLanes, err := parseHostDiskNoticeLanes(*hostDiskNoticeLanes)
	if err != nil {
		return nil, "", ExitConditionInvalid, err
	}
	hub, err := NewHubServer(HubServerConfig{HostDiskNoticeLanes: diskLanes, CIRunnerSeatsPath: *ciRunnerSeats, DeliveryPolicyPath: *deliveryPolicyPath, InboxStorePath: *inboxStorePath, InboxDatabaseURL: os.Getenv(hubDatabaseURLEnv), Tokens: tokens, Scopes: scopes, AuthPath: *authPath, AlertNodes: alertNodes, Now: deps.Now, GracePeriod: *gracePeriod, PaneSweepInterval: *paneSweepInterval, PaneSweepAge: *paneSweepAge, FleetStatusInterval: *fleetStatusInterval, QuotaHistory: true, OldRowsInterval: hubOldRowsCheckEvery, OldRowsClearPath: *oldRowsClearPath, LoopsNoticeLane: *loopsNoticeLane, LaunchFaultLane: *launchFaultLane, ConsultTimeout: *consultTimeout, Logger: logger, PlacementPolicyPath: placementPath, PrometheusURL: os.Getenv("PANEWIRE_PROM_URL"), PrometheusBearer: os.Getenv("PANEWIRE_PROM_BEARER"), PrometheusBasicUser: os.Getenv("PANEWIRE_PROM_BASIC_USER"), PrometheusBasicPass: os.Getenv("PANEWIRE_PROM_BASIC_PASS"), UIAllowCFOnly: *uiAllowCFOnly, CFAccessTeam: *cfAccessTeam, CFAccessAUD: *cfAccessAUD, CFAccessCertsURL: *cfAccessCertsURL, CFAccessHTTPClient: deps.ChatHTTPClient, ReportRelayPath: routePath, LanesNodeRowCap: *lanesNodeRowCap, PRStatusHost: *prStatusHost, ControlPlaneLanesPath: *controlPlaneLanesPath, AcceptingOverridesPath: *acceptingOverridesPath, BatterySpawnPath: *batterySpawnPath, SpawnGrantDrain: *spawnGrantDrain, SpawnRollbackDrain: *spawnRollbackDrain, SupersedeClose: *supersedeClose, handoffkeep: handoffkeep})
	if err != nil {
		return nil, "", ExitConditionInvalid, fmt.Errorf("hub configuration is invalid: %w", err)
	}
	hub.logFile = logFile
	logFile = nil
	hub.logAuthorityLaneProtection()
	hub.logSpawnGrantRows()
	return hub, address, ExitOK, nil
}

// hubListenAddresses parses the same flag grammar used to construct the hub.
// It is separate so the historical constructor signature remains stable.
func hubListenAddresses(args []string) ([]string, error) {
	var values hubListenValues
	for index := 0; index < len(args); index++ {
		arg := args[index]
		if arg == "--listen" {
			if index+1 >= len(args) || values.Set(args[index+1]) != nil {
				return nil, errors.New("invalid hub listen")
			}
			index++
		} else if value, found := strings.CutPrefix(arg, "--listen="); found {
			if values.Set(value) != nil {
				return nil, errors.New("invalid hub listen")
			}
		}
	}
	if len(values) == 0 {
		values = append(values, "127.0.0.1:9377")
	}
	seen := make(map[string]struct{}, len(values))
	addresses := make([]string, 0, len(values))
	for _, value := range values {
		address, err := hubListenAddress(value)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[address]; duplicate {
			return nil, errors.New("duplicate hub listen address")
		}
		seen[address] = struct{}{}
		addresses = append(addresses, address)
	}
	return addresses, nil
}

// openHubLogFile opens the --log-file sink. The mode is forced on every open,
// not only at creation, so a pre-existing permissive file is tightened rather
// than quietly kept world-readable.
func openHubLogFile(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o640)
	if err != nil {
		return nil, err
	}
	if err := file.Chmod(0o640); err != nil {
		_ = file.Close()
		return nil, err
	}
	return file, nil
}

// hubLogFileErrorClass names why a --log-file open failed — the class of
// error an operator needs (permission problem vs missing path) without
// echoing the configured path into the startup rejection.
func hubLogFileErrorClass(err error) string {
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return "path does not exist"
	case errors.Is(err, fs.ErrPermission):
		return "permission denied"
	default:
		return "cannot open or adjust"
	}
}

// hubLogTeeHandler mirrors every record to the hub's normal handler and to
// the --log-file handler, so the file never changes what stderr/journal see.
type hubLogTeeHandler struct {
	primary slog.Handler
	file    slog.Handler
}

func (t hubLogTeeHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return t.primary.Enabled(ctx, level) || t.file.Enabled(ctx, level)
}

// Handle writes the record to every sink that takes it and fails only when no
// enabled sink accepted it. A record that reached one sink is not lost, so a
// broken sink must not make a caller retry and duplicate it on the other one.
func (t hubLogTeeHandler) Handle(ctx context.Context, record slog.Record) error {
	var accepted bool
	var err error
	if t.primary.Enabled(ctx, record.Level) {
		if err = t.primary.Handle(ctx, record); err == nil {
			accepted = true
		}
	}
	if t.file.Enabled(ctx, record.Level) {
		if fileErr := t.file.Handle(ctx, record); fileErr == nil {
			accepted = true
		} else if err == nil {
			err = fileErr
		}
	}
	if accepted {
		return nil
	}
	return err
}

func (t hubLogTeeHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return hubLogTeeHandler{primary: t.primary.WithAttrs(attrs), file: t.file.WithAttrs(attrs)}
}

func (t hubLogTeeHandler) WithGroup(name string) slog.Handler {
	return hubLogTeeHandler{primary: t.primary.WithGroup(name), file: t.file.WithGroup(name)}
}

func parseHubAlertNodes(raw string, tokens map[string]string) (map[string]struct{}, error) {
	if strings.TrimSpace(raw) == "" {
		return nil, errors.New("alert nodes are required when the flag is set")
	}
	alertNodes := make(map[string]struct{})
	for _, item := range strings.Split(raw, ",") {
		machineID := strings.TrimSpace(item)
		if machineID == "" || machineID == hubOperatorMachineID || !machineIDPattern.MatchString(machineID) {
			return nil, errors.New("invalid alert node")
		}
		if _, exists := tokens[machineID]; !exists {
			return nil, errors.New("unknown alert node")
		}
		if _, duplicate := alertNodes[machineID]; duplicate {
			return nil, errors.New("duplicate alert node")
		}
		alertNodes[machineID] = struct{}{}
	}
	return alertNodes, nil
}

func runHubCLI(args []string) int {
	if len(args) > 0 && args[0] == "ready" {
		return runHubReadyCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{}, hubReadyInterval, hubReadyHealthURL, runHubReadyPlan)
	}
	if len(args) > 0 && args[0] == "restart-gate" {
		return runHubRestartGateCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if len(args) > 0 && args[0] == "pin-stop" {
		return runHubPinStopCLI(args[1:], os.Stderr)
	}
	if len(args) > 0 && args[0] == "spawn" {
		return runHubSpawnCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if len(args) > 0 && args[0] == "ladder" {
		return runHubLadderCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	hub, _, code, err := newHubServerForCLI(args, slog.Default())
	if err != nil {
		fmt.Fprintln(os.Stderr, "hub configuration rejected:", err)
		return code
	}
	defer func() { _ = hub.Close() }()
	addresses, err := hubListenAddresses(args)
	if err != nil {
		fmt.Fprintln(os.Stderr, "hub configuration rejected:", err)
		return ExitConditionInvalid
	}
	listeners := make([]net.Listener, 0, len(addresses))
	for _, address := range addresses {
		listener, listenErr := net.Listen("tcp", address)
		if listenErr != nil {
			for _, open := range listeners {
				_ = open.Close()
			}
			fmt.Fprintln(os.Stderr, "hub unavailable")
			return ExitInternal
		}
		listeners = append(listeners, listener)
	}
	defer func() {
		for _, listener := range listeners {
			_ = listener.Close()
		}
	}()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	// The first signal starts the drain; a second one then ends the process at
	// once, the way an operator expects of ^C twice.
	go func() { <-ctx.Done(); stop() }()
	return serveHub(ctx, hub, listeners, hubDrainTimeout)
}

// serveHub serves until ctx ends, then drains (hub_drain.go): new work is
// refused with a retryable answer, work in flight gets up to drainTimeout, each
// node is told to redial, and only then do the listeners close. The
// maintenance loops and spawn workers run on their own context that ends after
// the drain, so a dispatch in flight is not cancelled by the signal itself.
func serveHub(ctx context.Context, hub *HubServer, listeners []net.Listener, drainTimeout time.Duration) int {
	hub.logPoolOrder()
	if hub.inbox != nil {
		if err := hub.loadStopNodes(ctx); err != nil {
			hub.logger.Error("hub stop node checkpoint unavailable", "error", err)
			return ExitFailure
		}
		// Before nodes can report (hk 9735). A failure is logged there and the
		// artifact pass reads again; the hub serves either way.
		_ = hub.loadArtifactRollouts(ctx)
	}
	server := &http.Server{
		Handler:           hub.Handler(),
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}
	runCtx, runCancel := context.WithCancel(context.Background())
	defer runCancel()
	go hub.RunMaintenance(runCtx)
	errs := make(chan error, len(listeners))
	for _, listener := range listeners {
		go func(listener net.Listener) { errs <- server.Serve(listener) }(listener)
	}
	select {
	case serveErr := <-errs:
		if serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			fmt.Fprintln(os.Stderr, "hub unavailable")
			return ExitInternal
		}
		return ExitOK
	case <-ctx.Done():
	}
	hub.Drain(drainTimeout)
	runCancel()
	shutdownContext, shutdownCancel := context.WithTimeout(context.Background(), hubDrainShutdownBudget)
	defer shutdownCancel()
	if server.Shutdown(shutdownContext) != nil {
		_ = server.Close()
	}
	return ExitOK
}

type hubTokenEnv struct {
	MachineID string
	Token     string
}

type hubCFAccessEnv struct {
	ClientID     string
	ClientSecret string
}

func loadHubTokenEnv(path string) (hubTokenEnv, error) {
	values, err := loadMode0600Env(path)
	if err != nil {
		return hubTokenEnv{}, errors.New("hub token env must be a regular mode-0600 file")
	}
	env := hubTokenEnv{MachineID: values["HUB_MACHINE_ID"], Token: values["HUB_TOKEN"]}
	if !machineIDPattern.MatchString(env.MachineID) || !validHubToken(env.Token) {
		return hubTokenEnv{}, errors.New("hub token env is invalid")
	}
	return env, nil
}

func loadHubCFAccessEnv(path string) (hubCFAccessEnv, error) {
	values, err := loadMode0600Env(path)
	if err != nil {
		return hubCFAccessEnv{}, errors.New("hub Cloudflare Access env must be a regular mode-0600 file")
	}
	env := hubCFAccessEnv{ClientID: values["CF_ACCESS_CLIENT_ID"], ClientSecret: values["CF_ACCESS_CLIENT_SECRET"]}
	if !validHubCFAccessValue(env.ClientID) || !validHubCFAccessValue(env.ClientSecret) {
		return hubCFAccessEnv{}, errors.New("hub Cloudflare Access env is invalid")
	}
	return env, nil
}

type hubCLIDeps struct {
	SocketPath            string
	HTTPClient            *http.Client
	AllowInsecureForTests bool
	Now                   func() time.Time
	// HubRetry bounds how an idempotent hub call is sent again; the zero value
	// is the production policy (hubretry.Budget).
	HubRetry hubretry.Policy
}

// runHubEmitCLI sends one display-only note as an authenticated node and
// exits. It deliberately does not use HubClient: that sidecar owns a retrying
// heartbeat loop, while this command is an explicit one-shot operation.
func runHubEmitCLI(args []string, _ io.Writer, stderr io.Writer, deps hubCLIDeps) int {
	flags := flag.NewFlagSet("panewire hub-emit", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	hubURL := flags.String("hub-url", "", "WSS hub base URL")
	tokenEnvPath := flags.String("hub-token-env", "", "mode-0600 HUB_MACHINE_ID/HUB_TOKEN env file")
	cfEnvPath := flags.String("hub-cf-env", "", "optional mode-0600 CF_ACCESS_CLIENT_ID/CF_ACCESS_CLIENT_SECRET env file")
	text := flags.String("text", "", "note text")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *hubURL == "" || *tokenEnvPath == "" || !hubEmitTextProvided(flags) {
		return ExitUsage
	}
	if !validHubNoteText(*text) {
		fmt.Fprintln(stderr, "hub-emit rejected: invalid text")
		return ExitConditionInvalid
	}
	env, err := loadHubTokenEnv(*tokenEnvPath)
	if err != nil || env.MachineID == hubOperatorMachineID {
		fmt.Fprintln(stderr, "hub-emit rejected: invalid node token env")
		return ExitConditionInvalid
	}
	var cfAccess hubCFAccessEnv
	if *cfEnvPath != "" {
		cfAccess, err = loadHubCFAccessEnv(*cfEnvPath)
		if err != nil {
			fmt.Fprintln(stderr, "hub-emit rejected: invalid Cloudflare Access env")
			return ExitConditionInvalid
		}
	}
	endpoint, err := hubWSEndpoint(*hubURL, deps.AllowInsecureForTests)
	if err != nil {
		fmt.Fprintln(stderr, "hub-emit rejected: invalid hub URL")
		return ExitConditionInvalid
	}
	headers := make(http.Header)
	headers.Set(hubMachineIDHeader, env.MachineID)
	headers.Set(hubAuthorizationHeader, "Bearer "+env.Token)
	if cfAccess.ClientID != "" {
		headers.Set("CF-Access-Client-Id", cfAccess.ClientID)
		headers.Set("CF-Access-Client-Secret", cfAccess.ClientSecret)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	connection, _, err := websocket.Dial(ctx, endpoint, &websocket.DialOptions{HTTPHeader: headers})
	if err != nil {
		fmt.Fprintln(stderr, "hub-emit unavailable")
		return ExitInternal
	}
	defer connection.Close(websocket.StatusNormalClosure, "")
	if err := wsjson.Write(ctx, connection, struct {
		Type      string `json:"type"`
		MachineID string `json:"machine_id"`
		Version   string `json:"version"`
		Transient bool   `json:"transient"`
	}{Type: "hello", MachineID: env.MachineID, Version: "panewire-r9", Transient: true}); err != nil {
		fmt.Fprintln(stderr, "hub-emit unavailable")
		return ExitInternal
	}
	payload, err := json.Marshal(hubNotePayload{Text: *text})
	if err != nil {
		fmt.Fprintln(stderr, "hub-emit unavailable")
		return ExitInternal
	}
	if err := wsjson.Write(ctx, connection, hubClientWireEvent(hubClientEvent{Kind: "note", Payload: payload})); err != nil {
		fmt.Fprintln(stderr, "hub-emit unavailable")
		return ExitInternal
	}
	return ExitOK
}

func hubEmitTextProvided(flags *flag.FlagSet) bool {
	provided := false
	flags.Visit(func(item *flag.Flag) {
		if item.Name == "text" {
			provided = true
		}
	})
	return provided
}

func buildHubDaemonClient(rawURL, tokenEnvPath, cfEnvPath string, checks []HubCheck, accepting bool, failoverWakeOn, failoverWakeMAC string, deps daemonCLIDeps) (*HubClient, error) {
	env, err := loadHubTokenEnv(tokenEnvPath)
	if err != nil || env.MachineID == hubOperatorMachineID {
		return nil, errors.New("hub token env must contain a node credential")
	}
	var cfAccess hubCFAccessEnv
	if cfEnvPath != "" {
		cfAccess, err = loadHubCFAccessEnv(cfEnvPath)
		if err != nil {
			return nil, errors.New("hub Cloudflare Access env is invalid")
		}
	}
	logger := deps.Logger
	if logger == nil {
		logger = slog.Default()
	}
	client, err := NewHubClient(HubClientConfig{
		URL: rawURL, MachineID: env.MachineID, Token: env.Token, CFAccessClientID: cfAccess.ClientID, CFAccessClientSecret: cfAccess.ClientSecret, Accepting: accepting,
		FailoverWakeOn: failoverWakeOn, FailoverWakeMAC: failoverWakeMAC, Checks: checks,
		Version:               deps.Version,
		AllowInsecureForTests: deps.AllowInsecureForTests,
		Warn:                  func(message string) { logger.Warn(message) },
		Info:                  func(message string) { logger.Info(message) },
	})
	if err != nil {
		return nil, errors.New("hub client configuration is invalid")
	}
	return client, nil
}

func runHubStatusCLI(args []string, stdout, stderr io.Writer, deps hubCLIDeps) int {
	flags := flag.NewFlagSet("panewire hub-status", flag.ContinueOnError)
	flags.SetOutput(stderr)
	hubURL := flags.String("hub-url", "", "HTTPS hub base URL")
	tokenEnvPath := flags.String("hub-token-env", "", "mode-0600 HUB_MACHINE_ID/HUB_TOKEN env file")
	cfEnvPath := flags.String("hub-cf-env", "", "optional mode-0600 CF_ACCESS_CLIENT_ID/CF_ACCESS_CLIENT_SECRET env file")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *hubURL == "" || *tokenEnvPath == "" {
		return ExitUsage
	}
	env, err := loadHubTokenEnv(*tokenEnvPath)
	if err != nil || env.MachineID != hubOperatorMachineID {
		fmt.Fprintln(stderr, "hub-status rejected: invalid operator token env")
		return ExitConditionInvalid
	}
	var cfAccess hubCFAccessEnv
	if *cfEnvPath != "" {
		cfAccess, err = loadHubCFAccessEnv(*cfEnvPath)
		if err != nil {
			fmt.Fprintln(stderr, "hub-status rejected: invalid Cloudflare Access env")
			return ExitConditionInvalid
		}
	}
	client, err := newHubOperatorClient(*hubURL, env.Token, cfAccess, deps, 15*time.Second)
	if err != nil {
		fmt.Fprintln(stderr, "hub-status rejected: invalid hub URL")
		return ExitConditionInvalid
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	response, err := client.do(ctx, http.MethodGet, "/v1/nodes", nil, nil)
	if err != nil {
		fmt.Fprintln(stderr, "hub-status unavailable")
		return ExitInternal
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		fmt.Fprintln(stderr, "hub-status unavailable")
		return ExitInternal
	}
	var body struct {
		Nodes []HubNode `json:"nodes"`
	}
	if err := json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&body); err != nil || !validHubStatusNodes(body.Nodes) {
		fmt.Fprintln(stderr, "hub-status unavailable")
		return ExitInternal
	}
	renderHubStatus(stdout, body.Nodes)
	return ExitOK
}

func validHubStatusNodes(nodes []HubNode) bool {
	for _, node := range nodes {
		if !machineIDPattern.MatchString(node.MachineID) || (node.AlertClass != "watched" && node.AlertClass != "presence-only") || (node.State != "connected" && node.State != "stale" && node.State != "disconnected") || node.LastPingMS < 0 || len(node.RemoteMeta) > 8 {
			return false
		}
		if node.LastNote != nil && (!validHubNoteText(node.LastNote.Text) || node.LastNote.ReceivedAt.IsZero()) {
			return false
		}
		for key, value := range node.RemoteMeta {
			if key == "" || len(key) > 64 || len(value) > 512 {
				return false
			}
		}
	}
	return true
}

func renderHubStatus(writer io.Writer, nodes []HubNode) {
	rows := append([]HubNode(nil), nodes...)
	sort.Slice(rows, func(i, j int) bool { return rows[i].MachineID < rows[j].MachineID })
	fmt.Fprintln(writer, "MACHINE\tCLASS\tSTATE\tACCEPTING\tCONTAINMENT\tCONNECTED_SINCE\tLAST_PING_MS\tLAST_NOTE\tREMOTE_META\tCHECKOUTS\tARTIFACTS\tARTIFACT_REPORTS")
	for _, node := range rows {
		meta, _ := json.Marshal(node.RemoteMeta)
		artifacts, _ := json.Marshal(node.Artifacts)
		reports, _ := json.Marshal(node.ArtifactReports)
		fmt.Fprintf(writer, "%s\t%s\t%s\t%t\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\n", node.MachineID, node.AlertClass, node.State, node.Accepting, node.Containment, node.ConnectedSince.UTC().Format(time.RFC3339), node.LastPingMS, renderHubLastNote(node.LastNote, time.Now().UTC()), meta, renderHubCheckouts(node.Checkouts), artifacts, reports)
	}
}

// renderHubCheckouts names each checkout's revision as name=sha@branch, in name
// order; a detached checkout has no @branch. An empty list renders as nothing.
func renderHubCheckouts(checkouts map[string]HubCheckoutRev) string {
	names := make([]string, 0, len(checkouts))
	for name := range checkouts {
		names = append(names, name)
	}
	sort.Strings(names)
	parts := make([]string, 0, len(names))
	for _, name := range names {
		rev := checkouts[name]
		if rev.Branch == "" {
			parts = append(parts, name+"="+rev.Sha)
			continue
		}
		parts = append(parts, name+"="+rev.Sha+"@"+rev.Branch)
	}
	return strings.Join(parts, " ")
}

func runJobsCLI(args []string, stdout, stderr io.Writer, deps hubCLIDeps) int {
	if len(args) == 0 || (args[0] != "jobs" && args[0] != "list" && args[0] != "orphaned" && args[0] != "reassign" && args[0] != "mine" && args[0] != "close") {
		return writeHubCLIUsage(stderr, "jobs: expected list, jobs, orphaned, reassign, mine, or close subcommand", jobsUsage)
	}
	if args[0] == "mine" || args[0] == "close" {
		return runOwnJobsCLI(args[0], args[1:], stdout, stderr, deps)
	}
	flags := flag.NewFlagSet("panewire jobs "+args[0], flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	hubURL := flags.String("hub-url", "", "HTTPS hub base URL")
	tokenEnvPath := flags.String("hub-token-env", "", "mode-0600 operator HUB_MACHINE_ID/HUB_TOKEN env file")
	cfEnvPath := flags.String("hub-cf-env", "", "optional mode-0600 CF_ACCESS_CLIENT_ID/CF_ACCESS_CLIENT_SECRET env file")
	jobID := flags.String("job-id", "", "orphaned job ID")
	to := flags.String("to", "", "destination node identity")
	machine := flags.String("machine", "", "filter active jobs by machine identity")
	lane := flags.String("lane", "", "owner lane")
	jsonOutput := flags.Bool("json", false, "print hub response")
	includeCompleted := flags.Bool("include-completed", false, "include completed jobs")
	if args[0] == "list" {
		*hubURL = os.Getenv("PANEWIRE_HUB_URL")
		*tokenEnvPath = os.Getenv("PANEWIRE_HUB_TOKEN_ENV")
		*cfEnvPath = os.Getenv("PANEWIRE_HUB_CF_ENV")
	}
	if err := flags.Parse(args[1:]); err != nil {
		return writeHubCLIUsage(stderr, jobsFlagReason(err), jobsUsage)
	}
	if flags.NArg() != 0 {
		return writeHubCLIUsage(stderr, "jobs: unexpected positional argument", jobsUsage)
	}
	if *hubURL == "" || *tokenEnvPath == "" {
		return writeHubCLIUsage(stderr, "jobs: --hub-url and --hub-token-env are required", jobsUsage)
	}
	if args[0] == "reassign" && (*jobID == "" || *to == "") {
		return writeHubCLIUsage(stderr, "jobs reassign: --job-id and --to are required", jobsUsage)
	}
	if args[0] == "jobs" && *machine != "" && !machineIDPattern.MatchString(*machine) {
		return writeHubCLIUsage(stderr, "jobs: invalid --machine", jobsUsage)
	}
	if args[0] == "list" && !validLaneReference(*lane) {
		return writeHubCLIUsage(stderr, "jobs list: valid --lane is required", jobsUsage)
	}
	env, err := loadHubTokenEnv(*tokenEnvPath)
	if err != nil || (args[0] != "list" && env.MachineID != hubOperatorMachineID) {
		fmt.Fprintln(stderr, "jobs rejected: invalid operator token env")
		return ExitConditionInvalid
	}
	var cfAccess hubCFAccessEnv
	if *cfEnvPath != "" {
		cfAccess, err = loadHubCFAccessEnv(*cfEnvPath)
		if err != nil {
			fmt.Fprintln(stderr, "jobs rejected: invalid Cloudflare Access env")
			return ExitConditionInvalid
		}
	}
	path, method := "/v1/jobs/orphaned", http.MethodGet
	var body io.Reader
	if args[0] == "jobs" || args[0] == "list" {
		path = "/v1/jobs"
	}
	if args[0] == "reassign" {
		if !hubJobIDPattern.MatchString(*jobID) || !machineIDPattern.MatchString(*to) || *to == hubOperatorMachineID {
			fmt.Fprintln(stderr, "jobs rejected: invalid reassignment")
			return ExitConditionInvalid
		}
		encoded, _ := json.Marshal(struct {
			JobID string `json:"job_id"`
			To    string `json:"to"`
		}{*jobID, *to})
		path, method, body = "/v1/jobs/reassign", http.MethodPost, bytes.NewReader(encoded)
	}
	client, err := newHubOperatorClient(*hubURL, env.Token, cfAccess, deps, 15*time.Second)
	if err != nil {
		fmt.Fprintln(stderr, "jobs rejected: invalid hub URL")
		return ExitConditionInvalid
	}
	if env.MachineID != hubOperatorMachineID {
		client.machineID = env.MachineID
	}
	var query url.Values
	if args[0] == "list" || *includeCompleted {
		query = url.Values{}
		if args[0] == "list" {
			query.Set("owner_lane", *lane)
			query.Set("include_completed", "true")
		} else {
			query.Set("include_completed", "true")
		}
	}
	if args[0] == "jobs" && *machine != "" {
		if query == nil {
			query = url.Values{}
		}
		query.Set("machine", *machine)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	response, err := client.do(ctx, method, path, query, body)
	if err != nil {
		fmt.Fprintln(stderr, "jobs unavailable")
		return ExitInternal
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		fmt.Fprintln(stderr, "jobs unavailable")
		return ExitConditionInvalid
	}
	if args[0] == "list" {
		data, err := io.ReadAll(io.LimitReader(response.Body, 1<<20))
		if err != nil {
			return ExitInternal
		}
		var result struct {
			Jobs []hubConsoleJob `json:"jobs"`
		}
		if json.Unmarshal(data, &result) != nil {
			return ExitInternal
		}
		if *jsonOutput {
			_, _ = stdout.Write(data)
			return ExitOK
		}
		for _, job := range result.Jobs {
			fmt.Fprintf(stdout, "%s\t%s\t%s\t%s\t%s\t%s\n", job.JobID, job.Pane, job.Machine, job.State, job.StartedAt, job.LastEventKind)
		}
		return ExitOK
	}
	if args[0] == "jobs" {
		var result struct {
			Jobs []hubConsoleJob `json:"jobs"`
		}
		if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&result) != nil {
			return ExitInternal
		}
		fmt.Fprintln(stdout, "MACHINE\tJOB_ID\tOWNER_LANE\tPANE\tTIER\tROLE\tSTARTED_AT\tLAST_EVENT_KIND\tLAST_EVENT_AT")
		for _, job := range result.Jobs {
			fmt.Fprintf(stdout, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", job.Machine, job.JobID, job.OwnerLane, job.Pane, job.Tier, job.Role, job.StartedAt, job.LastEventKind, job.LastEventAt)
		}
		return ExitOK
	}
	if args[0] == "orphaned" {
		var result struct {
			Jobs []hubJobEventPayload `json:"jobs"`
		}
		if json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&result) != nil {
			return ExitInternal
		}
		fmt.Fprintln(stdout, "JOB_ID\tNODE\tEPOCH\tLAST_SEEN\tRESUME_HINT")
		for _, job := range result.Jobs {
			fmt.Fprintf(stdout, "%s\t%s\t%d\t%s\t%s\n", job.JobID, job.Node, job.Epoch, job.LastSeen.UTC().Format(time.RFC3339), job.ResumeHint)
		}
		return ExitOK
	}
	var result hubJobEventPayload
	if json.NewDecoder(io.LimitReader(response.Body, 4096)).Decode(&result) != nil || !hubJobIDPattern.MatchString(result.JobID) || !machineIDPattern.MatchString(result.From) || !machineIDPattern.MatchString(result.To) || result.Epoch == 0 {
		return ExitInternal
	}
	fmt.Fprintf(stdout, "%s\t%s\t%s\t%d\n", result.JobID, result.From, result.To, result.Epoch)
	return ExitOK
}

// jobsFlagReason names what a flag parse error was about, for the usage line
// every `panewire jobs` subcommand prints.
func jobsFlagReason(err error) string {
	switch {
	case strings.HasPrefix(err.Error(), "flag provided but not defined:"):
		return "jobs: unknown flag"
	case strings.HasPrefix(err.Error(), "flag needs an argument:"):
		return "jobs: flag value is required"
	}
	return "jobs: invalid flag value"
}

func renderHubLastNote(note *HubLastNote, now time.Time) string {
	if note == nil {
		return "-"
	}
	age := now.Sub(note.ReceivedAt)
	if age < 0 {
		age = 0
	}
	return fmt.Sprintf("%q (%s)", hubNoteSummary(note.Text), age.Round(time.Second))
}

func hubNoteSummary(text string) string {
	return textbound.RunePrefix(text, 60)
}
