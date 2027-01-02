package panewire

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"runtime"
	"strings"
	"syscall"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type CLIConfig struct{ SocketPath string }

func RunCLI(args []string, cfg CLIConfig) int {
	if len(args) > 0 && fleetCommand(args[0]) {
		ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer cancel()
		if policyAwareFleetCommand(args[0]) {
			return fleet.MainWithDesignLane(ctx, args, os.Stdout, os.Stderr, fleetDesignLaneClassifier(os.Getenv("PANEWIRE_DELIVERY_POLICY")))
		}
		return fleet.Main(ctx, args, os.Stdout, os.Stderr)
	}
	if len(args) > 0 && args[0] == "quota" {
		return runQuotaCLI(args[1:], os.Stdout, os.Stderr)
	}
	if len(args) > 0 && args[0] == "catalog" {
		return runCatalogCLI(args[1:], os.Stdout, os.Stderr)
	}
	if len(args) > 0 && args[0] == "reps" {
		return fleet.RepsMain(context.Background(), args[1:], os.Stdout, os.Stderr)
	}
	if len(args) > 0 && args[0] == "manual" {
		return fleet.ManualMain(context.Background(), args[1:], os.Stdout, os.Stderr)
	}
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprintln(os.Stdout, "Usage: panewire COMMAND [arguments]")
		fmt.Fprintln(os.Stdout, "Commands: spawn, work, reap, done, escalate, escalate-author, consult, hosts, profiles, find, plan, resolve, preflight, daemon, hub, hub-status, hub-emit, place, placement-requeue, node, prompt, deliveries, jobs, lanes, fleet-census, relay, emit, claude-socket, codex-thread, omp-socket, inbox, job, job-dirs, pr, wait, version, quota, catalog, reps, manual")
		fmt.Fprintln(os.Stdout)
		fmt.Fprintln(os.Stdout, lanesUsage)
		return ExitOK
	}
	if len(args) == 0 {
		return ExitUsage
	}
	if args[0] == "consult" {
		return runConsultCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "hub-status" {
		return runHubStatusCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "fleet" {
		return runFleetCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "hub-emit" {
		return runHubEmitCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "place" {
		return runPlaceCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "placement-requeue" {
		return runPlacementRequeueCLI(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "node" {
		return runNodeCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "prompt" {
		return runPromptCLI(args[1:], cfg)
	}
	if args[0] == "deliveries" {
		return runDeliveriesCLI(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "jobs" {
		return runJobsCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{SocketPath: cfg.SocketPath})
	}
	if args[0] == "lanes" {
		return runLanesCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "fleet-census" {
		return runFleetCensusCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{})
	}
	if args[0] == "relay" {
		return runRelayCLI(args[1:], os.Stdout, os.Stderr)
	}
	if args[0] == "inbox" {
		return runInboxCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{SocketPath: cfg.SocketPath})
	}
	if args[0] == "pr" {
		return runPRCLI(args[1:], os.Stdout, os.Stderr, hubCLIDeps{SocketPath: cfg.SocketPath})
	}
	if args[0] == "claude-socket" {
		return runClaudeSocketCLI(args[1:], os.Stdout, os.Stderr, time.Now)
	}
	if args[0] == "codex-thread" {
		return runCodexThreadCLI(args[1:], hookStdin(os.Stdin), os.Stdout, os.Stderr, time.Now)
	}
	if args[0] == "omp-socket" {
		return runOmpSocketCLI(args[1:], os.Stdout, os.Stderr, time.Now)
	}
	if args[0] == "emit" {
		return runEmitCLI(args[1:], os.Stdout, os.Stderr, cfg)
	}
	if args[0] == "job" {
		return runJobCLI(args[1:], os.Stdout, os.Stderr, cfg)
	}
	if args[0] != "wait" {
		return ExitUsage
	}
	fs := flag.NewFlagSet("panewire wait", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	file := fs.String("file", "", "file path")
	agent := fs.String("agent", "", "agent target (name, label, or pane_id)")
	status := fs.String("status", "", "agent status")
	settle := fs.Duration("settle", 0, "settle duration")
	timeout := fs.Duration("timeout", 0, "overall timeout")
	if err := fs.Parse(args[1:]); err != nil {
		return ExitUsage
	}
	if *timeout <= 0 {
		return ExitUsage
	}
	if (*file == "") == (*agent == "") {
		return ExitUsage
	}
	if *file != "" && *status != "" {
		return ExitUsage
	}
	if *agent != "" && !validStatus(*status) {
		// Never echo the rejected value: it is caller input (hk 3733).
		fmt.Fprintln(os.Stderr, "panewire wait: --status must be idle, working, blocked, done or unknown")
		return ExitConditionInvalid
	}
	path := cfg.SocketPath
	if path == "" {
		path = socketPathFromEnv()
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "panewired unavailable: %s\n", path)
		return ExitDaemonUnavailable
	}
	defer conn.Close()
	op := "wait.file"
	if *agent != "" {
		op = "wait.agent"
	}
	req := localRequest{Op: op, Path: *file, Target: *agent, Status: *status, SettleMS: settle.Milliseconds(), TimeoutMS: timeout.Milliseconds()}
	b, _ := json.Marshal(req)
	if _, err = fmt.Fprintf(conn, "%s\n", b); err != nil {
		return ExitDaemonUnavailable
	}
	scan := bufio.NewScanner(conn)
	if !scan.Scan() {
		return ExitDaemonUnavailable
	}
	var resp localResponse
	if json.Unmarshal(scan.Bytes(), &resp) != nil {
		return ExitInternal
	}
	if !resp.OK {
		printRefusal(os.Stderr, "panewire wait", resp)
		return resp.Code
	}
	if result, ok := resp.Result.(map[string]any); ok {
		if cached, _ := result["cached"].(bool); cached {
			fmt.Fprintln(os.Stderr, "cached delivery; no prompt reinjected")
		}
	}
	return ExitOK
}

// policyAwareFleetCommand reports whether a fleet command selects a consult seat
// or a spawn parent lane, so it gets the loaded relay policy's design-lane
// classifier (hk 4241): spawn, work, delegate and resolve by their --parent or
// --lane, and escalate-author by the job's owner_lane through ConsultSeat.
func policyAwareFleetCommand(command string) bool {
	switch command {
	case "spawn", "work", "delegate", "resolve", "escalate-author":
		return true
	}
	return false
}

// fleetDesignLaneClassifier loads the delivery policy the hub reads, so a CLI
// spawn or resolve classifies design lanes as the hub does (hk 4241). The path
// follows the hub's own rule: env PANEWIRE_DELIVERY_POLICY, "" meaning the
// embedded default. "off" and an unreadable policy return nil, which leaves the
// built-in list in force (fleet.App.designSessionLane).
func fleetDesignLaneClassifier(path string) func(string) bool {
	if path == "off" {
		return nil
	}
	if path == "" {
		path = "default"
	}
	policy, err := loadDeliveryPolicy(path)
	if err != nil {
		slog.Warn("delivery policy unreadable; consult floor uses the built-in design lanes", "err", err)
		return nil
	}
	return consultDesignLanes(policy)
}

func fleetCommand(command string) bool {
	switch command {
	case "spawn", "work", "lead", "reap", "prune", "job-dirs", "done", "escalate", "escalate-author", "restore", "hosts", "profiles", "find", "name-sync", "lanes-missing", "artifacts", "simulate", "plan", "resolve", "preflight", "split-reasons", "_watch", "_spawn-stdin", "_artifact-inventory":
		return true
	}
	return false
}

const promptUsage = `Usage: panewire prompt --from SENDER --to TARGET --file PATH [--uptake tool|status-transition] [--timeout DURATION] [--store-prompt-body] [--directive]

panewire prompt types into a pane on this host's herdr session only; a target
it does not serve there is refused. Answer a job's ESC (a worker on any host or
herdr session) with a lane event to its lane:
  panewire emit --kind lane.event --lane <job> --type order --text ...
and check delivery with:
  panewire inbox status --event-id <id>

` + expectFileContract + `
`

func runPromptCLI(args []string, cfg CLIConfig) int {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprint(os.Stdout, promptUsage)
		return ExitOK
	}
	fs := flag.NewFlagSet("panewire prompt", flag.ContinueOnError)
	fs.SetOutput(os.Stderr)
	sender := fs.String("from", "", "sender provenance")
	target := fs.String("to", "", "recipient target")
	file := fs.String("file", "", "prompt file")
	uptake := fs.String("uptake", "", "uptake mode")
	timeout := fs.Duration("timeout", 2*time.Second, "overall timeout")
	storeBody := fs.Bool("store-prompt-body", false, "opt in to storing prompt body")
	directive := fs.Bool("directive", false, "message for a job's worker: a working target is not refused (hk 3276)")
	if err := fs.Parse(args); err != nil {
		return ExitUsage
	}
	if problem := promptUsageProblem(*sender, *target, *file, *uptake, *timeout); problem != "" {
		fmt.Fprintf(os.Stderr, "panewire prompt: %s\n", problem)
		return ExitConditionInvalid
	}
	path := cfg.SocketPath
	if path == "" {
		path = socketPathFromEnv()
	}
	conn, err := net.Dial("unix", path)
	if err != nil {
		fmt.Fprintf(os.Stderr, "panewired unavailable: %s\n", path)
		return ExitDaemonUnavailable
	}
	defer conn.Close()
	req := localRequest{Op: "prompt", Sender: *sender, Target: *target, Path: *file, Uptake: *uptake, Directive: *directive, StoreBody: *storeBody, TimeoutMS: timeout.Milliseconds()}
	b, _ := json.Marshal(req)
	if _, err = fmt.Fprintf(conn, "%s\n", b); err != nil {
		return ExitDaemonUnavailable
	}
	scan := bufio.NewScanner(conn)
	if !scan.Scan() {
		return ExitDaemonUnavailable
	}
	var resp localResponse
	if json.Unmarshal(scan.Bytes(), &resp) != nil {
		return ExitInternal
	}
	if !resp.OK {
		printRefusal(os.Stderr, "panewire prompt", resp)
		return resp.Code
	}
	return ExitOK
}

// promptUsageProblem names everything wrong with a prompt invocation in one
// line, or returns "" when the flags are usable. A usage error is never silent
// (hk 3733): a call without --from once exited 5 and two replies were lost.
func promptUsageProblem(sender, target, file, uptake string, timeout time.Duration) string {
	var missing, problems []string
	for _, want := range []struct{ value, name string }{
		{sender, "--from (sender provenance)"},
		{target, "--to (recipient target)"},
		{file, "--file (prompt file)"},
	} {
		if want.value == "" {
			missing = append(missing, want.name)
		}
	}
	if len(missing) > 0 {
		problems = append(problems, "missing "+strings.Join(missing, ", "))
	}
	if timeout <= 0 {
		problems = append(problems, "--timeout must be > 0")
	}
	if uptake != "" && uptake != "tool" && uptake != "status-transition" {
		problems = append(problems, "--uptake must be tool or status-transition")
	}
	return strings.Join(problems, "; ")
}

// printRefusal reports a daemon refusal: its error text, or its code when the
// daemon sent none, so a nonzero exit is never silent.
func printRefusal(stderr io.Writer, command string, resp localResponse) {
	if resp.Error != "" {
		fmt.Fprintln(stderr, resp.Error)
		return
	}
	fmt.Fprintf(stderr, "%s: refused (code %d)\n", command, resp.Code)
}

func socketPathFromEnv() string {
	if path := os.Getenv("PANEWIRE_SOCKET"); path != "" {
		return path
	}
	return defaultSocketPath()
}
func Main(args []string) int {
	return MainWithVersion(args, "panewire-dev")
}

// MainWithVersion is called by the command package so release builds can pass
// their ldflags-injected version into both `panewire version` and node hello.
func MainWithVersion(args []string, version string) int {
	// The hidden watchdog child comes first: it reads no configuration and
	// arms nothing else (daemon_watchdog_child.go).
	if len(args) > 0 && args[0] == daemonWatchdogCommand {
		return runDaemonWatchdogChild(args[1:])
	}
	if rc, handled := artifactHookSupervisor(args, os.Stdout); handled {
		return rc
	}
	if version == "" || !hubVersionPattern.MatchString(version) {
		version = "panewire-dev"
	}
	fleet.BuildVersion = version
	if len(args) > 0 && (args[0] == "version" || args[0] == "--version") {
		if len(args) == 2 && args[0] == "version" && args[1] == "--json" {
			return printVersionJSON(version)
		}
		if len(args) != 1 {
			return ExitUsage
		}
		fmt.Fprintln(os.Stdout, version)
		return ExitOK
	}
	if len(args) > 0 && args[0] == "daemon" {
		return runWithCrashReporting("panewire", version, func() int {
			return runDaemonCLIWithDeps(args[1:], daemonCLIDeps{Version: version})
		})
	}
	if len(args) > 0 && args[0] == "hub" {
		return runWithCrashReporting("panewire", version, func() int { return runHubCLI(args[1:]) })
	}
	return RunCLI(args, CLIConfig{})
}

type daemonCLIDeps struct {
	HTTPClient            *http.Client
	AllowInsecureForTests bool
	SchemaCommand         []string
	Logger                *slog.Logger
	Version               string
}

func runDaemonCLI(args []string) int {
	return runDaemonCLIWithDeps(args, daemonCLIDeps{})
}

func runDaemonCLIWithDeps(args []string, deps daemonCLIDeps) int {
	d, code, err := newDaemonForCLI(args, deps)
	if err != nil {
		fmt.Fprintln(os.Stderr, "daemon configuration rejected:", err)
		return code
	}
	// Set here and nowhere else: a Daemon a test starts must not run the test
	// binary as its watchdog.
	d.watchdog = daemonWatchdogStarter(runtime.GOOS, os.Getenv(daemonWatchdogEnv), newDaemonWatchdogDeps(d.cfg.Logger))
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := d.Start(ctx); err != nil {
		_ = d.Stop()
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, errDaemonAlreadyRunning) {
			return ExitFailure
		}
		return ExitInternal
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	<-signals
	_ = d.Stop()
	return ExitOK
}

// newDaemonForCLI keeps daemon assembly independently testable: the production
// entrypoint passes no dependencies, while fixtures can use an httptest client
// and an explicitly permitted HTTP endpoint without weakening production TLS.
func newDaemonForCLI(args []string, deps daemonCLIDeps) (*Daemon, int, error) {
	fs := flag.NewFlagSet("panewire daemon", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	socket := fs.String("socket", socketPathFromEnv(), "local daemon socket")
	herdr := fs.String("herdr-socket", "", "herdr socket")
	db := fs.String("db", "", "SQLite path")
	inbox := fs.String("inbox-root", "", "inbox root")
	storeBody := fs.Bool("store-prompt-body", false, "opt in to storing prompt bodies")
	var hubURLs hubURLValues
	fs.Var(&hubURLs, "hub-url", "repeatable optional WSS hub base URL (first is preferred)")
	hubTokenEnv := fs.String("hub-token-env", "", "optional mode-0600 HUB_MACHINE_ID/HUB_TOKEN env file")
	hubCFEnv := fs.String("hub-cf-env", "", "optional mode-0600 CF_ACCESS_CLIENT_ID/CF_ACCESS_CLIENT_SECRET env file")
	hubAccepting := fs.Bool("hub-accepting", false, "advertise readiness for paper or standby jobs to the hub")
	hubJobsRoot := fs.String("hub-jobs-root", "", "local inbox root containing jobs/*/events for metadata-only heartbeats")
	quotaStopAct := fs.Bool("quota-stop-act", false, "enable quota-stop actions (default shadow)")
	quotaPoolReconcile := fs.Bool("quota-pool-reconcile", false, "reconcile local quota_pool ledger against Herdr agents (opt-in)")
	idleWakeSettle := fs.Duration("idle-wake-settle", defaultIdleWakeSettle, "stable idle/done interval before owner notification")
	stallSafetyLimit := fs.Duration("stall-safety-limit", 30*time.Minute, "inactive time before examining an active job")
	stallExitAfter := fs.Duration("stall-exit-after", 10*time.Minute, "Store lock hold duration before dumping goroutines and exiting for restart (0 = off)")
	stallDesignLane := fs.String("stall-design-lane", defaultStallDesignLane, "lane an unrecognised stall is sent to; see docs/config.md")
	failoverWakeOn := fs.String("failover-wake-on", "", "fixed failover machine ID that may receive one Wake-on-LAN packet")
	failoverWakeMAC := fs.String("failover-wake-mac", "", "fixed Wake-on-LAN MAC address for --failover-wake-on")
	statePublish := fs.Bool("state-publish", false, "publish this host's fleet state (quota for --state-quota-pools) to the hub; see docs/fleet-state.md")
	stateQuotaPools := fs.String("state-quota-pools", "", "comma-separated native quota pools this host measures; requires --state-publish")
	stateQuotaInterval := fs.Duration("state-quota-interval", defaultFleetQuotaInterval, "how often to refresh and publish --state-quota-pools")
	taskPaneSweepInterval := fs.Duration("task-pane-sweep-interval", defaultTaskPaneSweepInterval, "how often the node closes worker panes whose hk task is merged, done or dropped (0 = off); see docs/pane-sweep.md")
	taskPaneSweepGrace := fs.Duration("task-pane-sweep-grace", fleet.DefaultPaneSweepGrace, "how long a pane must have stayed not working before the sweep closes it")
	checksConfig := fs.String("checks-config", "", "explicit local hub check JSON configuration")
	stallDetect := fs.Bool("stall-detect", false, "observe worker panes for stalls; records only")
	stallNotify := fs.Bool("stall-detect-notify", false, "emit lane notifications for stall incidents (default off: shadow)")
	stallHarness := fs.String("stall-detect-harness", "devin", "comma-separated harness families to observe (empty = all)")
	stallPoll := fs.Duration("stall-detect-poll", defaultStallPollInterval, "periodic pane read interval")
	if fs.Parse(args) != nil {
		return nil, ExitUsage, fmt.Errorf("invalid daemon flags")
	}
	// The daemon takes flags only: `panewire daemon status` once started a
	// second daemon on the live socket and database because the word "status"
	// was silently ignored (hk 8769). Refuse before any state is touched.
	if fs.NArg() > 0 {
		return nil, ExitUsage, fmt.Errorf("unexpected argument %q: panewire daemon takes flags only and has no subcommands", fs.Arg(0))
	}
	if *stallSafetyLimit <= 0 {
		return nil, ExitConditionInvalid, fmt.Errorf("stall safety limit must be positive")
	}
	if *stallExitAfter < 0 {
		return nil, ExitConditionInvalid, fmt.Errorf("--stall-exit-after must be non-negative")
	}
	if !LaneNamePattern.MatchString(*stallDesignLane) {
		return nil, ExitConditionInvalid, fmt.Errorf("stall design lane %q is not a lane name", *stallDesignLane)
	}
	wakeOnSet, wakeMACSet := false, false
	fs.Visit(func(item *flag.Flag) {
		switch item.Name {
		case "failover-wake-on":
			wakeOnSet = true
		case "failover-wake-mac":
			wakeMACSet = true
		}
	})
	if wakeOnSet != wakeMACSet || (wakeOnSet && (*failoverWakeOn == "" || *failoverWakeMAC == "")) {
		return nil, ExitConditionInvalid, fmt.Errorf("failover wake requires both --failover-wake-on and --failover-wake-mac")
	}
	cfg := Config{
		SocketPath:          *socket,
		HerdrSocket:         *herdr,
		DBPath:              *db,
		InboxRoot:           *inbox,
		StorePromptBody:     *storeBody,
		IdleWakeSettle:      *idleWakeSettle,
		StallSafetyLimit:    *stallSafetyLimit,
		StoreStallExitAfter: *stallExitAfter,
		StallDesignLane:     *stallDesignLane,
		QuotaStopAct:        *quotaStopAct,
		Logging:             LoggingConfig{StorePromptBody: *storeBody},
		SchemaCommand:       deps.SchemaCommand,
		Logger:              deps.Logger,
	}
	if *stallDetect {
		var harnesses []string
		for _, family := range strings.Split(*stallHarness, ",") {
			if family = strings.TrimSpace(family); family != "" {
				harnesses = append(harnesses, family)
			}
		}
		if *stallPoll <= 0 {
			return nil, ExitConditionInvalid, fmt.Errorf("stall-detect poll interval must be positive")
		}
		cfg.StallDetect = StallDetectConfig{Enabled: true, Notify: *stallNotify, Harnesses: harnesses, PollInterval: *stallPoll}
	}
	var hubClient *HubClient
	if hubFlagsProvided(args) {
		if *idleWakeSettle <= 0 {
			return nil, ExitConditionInvalid, fmt.Errorf("idle-wake settle must be positive")
		}
		if len(hubURLs) == 0 || *hubTokenEnv == "" {
			return nil, ExitConditionInvalid, fmt.Errorf("hub requires both --hub-url and --hub-token-env")
		}
		var checks []HubCheck
		if *checksConfig != "" {
			loadedChecks, err := LoadHubChecksConfig(*checksConfig)
			if err != nil {
				return nil, ExitConditionInvalid, fmt.Errorf("checks config is invalid")
			}
			checks = loadedChecks
		}
		configuredHub, err := buildHubDaemonClient(strings.Join(hubURLs, ","), *hubTokenEnv, *hubCFEnv, checks, *hubAccepting, *failoverWakeOn, *failoverWakeMAC, deps)
		if err != nil {
			return nil, ExitConditionInvalid, err
		}
		configuredHub.jobsInboxRoot = *hubJobsRoot
		pools, valid := parseFleetQuotaPools(*stateQuotaPools)
		if !valid || (len(pools) > 0 && !*statePublish) || *stateQuotaInterval < 10*time.Second {
			return nil, ExitConditionInvalid, fmt.Errorf("state publishing flags are invalid")
		}
		configuredHub.statePublish, configuredHub.stateQuotaPools, configuredHub.stateQuotaInterval = *statePublish, pools, *stateQuotaInterval
		if *taskPaneSweepInterval < 0 || (*taskPaneSweepInterval > 0 && *taskPaneSweepInterval < minTaskPaneSweepInterval) || *taskPaneSweepGrace < 0 {
			return nil, ExitConditionInvalid, fmt.Errorf("task pane sweep flags are invalid")
		}
		configuredHub.taskPaneSweepInterval, configuredHub.taskPaneSweepGrace = *taskPaneSweepInterval, *taskPaneSweepGrace
		configuredHub.quotaPoolReconcile = *quotaPoolReconcile
		hubClient = configuredHub
		cfg.Hub = HubDaemonConfig{Enabled: true, Client: hubClient}
	}
	if hubClient != nil && hubClient.jobsInboxRoot == "" {
		// Reuse the daemon's already-authorized local inbox when available; the
		// explicit hub flag remains useful for a dedicated jobs tree.
		hubClient.jobsInboxRoot = cfg.InboxRoot
	}
	return NewDaemon(cfg), ExitOK, nil
}

type hubURLValues []string

func (values *hubURLValues) String() string { return strings.Join(*values, ",") }
func (values *hubURLValues) Set(raw string) error {
	for _, value := range strings.Split(raw, ",") {
		value = strings.TrimSpace(value)
		if value == "" {
			return fmt.Errorf("hub URL is required")
		}
		*values = append(*values, value)
	}
	return nil
}

func hubFlagsProvided(args []string) bool {
	for _, name := range []string{"hub-url", "hub-token-env", "hub-cf-env", "hub-accepting", "hub-jobs-root", "idle-wake-settle", "quota-stop-act", "failover-wake-on", "failover-wake-mac", "checks-config", "state-publish", "state-quota-pools", "state-quota-interval", "task-pane-sweep-interval", "task-pane-sweep-grace", "quota-pool-reconcile"} {
		flagName := "--" + name
		for _, arg := range args {
			if arg == flagName || strings.HasPrefix(arg, flagName+"=") {
				return true
			}
		}
	}
	return false
}

func joinArgs(a []string) string { return strings.Join(a, " ") }

var _ = joinArgs

// hookStdin is stdin when something is piped into the command, as a hook's input
// is, and nil when stdin is a terminal, which would block a read.
func hookStdin(stdin *os.File) io.Reader {
	if info, err := stdin.Stat(); err != nil || info.Mode()&os.ModeCharDevice != 0 {
		return nil
	}
	return stdin
}
