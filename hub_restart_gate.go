package panewire

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strings"
	"time"
)

const (
	hubRestartGatePath       = "/v1/hub/restart-gate"
	restartGateReviewerLimit = 15 * time.Minute
	restartGatePhaseEarly    = "early"
	restartGatePhaseLocked   = "locked"
)

func validRestartGatePhase(phase string) bool {
	return phase == restartGatePhaseEarly || phase == restartGatePhaseLocked
}

type restartGateSpawn struct {
	RequestID string    `json:"request_id"`
	Job       string    `json:"job"`
	Host      string    `json:"host"`
	State     string    `json:"state"`
	Deadline  time.Time `json:"deadline"`
}

type restartGateReviewer struct {
	Job        string `json:"job"`
	Host       string `json:"host"`
	AgeSeconds *int64 `json:"age_seconds"`
}

type restartGateResult struct {
	Decision        string                `json:"decision"`
	Reason          string                `json:"reason,omitempty"`
	ExecutingSpawns []restartGateSpawn    `json:"executing_spawns"`
	LiveReviewers   []restartGateReviewer `json:"live_reviewers"`
	OverdueReviewer []restartGateReviewer `json:"overdue_reviewer"`
	UnreportedNodes []string              `json:"unreported_nodes"`
	Offline         []string              `json:"offline"`
}

func (h *HubServer) handleRestartGate(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeOperator(r) {
		hubUnauthorized(w)
		return
	}
	operation := r.URL.Query().Get("operation")
	phase := r.URL.Query().Get("phase")
	if phase == "" {
		phase = restartGatePhaseLocked
	}
	if r.Method == http.MethodPost && !hubDeployOperationID.MatchString(operation) {
		http.Error(w, "invalid operation", http.StatusBadRequest)
		return
	}
	if r.Method == http.MethodPost && !validRestartGatePhase(phase) {
		http.Error(w, "invalid phase", http.StatusBadRequest)
		return
	}
	if h.inbox == nil {
		http.Error(w, "spawn operations unavailable", http.StatusServiceUnavailable)
		return
	}
	now := h.now().UTC()
	spawns, err := h.inbox.store.restartGateSpawns(r.Context(), now)
	if err != nil {
		http.Error(w, "spawn operations unavailable", http.StatusServiceUnavailable)
		return
	}
	result := restartGateResult{
		Decision:        "go",
		ExecutingSpawns: spawns,
		LiveReviewers:   []restartGateReviewer{},
		OverdueReviewer: []restartGateReviewer{},
		UnreportedNodes: []string{},
		Offline:         []string{},
	}
	var reviewers []restartGateReviewerState
	result.UnreportedNodes, result.Offline, reviewers = h.restartGateSnapshot(now)
	for _, job := range reviewers {
		if job.overdue {
			result.OverdueReviewer = append(result.OverdueReviewer, job.reviewer)
		} else {
			result.LiveReviewers = append(result.LiveReviewers, job.reviewer)
		}
	}
	if len(result.UnreportedNodes) != 0 {
		result.Decision = "wait"
		result.Reason = "nodes_unreported"
	} else if len(result.ExecutingSpawns) != 0 || len(result.LiveReviewers) != 0 {
		result.Decision = "wait"
	}
	if r.Method == http.MethodPost && phase == restartGatePhaseLocked && result.Decision == "go" {
		if err := h.captureDeployInstance(r.Context(), operation); err != nil {
			http.Error(w, "cannot capture running instance", http.StatusServiceUnavailable)
			return
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func (s *laneInboxStore) restartGateSpawns(parent context.Context, now time.Time) ([]restartGateSpawn, error) {
	ctx, done := s.op(parent)
	defer done()
	// An accepted operation can be in placement without a node binding.
	// A parked operation becomes eligible again when its next check is due.
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+spawnTaskColumns+` FROM spawn_operations
		WHERE deadline_ms>? AND status NOT IN (`+spawnQueueExcludedStatuses+`,'waiting','staged')
		AND (status<>'accepted' OR next_check_ms<=?)
		ORDER BY request_id`), now.UnixMilli(), now.UnixMilli())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	spawns := []restartGateSpawn{}
	for rows.Next() {
		task, err := scanSpawnTask(rows)
		if err != nil {
			return nil, err
		}
		spawns = append(spawns, restartGateSpawn{
			RequestID: task.Request.RequestID, Job: task.Job, Host: spawnTaskHost(task),
			State: task.Status, Deadline: task.Deadline.UTC(),
		})
	}
	return spawns, rows.Err()
}

type restartGateReviewerState struct {
	reviewer restartGateReviewer
	overdue  bool
}

// restartGateSnapshot reads node report state and reviewer jobs under one
// lock so a registration or report update cannot split the gate's view.
func (h *HubServer) restartGateSnapshot(now time.Time) (unreported, offline []string, reviewers []restartGateReviewerState) {
	auth := h.auth.Load()
	h.mu.Lock()
	defer h.mu.Unlock()
	unreported, offline = h.drainWakeNodeReportStatusLocked(auth)
	reviewers = h.restartGateReviewersLocked(now)
	return unreported, offline, reviewers
}

func (h *HubServer) restartGateReviewersLocked(now time.Time) []restartGateReviewerState {
	var reviewers []restartGateReviewerState
	seen := make(map[string]struct{}, len(h.jobs))
	for _, job := range h.jobs {
		if hubJobState(job) != "active" || h.jobRecordStaleLocked(job, now) {
			continue
		}
		if !isRestartGateReviewer(job.HubActiveJob) {
			continue
		}
		seen[job.JobID] = struct{}{}
		reviewers = append(reviewers, restartGateReviewerFor(job.HubActiveJob, job.Node, now))
	}
	for machineID, node := range h.nodes {
		if node.state != "connected" || !node.activeReported {
			continue
		}
		for jobID, active := range node.activeJobs {
			if _, indexed := h.jobs[jobID]; indexed {
				continue
			}
			if _, alreadySeen := seen[jobID]; alreadySeen || !isRestartGateReviewer(active) {
				continue
			}
			seen[jobID] = struct{}{}
			reviewers = append(reviewers, restartGateReviewerFor(active, machineID, now))
		}
	}
	sort.Slice(reviewers, func(i, j int) bool { return reviewers[i].reviewer.Job < reviewers[j].reviewer.Job })
	return reviewers
}

func isRestartGateReviewer(job HubActiveJob) bool {
	return job.Role == reviewerRole || strings.HasPrefix(job.AgentLabel, "mwr-") || strings.HasPrefix(job.JobID, "mwr-")
}

func restartGateReviewerFor(job HubActiveJob, host string, now time.Time) restartGateReviewerState {
	state := restartGateReviewerState{reviewer: restartGateReviewer{Job: job.JobID, Host: host}}
	if started, err := time.Parse(time.RFC3339, job.StartedAt); err == nil {
		age := max(now.Sub(started), 0)
		seconds := int64(age / time.Second)
		state.reviewer.AgeSeconds = &seconds
		state.overdue = age > restartGateReviewerLimit
	}
	return state
}

func runHubRestartGateCLI(args []string, stdout, stderr io.Writer, deps hubCLIDeps) int {
	flags := flag.NewFlagSet("panewire hub restart-gate", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	asJSON := flags.Bool("json", false, "write the decision and blocking items as JSON")
	operation := flags.String("operation", "", "deploy operation ID")
	phase := flags.String("phase", restartGatePhaseLocked, "restart gate phase: early (read-only) or locked")
	parseErr := flags.Parse(args)
	var strict bool
	flags.Visit(func(f *flag.Flag) { strict = strict || f.Name == "operation" })
	if parseErr != nil || flags.NArg() != 0 || (strict && !hubDeployOperationID.MatchString(*operation)) || !validRestartGatePhase(*phase) {
		return writeHubCLIUsage(stderr, "hub restart-gate: invalid arguments", "Usage: panewire hub restart-gate [--json] [--operation ID] [--phase early|locked]")
	}
	result, err := readHubRestartGate(deps, *operation, *phase)
	if err != nil {
		fmt.Fprintln(stderr, "hub restart-gate:", err)
		return ExitFailure
	}
	if *asJSON {
		err = json.NewEncoder(stdout).Encode(result)
	} else {
		err = printHubRestartGate(stdout, result)
	}
	if err != nil {
		fmt.Fprintln(stderr, "hub restart-gate: cannot write decision")
		return ExitFailure
	}
	if result.Decision == "wait" {
		return ExitTimeout
	}
	return ExitOK
}

func readHubRestartGate(deps hubCLIDeps, operation, phase string) (restartGateResult, error) {
	var result restartGateResult
	client, err := newConfiguredHubOperatorClient(deps)
	if err != nil {
		return result, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), hubOperatorClientTimeout)
	defer cancel()
	method := http.MethodGet
	var query url.Values
	if operation != "" {
		method = http.MethodPost
		query = url.Values{"operation": {operation}, "phase": {phase}}
	}
	response, err := client.do(ctx, method, hubRestartGatePath, query, nil)
	if err != nil {
		return result, fmt.Errorf("hub unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return result, fmt.Errorf("hub returned HTTP %d", response.StatusCode)
	}
	decoder := json.NewDecoder(response.Body)
	if decoder.Decode(&result) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF ||
		result.ExecutingSpawns == nil || result.LiveReviewers == nil || result.OverdueReviewer == nil ||
		result.UnreportedNodes == nil || result.Offline == nil {
		return result, fmt.Errorf("invalid hub response")
	}
	wait := len(result.ExecutingSpawns) != 0 || len(result.LiveReviewers) != 0 || len(result.UnreportedNodes) != 0
	if (wait && result.Decision != "wait") || (!wait && result.Decision != "go") {
		return result, fmt.Errorf("invalid hub decision")
	}
	if (len(result.UnreportedNodes) != 0 && result.Reason != "nodes_unreported") ||
		(len(result.UnreportedNodes) == 0 && result.Reason != "") {
		return result, fmt.Errorf("invalid hub decision reason")
	}
	return result, nil
}

func printHubRestartGate(out io.Writer, result restartGateResult) error {
	var text strings.Builder
	fmt.Fprintln(&text, result.Decision)
	if result.Reason != "" {
		fmt.Fprintf(&text, "reason=%q\n", result.Reason)
	}
	for _, node := range result.UnreportedNodes {
		fmt.Fprintf(&text, "unreported_node machine=%q\n", node)
	}
	for _, node := range result.Offline {
		fmt.Fprintf(&text, "offline machine=%q\n", node)
	}
	for _, spawn := range result.ExecutingSpawns {
		fmt.Fprintf(&text, "executing_spawn request_id=%q job=%q host=%q state=%q deadline=%s\n",
			spawn.RequestID, spawn.Job, spawn.Host, spawn.State, spawn.Deadline.Format(time.RFC3339Nano))
	}
	for _, group := range []struct {
		kind string
		jobs []restartGateReviewer
	}{{"live_reviewer", result.LiveReviewers}, {"overdue_reviewer", result.OverdueReviewer}} {
		for _, job := range group.jobs {
			age := "unknown"
			if job.AgeSeconds != nil {
				age = fmt.Sprintf("%ds", *job.AgeSeconds)
			}
			fmt.Fprintf(&text, "%s job=%q host=%q age=%s\n", group.kind, job.Job, job.Host, age)
		}
	}
	_, err := io.WriteString(out, text.String())
	return err
}

func newConfiguredHubOperatorClient(deps hubCLIDeps) (*hubOperatorClient, error) {
	token, err := loadHubTokenEnv(os.Getenv("PANEWIRE_HUB_TOKEN_ENV"))
	if err != nil || token.MachineID != hubOperatorMachineID {
		return nil, fmt.Errorf("invalid operator token configuration")
	}
	var cf hubCFAccessEnv
	if path := os.Getenv("PANEWIRE_HUB_CF_ENV"); path != "" {
		if cf, err = loadHubCFAccessEnv(path); err != nil {
			return nil, fmt.Errorf("invalid Cloudflare Access configuration")
		}
	}
	client, err := newHubOperatorClient(os.Getenv("PANEWIRE_HUB_URL"), token.Token, cf, deps, hubOperatorClientTimeout)
	if err != nil {
		return nil, fmt.Errorf("invalid hub URL configuration")
	}
	return client, nil
}
