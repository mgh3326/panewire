package panewire

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"sort"
	"strings"
	"time"
)

const (
	hubReadyNodesPath    = "/v1/hub/ready-nodes"
	hubReadyHealthURL    = "http://127.0.0.1:9377/healthz"
	hubReadyInterval     = 5 * time.Second
	hubReadyHealthChecks = 6
	hubReadyNodeWindow   = 10 * time.Minute
)

type hubReadyNodes struct {
	Missing []string `json:"missing"`
}

// saveStopNodes checkpoints the pre-stop session evidence before redialNodes
// disconnects the peers. Reconnecting nodes cannot change the stored cohort.
func (h *HubServer) saveStopNodes() error {
	h.mu.Lock()
	now := h.now().UTC()
	seen := make(map[string]time.Time, len(h.nodes))
	for machine, record := range h.nodes {
		lastSeen := record.lastPing
		if !lastSeen.IsZero() {
			// A connected interval ends at stop, disconnect, or the
			// freshness deadline, whichever applies first.
			end := now
			if record.state != "connected" {
				end = record.stateSince
			}
			freshUntil := record.lastPing.Add(h.staleAfter)
			if freshUntil.Before(end) {
				end = freshUntil
			}
			if end.After(lastSeen) {
				lastSeen = end
			}
		}
		if !lastSeen.Before(now.Add(-hubReadyNodeWindow)) && !lastSeen.After(now) {
			seen[machine] = lastSeen
		}
	}
	h.mu.Unlock()

	s := h.inbox.store
	ctx, cancel := s.op(context.Background())
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "DELETE FROM hub_stop_nodes"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.q("INSERT INTO hub_stop_nodes (machine_id, last_seen) VALUES ('', ?)"), now.UnixNano()); err != nil {
		return err
	}
	for machine, lastSeen := range seen {
		if _, err := tx.ExecContext(ctx, s.q("INSERT INTO hub_stop_nodes (machine_id, last_seen) VALUES (?, ?)"), machine, lastSeen.UnixNano()); err != nil {
			return err
		}
	}
	return tx.Commit()
}

func (h *HubServer) handleReadyNodes(w http.ResponseWriter, r *http.Request) {
	if !h.authorizeOperator(r) {
		hubUnauthorized(w)
		return
	}
	if !h.stopNodesValid || h.inbox == nil || !h.inbox.store.stopNodesReadable(r.Context()) {
		http.Error(w, "stop nodes unavailable", http.StatusServiceUnavailable)
		return
	}
	missing := []string{}
	h.mu.Lock()
	now := h.now().UTC()
	for _, machine := range h.stopNodes {
		record := h.nodes[machine]
		if record == nil || record.agent == nil || record.state != "connected" || now.Sub(record.lastPing) >= h.staleAfter {
			missing = append(missing, machine)
		}
	}
	h.mu.Unlock()
	sort.Strings(missing)
	writeJSON(w, http.StatusOK, hubReadyNodes{Missing: missing})
}

// stopNodesReadable checks the same store the startup cohort came from.
func (s *laneInboxStore) stopNodesReadable(parent context.Context) bool {
	ctx, cancel := s.op(parent)
	defer cancel()
	var marker int64
	return s.db.QueryRowContext(ctx, "SELECT last_seen FROM hub_stop_nodes WHERE machine_id = ''").Scan(&marker) == nil
}

// loadStopNodes consumes the previous checkpoint and records this instance as
// running in one transaction. A running marker left by a crash or failed save
// must never be interpreted as an empty successful checkpoint. The empty key
// cannot be a machine ID. No rows at all indicates the legacy bootstrap.
func (h *HubServer) loadStopNodes(parent context.Context) error {
	s := h.inbox.store
	ctx, cancel := s.op(parent)
	defer cancel()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, "SELECT machine_id, last_seen FROM hub_stop_nodes")
	if err != nil {
		return err
	}
	defer rows.Close()
	legacy, complete := true, false
	var machines []string
	for rows.Next() {
		var machine string
		var lastSeen int64
		if err := rows.Scan(&machine, &lastSeen); err != nil {
			return err
		}
		legacy = false
		if machine == "" {
			complete = lastSeen != 0
		} else {
			machines = append(machines, machine)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "DELETE FROM hub_stop_nodes"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO hub_stop_nodes (machine_id, last_seen) VALUES ('', 0)"); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	h.stopNodes, h.stopNodesValid = machines, legacy || complete
	return nil
}

func readHubReadyNodes(ctx context.Context, client *hubOperatorClient) ([]string, error) {
	response, err := client.do(ctx, http.MethodGet, hubReadyNodesPath, nil, nil)
	if err != nil {
		return nil, errors.New("hub unavailable")
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("hub returned HTTP %d", response.StatusCode)
	}
	var state hubReadyNodes
	decoder := json.NewDecoder(response.Body)
	if decoder.Decode(&state) != nil || decoder.Decode(new(json.RawMessage)) != io.EOF || state.Missing == nil {
		return nil, errors.New("invalid hub response")
	}
	for _, machine := range state.Missing {
		if !machineIDPattern.MatchString(machine) {
			return nil, errors.New("invalid hub node")
		}
	}
	return state.Missing, nil
}

func runHubReadyPlan(ctx context.Context) (string, error) {
	path, err := os.Executable()
	if err != nil {
		return "", err
	}
	cmd := exec.CommandContext(ctx, path, "plan", "--grade", "B", "--t", "T2", "--role", "implementer", "--json")
	output, runErr := cmd.Output()
	var plan struct {
		Outcome string `json:"outcome_code"`
	}
	var exitErr *exec.ExitError
	if (runErr != nil && !errors.As(runErr, &exitErr)) ||
		json.Unmarshal(output, &plan) != nil || plan.Outcome == "" ||
		(plan.Outcome == "ADMITTED") != (runErr == nil) {
		return "", errors.New("placement plan unreadable")
	}
	return plan.Outcome, nil
}

func runHubReadyCLI(args []string, stdout, stderr io.Writer, deps hubCLIDeps, interval time.Duration, healthURL string, plan func(context.Context) (string, error)) int {
	flags := flag.NewFlagSet("panewire hub ready", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	timeout := flags.Duration("timeout", 3*time.Minute, "readiness deadline")
	asJSON := flags.Bool("json", false, "print readiness as JSON")
	if flags.Parse(args) != nil || flags.NArg() != 0 || *timeout <= 0 {
		return writeHubCLIUsage(stderr, "hub ready: invalid arguments", "Usage: panewire hub ready [--timeout 3m] [--json]")
	}
	client, err := newConfiguredHubOperatorClient(deps)
	if err != nil {
		fmt.Fprintln(stderr, "hub ready:", err)
		return ExitFailure
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()

	missing, err := waitHubReady(ctx, client, interval, healthURL, plan)
	if err != nil {
		fmt.Fprintln(stderr, "hub ready:", err)
		return ExitFailure
	}
	ready := len(missing) == 0
	if *asJSON {
		err = json.NewEncoder(stdout).Encode(struct {
			Ready   bool     `json:"ready"`
			Missing []string `json:"missing"`
		}{ready, missing})
	} else if ready {
		_, err = fmt.Fprintln(stdout, "ready")
	} else {
		_, err = fmt.Fprintln(stdout, strings.Join(missing, " "))
	}
	if err != nil {
		return ExitFailure
	}
	if !ready {
		return ExitTimeout
	}
	return ExitOK
}

func waitHubReady(ctx context.Context, client *hubOperatorClient, interval time.Duration, healthURL string, plan func(context.Context) (string, error)) ([]string, error) {
	health := &http.Client{
		Timeout:       interval,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	streak := 0
	var hosts []string
	var placement string
	for {
		current, err := readHubReadyNodes(ctx, client)
		if err != nil {
			if ctx.Err() != nil && hosts != nil {
				break
			}
			return nil, err
		}
		hosts = current
		request, err := http.NewRequestWithContext(ctx, http.MethodGet, healthURL, nil)
		if err != nil {
			return nil, err
		}
		streak = checkHubReadyHealth(health, request, streak)
		if streak >= hubReadyHealthChecks {
			outcome, err := plan(ctx)
			if ctx.Err() != nil {
				if placement == "ADMITTED" && len(hosts) == 0 {
					placement = ""
				}
				break
			}
			if err != nil {
				return nil, err
			}
			placement = outcome
			if placement == "ADMITTED" && len(hosts) == 0 {
				// A plan can take time, so check for peers again before passing.
				current, err = readHubReadyNodes(ctx, client)
				if ctx.Err() != nil {
					placement = ""
					break
				}
				if err != nil {
					return nil, err
				}
				hosts = current
				if len(hosts) == 0 {
					return []string{}, nil
				}
			}
		}
		timer := time.NewTimer(interval)
		select {
		case <-timer.C:
			continue
		case <-ctx.Done():
			timer.Stop()
		}
		break
	}
	missing := []string{}
	if streak < hubReadyHealthChecks {
		missing = append(missing, "healthz")
	} else if placement != "ADMITTED" {
		if placement == "" {
			placement = "PENDING"
		}
		missing = append(missing, "placement:"+placement)
	}
	if len(hosts) != 0 {
		missing = append(missing, "nodes:"+strings.Join(hosts, ","))
	}
	return missing, nil
}

func checkHubReadyHealth(client *http.Client, request *http.Request, streak int) int {
	response, err := client.Do(request)
	if err != nil {
		return 0
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return 0
	}
	return streak + 1
}
