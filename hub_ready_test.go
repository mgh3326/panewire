package panewire

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestHubReady(t *testing.T) {
	for _, tc := range []struct {
		name        string
		flap        bool
		blockSecond bool
		unreadable  bool
		hosts       []string
		outcome     string
		code        int
		text        string
	}{
		{name: "flapping then steady", flap: true, outcome: "ADMITTED", code: ExitOK, text: `"ready":true`},
		{name: "expected node missing", hosts: []string{"node-a"}, outcome: "ADMITTED", code: ExitTimeout, text: "nodes:node-a"},
		{name: "keep completed refusal at deadline", blockSecond: true, outcome: "NO_ELIGIBLE_HOST", code: ExitTimeout, text: "placement:NO_ELIGIBLE_HOST"},
		{name: "unreadable hub", unreadable: true, code: ExitFailure, text: "HTTP 503"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var checks atomic.Int32
			mux := http.NewServeMux()
			mux.HandleFunc("GET "+hubReadyNodesPath, func(w http.ResponseWriter, r *http.Request) {
				if r.Header.Get("Authorization") != "Bearer "+t441OperatorToken {
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				if tc.unreadable {
					http.Error(w, "unavailable", http.StatusServiceUnavailable)
					return
				}
				writeJSON(w, http.StatusOK, hubReadyNodes{Missing: append([]string{}, tc.hosts...)})
			})
			mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
				if checks.Add(1) == 3 && tc.flap {
					http.Error(w, "unhealthy", http.StatusServiceUnavailable)
				}
			})
			server := httptest.NewServer(mux)
			defer server.Close()

			token, cf := t441Envs(t)
			t.Setenv("PANEWIRE_HUB_TOKEN_ENV", token)
			t.Setenv("PANEWIRE_HUB_CF_ENV", cf)
			t.Setenv("PANEWIRE_HUB_URL", server.URL)
			var stdout, stderr bytes.Buffer
			calls := 0
			plan := func(ctx context.Context) (string, error) {
				calls++
				if tc.blockSecond && calls > 1 {
					<-ctx.Done()
					return "", ctx.Err()
				}
				return tc.outcome, nil
			}
			rc := runHubReadyCLI([]string{"--timeout", "1500ms", "--json"}, &stdout, &stderr, t441Deps(server), 5*time.Millisecond, server.URL+"/healthz", plan)
			if rc != tc.code || !strings.Contains(stdout.String()+stderr.String(), tc.text) {
				t.Fatalf("exit=%d want=%d, stdout=%q stderr=%q", rc, tc.code, stdout.String(), stderr.String())
			}
			if tc.flap && checks.Load() != 9 {
				t.Fatalf("health probes=%d, want 2 OK, 1 failure, then 6 consecutive OK", checks.Load())
			}
		})
	}
}

func TestHubReadyStopNodesSurviveReopen(t *testing.T) {
	stoppedAt := time.Date(2026, 12, 1, 1, 0, 0, 0, time.UTC)
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	oldHub := drainHubWithStore(t, path, func() time.Time { return stoppedAt })
	if err := oldHub.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	oldHub.nodes["recent"] = &hubNodeRecord{state: "disconnected", lastPing: stoppedAt.Add(-10*time.Minute - 5*time.Second), stateSince: stoppedAt.Add(-10*time.Minute + 5*time.Second)}
	oldHub.nodes["expired"] = &hubNodeRecord{state: "stale", lastPing: stoppedAt.Add(-11 * time.Minute), stateSince: stoppedAt.Add(-9 * time.Minute)}
	oldHub.nodes["boundary"] = &hubNodeRecord{state: "stale", lastPing: stoppedAt.Add(-10 * time.Minute)}
	// Exercise the real drain checkpoint; these fixtures have no sockets to close.
	oldHub.Drain(time.Second)
	if err := oldHub.Close(); err != nil {
		t.Fatal(err)
	}

	now := stoppedAt.Add(time.Minute)
	newHub := drainHubWithStore(t, path, func() time.Time { return now })
	if err := newHub.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(newHub.Handler())
	defer server.Close()
	client, err := newHubOperatorClient(server.URL, t14OperatorToken, hubCFAccessEnv{}, t441Deps(server), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	missing, err := readHubReadyNodes(t.Context(), client)
	if err != nil || !slices.Equal(missing, []string{"boundary", "recent"}) {
		t.Fatalf("missing=%v, error=%v", missing, err)
	}
	newHub.mu.Lock()
	for _, machine := range []string{"boundary", "recent"} {
		newHub.nodes[machine] = &hubNodeRecord{state: "connected", agent: &hubAgent{}, lastPing: now}
	}
	newHub.mu.Unlock()
	missing, err = readHubReadyNodes(t.Context(), client)
	if err != nil || len(missing) != 0 {
		t.Fatalf("after reconnect, missing=%v error=%v", missing, err)
	}
}

func TestHubReadyRefusalThenAdmissionDeadlineReportsPending(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	t.Cleanup(server.Close)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	planned := 0
	missing, err := waitHubReady(ctx, 10*time.Millisecond, server.URL, func(context.Context) (string, error) {
		planned++
		if planned == 1 {
			return "NO_ELIGIBLE_HOST", nil
		}
		return "ADMITTED", nil
	}, func(ctx context.Context) ([]string, error) {
		if planned >= 2 {
			cancel()
			return nil, ctx.Err()
		}
		return []string{}, nil
	})
	if err != nil || !slices.Equal(missing, []string{"placement:PENDING"}) {
		t.Fatalf("missing=%v error=%v", missing, err)
	}
}

func TestHubReadyRejectsFailedStopCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	old := drainHubWithStore(t, path, time.Now)
	if err := old.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	old.nodes["machine-a"] = &hubNodeRecord{state: "connected", lastPing: old.now()}
	if _, err := old.inbox.store.db.ExecContext(t.Context(), `CREATE TRIGGER fail_checkpoint
		BEFORE INSERT ON hub_stop_nodes WHEN NEW.machine_id <> ''
		BEGIN SELECT RAISE(ABORT, 'checkpoint fixture'); END`); err != nil {
		t.Fatal(err)
	}
	old.Drain(time.Second)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	current := drainHubWithStore(t, path, time.Now)
	if err := current.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, hubReadyNodesPath, nil)
	request.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	reply := httptest.NewRecorder()
	current.Handler().ServeHTTP(reply, request)
	if reply.Code != http.StatusServiceUnavailable {
		t.Fatalf("readiness status=%d, body=%q", reply.Code, reply.Body.String())
	}
	var rows int
	if err := current.inbox.store.db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM hub_stop_checkpoints").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("operation checkpoint rows=%d after a failed legacy write, error=%v", rows, err)
	}
}

func TestHubReadyKeepsStopNodesWhenOperationStopCheckpointFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "hub.sqlite3")
	old := deployCheckpointHub(t, path, time.Now)
	deployCheckpointGate(t, old, deployTestOperation)
	old.nodes["machine-a"] = &hubNodeRecord{state: "connected", lastPing: old.now()}
	if _, err := old.inbox.store.db.ExecContext(t.Context(), `CREATE TRIGGER fail_checkpoint
		BEFORE INSERT ON hub_stop_checkpoints
		BEGIN SELECT RAISE(ABORT, 'checkpoint fixture'); END`); err != nil {
		t.Fatal(err)
	}
	var logged bytes.Buffer
	old.logger = slog.New(slog.NewTextHandler(&logged, nil))
	old.Drain(time.Second)
	if !strings.Contains(logged.String(), "operation stop checkpoint: ") {
		t.Errorf("drain log does not name the failed checkpoint: %q", logged.String())
	}
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	current := deployCheckpointHub(t, path, time.Now)
	request := httptest.NewRequest(http.MethodGet, hubReadyNodesPath, nil)
	request.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	reply := httptest.NewRecorder()
	current.Handler().ServeHTTP(reply, request)
	if reply.Code != http.StatusOK || strings.TrimSpace(reply.Body.String()) != `{"missing":["machine-a"]}` {
		t.Fatalf("readiness status=%d, body=%q", reply.Code, reply.Body.String())
	}
	if err := current.inbox.store.pinDeployCheckpoint(t.Context(), deployTestOperation); !errors.Is(err, errHubDeployCheckpoint) {
		t.Fatalf("pin error=%v, want %v", err, errHubDeployCheckpoint)
	}
}

func TestHubReadyRejectsStoreOutageAfterStartup(t *testing.T) {
	hub := drainHubWithStore(t, filepath.Join(t.TempDir(), "hub.sqlite3"), time.Now)
	if err := hub.loadStopNodes(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := hub.inbox.store.close(); err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodGet, hubReadyNodesPath, nil)
	request.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	reply := httptest.NewRecorder()
	hub.Handler().ServeHTTP(reply, request)
	if reply.Code != http.StatusServiceUnavailable {
		t.Fatalf("readiness status=%d, body=%q", reply.Code, reply.Body.String())
	}
}
