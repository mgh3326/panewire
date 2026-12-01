package panewire

import (
	"bytes"
	"context"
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
		name       string
		flap       bool
		unreadable bool
		hosts      []string
		outcome    string
		code       int
		text       string
	}{
		{name: "flapping then steady", flap: true, outcome: "ADMITTED", code: ExitOK, text: `"ready":true`},
		{name: "expected node missing", hosts: []string{"node-a"}, outcome: "ADMITTED", code: ExitTimeout, text: "nodes:node-a"},
		{name: "placement refused", outcome: "NO_ELIGIBLE_HOST", code: ExitTimeout, text: "placement:NO_ELIGIBLE_HOST"},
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
			plan := func(context.Context) (string, error) { return tc.outcome, nil }
			rc := runHubReadyCLI([]string{"--timeout", "400ms", "--json"}, &stdout, &stderr, t441Deps(server), 5*time.Millisecond, server.URL+"/healthz", plan)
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
	oldHub.nodes["recent"] = &hubNodeRecord{state: "disconnected", stateSince: stoppedAt.Add(-9 * time.Minute)}
	oldHub.nodes["expired"] = &hubNodeRecord{state: "disconnected", stateSince: stoppedAt.Add(-11 * time.Minute)}
	oldHub.nodes["boundary"] = &hubNodeRecord{state: "stale", stateSince: stoppedAt.Add(-10 * time.Minute)}
	// Exercise the real drain checkpoint; these fixtures have no sockets to close.
	oldHub.Drain(time.Second)
	if err := oldHub.Close(); err != nil {
		t.Fatal(err)
	}

	now := stoppedAt.Add(time.Minute)
	newHub := drainHubWithStore(t, path, func() time.Time { return now })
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
