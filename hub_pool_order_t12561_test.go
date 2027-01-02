package panewire

// hk 12561: the hub's start says which pool order its placements use.

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

// startHubLog serves a hub until it answers /healthz, stops it, and returns
// the one pool-order line it logged.
func startHubLog(t *testing.T) map[string]any {
	t.Helper()
	var logs lockedLogBuffer
	hub, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": "operator-token"}, Logger: slog.New(slog.NewJSONHandler(&logs, nil))})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = hub.Close() })
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	exit := make(chan int, 1)
	go func() { exit <- serveHub(ctx, hub, []net.Listener{listener}, time.Second) }()
	eventually(t, 5*time.Second, "the hub to serve", func() bool {
		response, err := http.Get("http://" + listener.Addr().String() + "/healthz")
		if err != nil {
			return false
		}
		_ = response.Body.Close()
		return response.StatusCode == http.StatusOK
	})
	stop()
	select {
	case code := <-exit:
		if code != ExitOK {
			t.Fatalf("hub exit %d", code)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the hub did not stop")
	}
	if err := hub.Close(); err != nil {
		t.Fatal(err)
	}
	var lines []map[string]any
	for line := range strings.Lines(logs.String()) {
		var record map[string]any
		if err := json.Unmarshal([]byte(line), &record); err != nil {
			t.Fatal(err)
		}
		if strings.HasPrefix(record["msg"].(string), "hub pool order") {
			lines = append(lines, record)
		}
	}
	if len(lines) != 1 {
		t.Fatalf("pool-order lines = %v, want one", lines)
	}
	return lines[0]
}

// hostsNamingPoolPolicy points the hub's configuration at a pool-order file.
func hostsNamingPoolPolicy(t *testing.T, path string) {
	t.Helper()
	hosts := filepath.Join(t.TempDir(), "hosts.toml")
	if err := os.WriteFile(hosts, fmt.Appendf(nil, "[local]\npool_policy = %q\n", path), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FLEET_HOSTS_CONFIG", hosts)
}

func TestHubStartNamesThePoolOrder_t12561(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	builtin, err := os.ReadFile("internal/fleet/pool-order.json")
	if err != nil {
		t.Fatal(err)
	}
	t.Run("a file that differs", func(t *testing.T) {
		var doc map[string]any
		if err := json.Unmarshal(builtin, &doc); err != nil {
			t.Fatal(err)
		}
		doc["waste_below_projected_pct"] = 42
		doc["unused_raise"] = []any{map[string]any{"pool": "claude", "grades": []string{"A"}, "row": "opus@medium", "min_unused_pct": 50, "horizon_hours": 24}}
		body, err := json.Marshal(doc)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(t.TempDir(), "pool-order.json")
		if err := os.WriteFile(path, body, 0o600); err != nil {
			t.Fatal(err)
		}
		hostsNamingPoolPolicy(t, path)
		line := startHubLog(t)
		differs, _ := line["differs_from_builtin"].([]any)
		if line["level"] != "INFO" || line["source"] != path || !slices.Equal(differs, []any{"unused_raise", "waste_below_projected_pct"}) {
			t.Fatalf("line = %v", line)
		}
	})
	t.Run("the built-in order", func(t *testing.T) {
		t.Setenv("FLEET_HOSTS_CONFIG", filepath.Join(t.TempDir(), "absent.toml"))
		line := startHubLog(t)
		differs, _ := line["differs_from_builtin"].([]any)
		if line["level"] != "INFO" || line["source"] != "built-in pool order" || len(differs) != 0 {
			t.Fatalf("line = %v", line)
		}
	})
	t.Run("an unreadable file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "absent.json")
		hostsNamingPoolPolicy(t, path)
		line := startHubLog(t)
		if text, _ := line["error"].(string); line["level"] != "WARN" || line["source"] != path || !strings.Contains(text, "[local].pool_policy") {
			t.Fatalf("line = %v", line)
		}
	})
	t.Run("an invalid file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "pool-order.json")
		if err := os.WriteFile(path, []byte("{not json"), 0o600); err != nil {
			t.Fatal(err)
		}
		hostsNamingPoolPolicy(t, path)
		if line := startHubLog(t); line["level"] != "WARN" || line["source"] != path || line["error"] == nil {
			t.Fatalf("line = %v", line)
		}
	})
}
