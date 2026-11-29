package fleet

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// Only a terminal state with no pane lets a job directory go as "the hub
// operation failed".
func TestSpawnNeverLanded(t *testing.T) {
	for state, want := range map[string]bool{
		"failed": true, "refused": true, "given_up": true, "cancelled": true, "lost": true, "replaced": true,
		"succeeded": false, "landed": false, "retryable": false, "deadline_exceeded": false, "reconciling": false,
		"parked": false, "pending": false, "unknown": false,
	} {
		if got := spawnNeverLanded(state); got != want {
			t.Errorf("spawnNeverLanded(%q)=%v want %v", state, got, want)
		}
	}
}

func TestParseSpawnExpires(t *testing.T) {
	for _, test := range []struct {
		value   string
		seconds int
		bad     bool
	}{
		{"90m", 5400, false}, {"6h", 21600, false}, {"24h", 86400, false}, {"1m", 60, false},
		{"24h1s", 0, true}, {"59s", 0, true}, {"0s", 0, true}, {"-1h", 0, true}, {"soon", 0, true}, {"1500ms", 0, true}, {"", 0, true},
	} {
		got, err := parseSpawnExpires(test.value)
		if (err != nil) != test.bad || got != test.seconds {
			t.Errorf("parseSpawnExpires(%q) = %d, %v; want %d bad=%v", test.value, got, err, test.seconds, test.bad)
		}
	}
	if _, err := parseSpawn([]string{"--expires", "25h"}); err == nil || ErrorCode(err) != exitUsage {
		t.Fatalf("--expires 25h must be a usage error, got %v", err)
	}
	if SpawnExpiresDefault("implementer") != 6*time.Hour || SpawnExpiresDefault("reviewer") != time.Hour || SpawnExpiresDefault("consult") != time.Hour {
		t.Fatal("role defaults changed")
	}
	if SpawnExpiresFor("reviewer", 7200) != 2*time.Hour || SpawnExpiresFor("reviewer", 0) != time.Hour {
		t.Fatal("an explicit limit overrides the role default")
	}
	// A wire value that would wrap into range as a Duration is out of range.
	if ValidSpawnExpiresSeconds(18446744134) || ValidSpawnExpiresSeconds(int(^uint(0)>>1)) {
		t.Fatal("an overflowing expires_seconds passed validation")
	}
	if !ValidSpawnExpiresSeconds(0) || ValidSpawnExpiresSeconds(86401) || ValidSpawnExpiresSeconds(59) || ValidSpawnExpiresSeconds(-1) {
		t.Fatal("ValidSpawnExpiresSeconds bounds")
	}
}

// hk 4660: a hub that does not advertise spawn_expires_v1 would drop
// expires_seconds and run the request under the default limit, so the CLI
// refuses --expires instead of submitting.
func TestSubmitWithExpiresNeedsHubFeature(t *testing.T) {
	for _, test := range []struct {
		name     string
		features []string
		accepted bool
	}{
		{"hub without the feature", []string{"start_conditions_v1"}, false},
		{"hub with the feature", []string{"start_conditions_v1", "spawn_expires_v1"}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			var posted atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodGet && r.URL.Path == "/v1/spawns/features":
					json.NewEncoder(w).Encode(map[string]any{"features": test.features})
				case r.Method == http.MethodPost && r.URL.Path == "/v1/spawns":
					var request Submission
					if json.NewDecoder(r.Body).Decode(&request) != nil || request.ExpiresSeconds != 5400 {
						t.Errorf("expires_seconds not sent: %+v", request)
					}
					posted.Add(1)
					w.WriteHeader(http.StatusAccepted)
					json.NewEncoder(w).Encode(map[string]any{"job_id": "test-job", "request_id": request.RequestID})
				default:
					w.WriteHeader(http.StatusNotFound)
				}
			}))
			t.Cleanup(server.Close)
			c := hubHTTP{base: server.URL, token: "fixture", client: server.Client()}
			request := Submission{RequestID: "d676220b-e763-4af1-aefd-000000000001", ExpiresSeconds: 5400}
			_, err := c.Submit(t.Context(), request)
			if test.accepted != (err == nil) || test.accepted != (posted.Load() == 1) {
				t.Fatalf("accepted=%v err=%v posted=%d", test.accepted, err, posted.Load())
			}
			if !test.accepted && (ErrorCode(err) != exitUsage || !strings.Contains(err.Error(), "--expires")) {
				t.Fatalf("refusal: code=%d err=%v", ErrorCode(err), err)
			}
		})
	}
	// A request without --expires never asks for the feature.
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/spawns/features" {
			asked.Add(1)
		}
		w.WriteHeader(http.StatusAccepted)
		json.NewEncoder(w).Encode(map[string]any{"job_id": "test-job", "request_id": "d676220b-e763-4af1-aefd-000000000001"})
	}))
	t.Cleanup(server.Close)
	c := hubHTTP{base: server.URL, token: "fixture", client: server.Client()}
	if _, err := c.Submit(t.Context(), Submission{RequestID: "d676220b-e763-4af1-aefd-000000000001"}); err != nil || asked.Load() != 0 {
		t.Fatalf("err=%v feature reads=%d", err, asked.Load())
	}
}
