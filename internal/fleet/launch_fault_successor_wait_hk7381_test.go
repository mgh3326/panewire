package fleet

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/hubretry"
)

func TestWaitSpawnFollowsLaunchFaultSuccessor_hk7381(t *testing.T) {
	const successorID = "00000000-0000-4000-8000-000000000099"
	var mu sync.Mutex
	var paths []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		paths = append(paths, r.URL.Path)
		mu.Unlock()
		if r.URL.Path == "/v1/spawns/"+statusTestOperation {
			_ = json.NewEncoder(w).Encode(map[string]any{"request_id": statusTestOperation, "status": "replaced", "replaced_by_request_id": successorID, "replaced_by_job_id": "job-q1"})
			return
		}
		if r.URL.Path == "/v1/spawns/"+successorID {
			_ = json.NewEncoder(w).Encode(map[string]any{"request_id": successorID, "status": "succeeded", "job_id": "job-q1", "result": map[string]any{"rc": 0, "host": "node-b"}})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	c := hubHTTP{base: server.URL, token: "fixture", client: server.Client(), statusPoll: time.Millisecond, retry: hubretry.Policy{Budget: -1}}
	attempt, err := c.WaitSpawn(context.Background(), statusTestOperation, SpawnWaitOptions{Timeout: time.Second})
	if err != nil || attempt.Host != "node-b" || attempt.Job != "job-q1" {
		t.Fatalf("attempt=%+v err=%v, want the successor landing", attempt, err)
	}
	var spawned strings.Builder
	attempt.print(&spawned, attempt.Job)
	if !strings.HasPrefix(spawned.String(), "SPAWNED job=job-q1 ") {
		t.Fatalf("spawned notice=%q, want successor job", spawned.String())
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"/v1/spawns/" + statusTestOperation, "/v1/spawns/" + successorID}
	if len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("status reads=%v, want %v", paths, want)
	}
}

func TestWaitSpawnSuccessorOutageDoesNotReportPredecessorParked_hk7381(t *testing.T) {
	const successorID = "00000000-0000-4000-8000-000000000098"
	var predecessorReads int
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/spawns/"+statusTestOperation {
			predecessorReads++
			if predecessorReads == 1 {
				_ = json.NewEncoder(w).Encode(map[string]any{"request_id": statusTestOperation, "status": "parked", "reason": "pool_cap"})
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"request_id": statusTestOperation, "status": "replaced", "replaced_by_request_id": successorID, "replaced_by_job_id": "job-q1"})
			return
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer server.Close()
	c := hubHTTP{base: server.URL, token: "fixture", client: server.Client(), statusPoll: 50 * time.Millisecond, retry: hubretry.Policy{Budget: -1}}
	_, err := c.WaitSpawn(context.Background(), statusTestOperation, SpawnWaitOptions{Timeout: 250 * time.Millisecond})
	if ErrorCode(err) != exitWaitTimeout {
		t.Fatalf("successor status outage error=%v code=%d, want ordinary timeout", err, ErrorCode(err))
	}
}
