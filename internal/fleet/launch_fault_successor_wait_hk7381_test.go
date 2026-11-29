package fleet

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
	if err != nil || attempt.Host != "node-b" {
		t.Fatalf("attempt=%+v err=%v, want the successor landing", attempt, err)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"/v1/spawns/" + statusTestOperation, "/v1/spawns/" + successorID}
	if len(paths) != len(want) || paths[0] != want[0] || paths[1] != want[1] {
		t.Fatalf("status reads=%v, want %v", paths, want)
	}
}
