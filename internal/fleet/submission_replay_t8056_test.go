package fleet

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/mgh3326/panewire/internal/hubretry"
)

// hk 8056: a replay of a saved submission reaches the hub, which answers with
// the operation it already holds. A replay of a request that ended must print
// that terminal outcome, not ACCEPTED. replayHub is the hub for that path: POST
// answers the 202 body acceptSpawnResponse writes, with the state the hub
// holds; GET answers the record `spawn status` reads.
const replayRequestID = "d676220b-e763-4af1-aefd-000000008056"

type replayHub struct {
	state       string
	rc          int
	getStatus   int // HTTP status of the GET; 200 when zero
	posts, gets atomic.Int32
}

func (h *replayHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/v1/spawns":
		h.posts.Add(1)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"job_id": "job-a", "request_id": replayRequestID, "status": h.state})
	case r.Method == http.MethodGet && r.URL.Path == "/v1/spawns/"+replayRequestID:
		h.gets.Add(1)
		if h.getStatus != 0 {
			w.WriteHeader(h.getStatus)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"job_id": "job-a", "request_id": replayRequestID, "status": h.state,
			"result": map[string]any{"rc": h.rc, "stage": "claim", "reason": "fixture"},
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

// replaySubmit replays the request against the hub the way SubmitSpawn does:
// Submit, then reportAccepted. It returns what the command printed and its error.
func replaySubmit(t *testing.T, h *replayHub) (string, error) {
	t.Helper()
	server := httptest.NewServer(h)
	t.Cleanup(server.Close)
	hub := &hubHTTP{base: server.URL, token: "fixture", client: server.Client(), retry: hubretry.Policy{Budget: -1}}
	out := &bytes.Buffer{}
	app := &App{Out: out}
	accepted, err := hub.Submit(t.Context(), Submission{RequestID: replayRequestID})
	if err != nil {
		t.Fatalf("submit: %v", err)
	}
	err = app.reportAccepted(t.Context(), hub, accepted)
	return out.String(), err
}

// TestSubmissionReplayEndedPrintsTerminalOutcome: a replay of a request that
// ended prints the spawn status line, exits with spawn status's code for the
// state, and never prints ACCEPTED. The hub answers the replay with the stored
// state and is read once for the record.
func TestSubmissionReplayEndedPrintsTerminalOutcome(t *testing.T) {
	for _, test := range []struct {
		state string
		rc    int
		want  int
	}{
		{"failed", 82, 82},
		{"failed", 0, exitPlacement}, // no rc recorded: spawn status uses 81
		{"refused", 83, 83},
		{"given_up", 0, exitWaitLost},
		{"cancelled", 0, exitWaitLost},
		{"deadline_exceeded", 0, exitStateConflict},
	} {
		t.Run(test.state, func(t *testing.T) {
			h := &replayHub{state: test.state, rc: test.rc}
			out, err := replaySubmit(t, h)
			if ErrorCode(err) != test.want {
				t.Fatalf("exit code %d, want %d (err %v)", ErrorCode(err), test.want, err)
			}
			if strings.Contains(out, "ACCEPTED") {
				t.Fatalf("replay printed ACCEPTED for ended request: %q", out)
			}
			if !strings.Contains(out, "request="+replayRequestID+" state="+test.state) {
				t.Fatalf("terminal line missing: %q", out)
			}
			if test.rc != 0 && !strings.Contains(out, " rc="+strconv.Itoa(test.rc)) {
				t.Fatalf("rc not printed: %q", out)
			}
			if h.posts.Load() != 1 || h.gets.Load() != 1 {
				t.Fatalf("hub calls: posts=%d gets=%d, want 1 and 1", h.posts.Load(), h.gets.Load())
			}
		})
	}
}

// TestSubmissionReplayLiveStatesStayAccepted: a retryable request is resumed by
// the hub on replay and answers with its resumed state (accepted); a pending
// request answers pending. Both keep printing ACCEPTED with no status read.
func TestSubmissionReplayLiveStatesStayAccepted(t *testing.T) {
	for _, state := range []string{"accepted", "pending"} {
		t.Run(state, func(t *testing.T) {
			h := &replayHub{state: state}
			out, err := replaySubmit(t, h)
			if err != nil {
				t.Fatalf("replay of a live request failed: %v", err)
			}
			if !strings.HasPrefix(out, "ACCEPTED job=job-a request="+replayRequestID) {
				t.Fatalf("live replay did not print ACCEPTED: %q", out)
			}
			if h.gets.Load() != 0 {
				t.Fatalf("live replay read status %d times, want 0", h.gets.Load())
			}
		})
	}
}

// TestSubmissionReplayEndedUnreadableStatusNeverAccepted: when the terminal
// state cannot be read, the replay fails and still prints no ACCEPTED.
func TestSubmissionReplayEndedUnreadableStatusNeverAccepted(t *testing.T) {
	h := &replayHub{state: "failed", getStatus: http.StatusServiceUnavailable}
	out, err := replaySubmit(t, h)
	if err == nil {
		t.Fatal("unreadable terminal status returned success")
	}
	if strings.Contains(out, "ACCEPTED") {
		t.Fatalf("replay printed ACCEPTED: %q", out)
	}
}
