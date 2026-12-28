package panewire

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/fleetevent"
	"github.com/mgh3326/panewire/internal/parkreason"
)

// hk 11424: a rc 81 wake-target refusal whose pass saw a disconnected
// candidate is parked, not ended: the node may connect again within seconds,
// and its connect event wakes the park.

const parkWakeRefusal = "wake target did not accept spawn: no waker configured (tried: machine-a disconnected)"

// parkWakeSource reads hosts from the hub's own placement view, as production
// does, and has both nodes present on the pool's account, so selection admits
// the seat and placement is what finds no node.
type parkWakeSource struct {
	retrySource
	app *fleet.App
}

func (s parkWakeSource) Hosts(ctx context.Context, cwd string) ([]fleet.HostView, error) {
	return s.app.PlacementHosts(ctx, cwd)
}

func (s parkWakeSource) Presence(context.Context) ([]fleet.PresenceRecord, error) {
	var records []fleet.PresenceRecord
	for _, host := range []string{"machine-a", "machine-b"} {
		records = append(records, fleet.PresenceRecord{HostID: host, AccountKey: "p:0000000000000001", LastSeen: s.now})
	}
	return records, nil
}

// parkWakeHub is a hub whose coordinator does not spawn and whose two other
// nodes, set up as machineA and as a wake target, are not connected. The
// returned read lists the terminal spawn refusal events its passes emitted.
func parkWakeHub(t *testing.T, machineA map[string]any) (*HubServer, *httptest.Server, func() []string) {
	t.Helper()
	t.Setenv(crashReportDSNEnv, "")
	// The pass writes fleet events under the state home; keep them out of the tree.
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	retryHK(t)
	policy := backoffPolicyFile(t, `{"local_machine":"hub-box","spill_targets":["machine-a","machine-b"],"max_active_jobs":5}`)
	h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken, "machine-a": "node-token", "machine-b": "node-token"}, InboxStorePath: filepath.Join(t.TempDir(), "inbox.sqlite3"), PlacementPolicyPath: policy})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = h.Close() })
	var mu sync.Mutex
	var refusals []string
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		app := retryDispatchApp(t, out, errout)
		app.Source = parkWakeSource{retrySource{now: app.Now()}, app}
		app.EventSink = func(event fleetevent.Event) {
			mu.Lock()
			defer mu.Unlock()
			if event.Kind == "spawn" && event.Outcome == "refused" {
				refusals = append(refusals, event.Detail)
			}
		}
		app.Config = fleet.Config{
			Local:     map[string]any{"spawn": false},
			Hosts:     map[string]map[string]any{"machine-a": machineA, "machine-b": {"wake": "panewire"}},
			HostOrder: []string{"machine-a", "machine-b"},
		}
		return app, nil
	}
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	return h, server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(refusals)
	}
}

// parkWakeClaim claims one automatic request with a time limit of limit
// seconds (0: the role's default).
func parkWakeClaim(t *testing.T, h *HubServer, limit int) hubSpawnTask {
	t.Helper()
	request := durableSpawnRequest()
	request.ExpiresSeconds = limit
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, "test-job", "parent", h.now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	return task
}

// parkWakePlace runs one placement pass and reads the request back.
func parkWakePlace(t *testing.T, h *HubServer, task hubSpawnTask) hubSpawnTask {
	t.Helper()
	h.executeSpawnTask(t.Context(), task)
	return parkedTask(t, h, task.Request.RequestID)
}

func parkWakeNotices(t *testing.T, h *HubServer) int {
	t.Helper()
	var n int
	if err := h.inbox.store.db.QueryRow(`SELECT count(*) FROM spawn_notifications`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// Acceptance 1 and 2: the request parks as node_disconnected with a next check
// and its tried hosts and stores no notice; a node that connects wakes it and
// it is placed without a second submission.
func TestWakeRefusalParksWhileNodesAreDisconnected_t11424(t *testing.T) {
	for _, tc := range []struct {
		name     string
		machineA map[string]any
	}{
		{"every node is a wake target", map[string]any{"wake": "panewire"}},
		{"one node has no wake setting", map[string]any{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h, server, refusals := parkWakeHub(t, tc.machineA)
			saved := parkWakePlace(t, h, parkWakeClaim(t, h, 3600))
			if saved.Status != "accepted" || !slices.Contains(parkreason.Split(saved.ParkReason), spawnParkNodeDisconnected) {
				t.Fatalf("status=%s reason=%q outcome=%+v, want a node_disconnected park", saved.Status, saved.ParkReason, saved.Outcome)
			}
			code, _, body := t14HTTP(t, http.MethodGet, server.URL+"/v1/spawns/"+saved.Request.RequestID, t14OperatorToken, nil)
			var answer struct {
				Status, Reason string
				NextCheckAt    string `json:"next_check_at"`
			}
			if code != http.StatusOK || json.Unmarshal(body, &answer) != nil || answer.Status != "parked" || answer.Reason != spawnParkNodeDisconnected || answer.NextCheckAt == "" {
				t.Fatalf("status read %d %s, want parked %s with a next check", code, body, spawnParkNodeDisconnected)
			}
			var tried []string
			for _, attempt := range saved.Tried {
				tried = append(tried, attempt.Host+" "+attempt.Reason)
			}
			for _, want := range []string{"machine-a disconnected", "machine-b disconnected"} {
				if !slices.Contains(tried, want) {
					t.Fatalf("tried = %q, want %q", tried, want)
				}
			}
			if n := parkWakeNotices(t, h); n != 0 {
				t.Fatalf("%d notices stored for a parked request, want none", n)
			}
			// A parked pass is not a refusal, on the first pass or a recheck.
			h.executeSpawnTask(t.Context(), saved)
			if got := refusals(); len(got) != 0 {
				t.Fatalf("%d terminal refusal events for a parked request: %q", len(got), got)
			}

			// The coordinator runs before the node connects: the park's timer is at
			// least 24 s ahead, so only the connect event can place it in time.
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			h.startSpawnCoordinator(ctx)
			node := t14NamedNode(t, h, server, "machine-a", true, true)
			sent := t14ReadNodeSpawn(t, node)
			if hubSpawnArg(sent.Args, "--job") != "test-job" {
				t.Fatalf("dispatched args: %v", sent.Args)
			}
			placed := parkedTask(t, h, saved.Request.RequestID)
			if placed.Node == nil || placed.Node.Machine != "machine-a" || placed.Attempt != saved.Attempt {
				t.Fatalf("the parked request was not placed on the connected node: status=%s node=%+v attempt=%d", placed.Status, placed.Node, placed.Attempt)
			}
		})
	}
}

// Acceptance 4: without a time limit the same refusal ends the request.
func TestWakeRefusalWithoutLimitEndsRetryable_t11424(t *testing.T) {
	h, _, refusals := parkWakeHub(t, map[string]any{"wake": "panewire"})
	task := parkWakeClaim(t, h, 0)
	// Every submission gets a limit; a row without one is an older hub's.
	if _, err := h.inbox.store.db.Exec(`UPDATE spawn_operations SET expires_ms=0 WHERE request_id=?`, task.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	saved := parkWakePlace(t, h, parkedTask(t, h, task.Request.RequestID))
	if saved.Status != "retryable" || saved.ParkReason != "" || saved.Outcome.RC != 81 {
		t.Fatalf("status=%s reason=%q outcome=%+v, want retryable rc 81", saved.Status, saved.ParkReason, saved.Outcome)
	}
	if n := parkWakeNotices(t, h); n != 1 {
		t.Fatalf("%d notices stored, want the one SPAWN_FAILED", n)
	}
	if got := refusals(); len(got) != 1 {
		t.Fatalf("%d terminal refusal events, want one: %q", len(got), got)
	}
}

// Acceptance 5: a request parked this way still ends given_up at its limit.
func TestWakeRefusalParkIsGivenUpAtItsLimit_t11424(t *testing.T) {
	h, _, _ := parkWakeHub(t, map[string]any{"wake": "panewire"})
	clock := expiryClock(h, expiryNow())
	saved := parkWakePlace(t, h, parkWakeClaim(t, h, 300))
	if saved.Status != "accepted" || saved.ParkReason == "" {
		t.Fatalf("status=%s reason=%q outcome=%+v, want a park", saved.Status, saved.ParkReason, saved.Outcome)
	}
	*clock = saved.Expires
	h.executeSpawnTask(t.Context(), saved)
	if got := parkedTask(t, h, saved.Request.RequestID); got.Status != "given_up" || got.Outcome.RC != 84 {
		t.Fatalf("parked request at its limit: status=%s outcome=%+v", got.Status, got.Outcome)
	}
}

// Acceptance 3: what spawnParkReasonFor can see of the cases that stay as they
// were, and every named blocker of a pass that parks.
func TestWakeRefusalParkReason_t11424(t *testing.T) {
	record := func(host, reason string) fleet.PlacementCandidateRecord {
		return fleet.PlacementCandidateRecord{Host: host, Outcome: "skipped", Reason: reason}
	}
	gone := record("mac-a", "disconnected")
	off := parkreason.HostNotAcceptingCode(parkreason.OverrideOff)
	for _, tc := range []struct {
		name  string
		rc    int
		text  string
		tried []fleet.PlacementCandidateRecord
		want  string
	}{
		{"one disconnected candidate", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{gone}, spawnParkNodeDisconnected},
		{"the hub mark is dropped", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{record("mac-a", "hub_disconnected")}, spawnParkNodeDisconnected},
		{"every named blocker, in row order", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{
			record("mac-b", "not_accepting("+parkreason.OverrideOff+")"), record("mac-c", "quota_refused"), gone,
		}, spawnParkNodeDisconnected + "," + spawnParkQuota + "," + off},
		{"no disconnected candidate", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{record("mac-a", "quota_refused"), record("mac-b", "task_slots_full")}, ""},
		{"disconnected is not the code", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{record("disconnected-box", "not_chosen")}, ""},
		{"no candidate records", 81, parkWakeRefusal, nil, ""},
		{"a mock lane record", 81, parkWakeRefusal, []fleet.PlacementCandidateRecord{gone, record("mac-b", "hub_mock_lane_remote_refused")}, ""},
		{"a mock lane in the text", 81, parkWakeRefusal + "; mock_lane_remote_refused", []fleet.PlacementCandidateRecord{gone}, ""},
		{"role_exhausted_escalate", 81, "wake target did not accept spawn: role_exhausted_escalate", []fleet.PlacementCandidateRecord{gone}, ""},
		{"another rc", 2, parkWakeRefusal, []fleet.PlacementCandidateRecord{gone}, ""},
		{"another rc 81 refusal", 81, "branch wk/x is not on origin; push it first", []fleet.PlacementCandidateRecord{gone}, ""},
		// Not a wake-target refusal: read from its text, as before.
		{"another rc 81 capacity refusal", 81, "no placement candidate accepted spawn; no local fallback", []fleet.PlacementCandidateRecord{gone}, spawnParkHostFull},
	} {
		if got := spawnParkReasonFor(tc.rc, tc.text, tc.tried); got != tc.want {
			t.Errorf("%s: reason = %q, want %q", tc.name, got, tc.want)
		}
	}
}
