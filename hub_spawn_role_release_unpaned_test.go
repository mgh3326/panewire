package panewire

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/mgh3326/panewire/internal/fleet"
)

// roleUnpanedOutcome is a failed operation that recorded no pane id: the shape
// a refusal before the pane id is written leaves. Its herdr agent name (the -l
// label) is still known, so the holder can be probed by that label (hk 4620).
func roleUnpanedOutcome() hubSpawnOutcome {
	return hubSpawnOutcome{RC: 70, Stage: "landing", Reason: "spawn_failed", Host: "machine-a"}
}

// A failed holder with no pane id is probed by its job label. A node whose
// complete pane list lacks that label proves the holder gone and releases the
// role; a listed label, an incomplete list or an unreachable node keeps it.
func TestRoleReleaseOfFailedHolderWithoutPane(t *testing.T) {
	submit := func(t *testing.T, server *httptest.Server) <-chan t14HTTPResult {
		return t14HTTPAsync(t, http.MethodPost, server.URL+"/v1/spawns", t14OperatorToken, roleSecondRequest())
	}
	t.Run("label not listed releases through a label-only mark lost", func(t *testing.T) {
		hub, server, jobs, held := roleHolderHub(t, roleUnpanedOutcome(), "claimed", "failed")
		sink := captureHubLog(hub)
		node := t14Node(t, hub, server, true)
		response := submit(t, server)
		command := nodeCommandRead(t, node)
		if string(command["op"]) != `"agents.list"` {
			t.Fatalf("probe=%s", command["op"])
		}
		roleReplyPanes(t, node, command, []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
		mark := roleReplyMarkLost(t, node, nodeJobMarkLostLost)
		args := roleMarkLostArgs(t, mark)
		if args["job"] != "test-job" || args["pane_id"] != "" || args["label"] != "test-job" {
			t.Fatalf("mark lost args=%v", args)
		}
		result := t14Result(t, response)
		if result.status != http.StatusAccepted {
			t.Fatalf("status=%d body=%s", result.status, result.body)
		}
		if len(jobs.writes()) != 0 || jobs.state("test-job") != "claimed" {
			t.Fatalf("hub wrote hk: state=%v writes=%v", jobs.state("test-job"), jobs.writes())
		}
		if owner, job, _, err := hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != "test-job-r2" || owner == held.Request.RequestID {
			t.Fatalf("reservation not moved: %s %s %v", owner, job, err)
		}
		if lines := heldRoleLines(t, sink); len(lines) != 0 {
			t.Fatalf("a released role logged %v", lines)
		}
	})
	holds := []struct {
		name       string
		connect    bool
		reply      func(t *testing.T, node nodeConn)
		probe, why string
	}{
		{name: "label listed under another pane id", connect: true, probe: "present", why: "agent_label_listed",
			reply: func(t *testing.T, node nodeConn) {
				roleReplyPanes(t, node.conn, nodeCommandRead(t, node.conn), []nodeAgentRow{{PaneID: "w3:p1", Name: "test-job", Cwd: "/work/project.test-job"}}, true)
			}},
		{name: "incomplete pane list", connect: true, probe: "unknown", why: "panes_ok_false",
			reply: func(t *testing.T, node nodeConn) {
				roleReplyPanes(t, node.conn, nodeCommandRead(t, node.conn), nil, false)
			}},
		{name: "node unreachable", probe: "unknown", why: "node_unreachable"},
	}
	for _, tc := range holds {
		t.Run(tc.name+" holds", func(t *testing.T) {
			hub, server, jobs, held := roleHolderHub(t, roleUnpanedOutcome(), "claimed", "failed")
			sink := captureHubLog(hub)
			var node nodeConn
			if tc.connect {
				node.conn = t14Node(t, hub, server, true)
			}
			response := submit(t, server)
			if tc.reply != nil {
				tc.reply(t, node)
			}
			result := t14Result(t, response)
			if result.status != http.StatusConflict || len(jobs.writes()) != 0 {
				t.Fatalf("status=%d body=%s writes=%v", result.status, result.body, jobs.writes())
			}
			assertRoleHeldBy(t, hub, held.Request.RequestID)
			assertHeldLine(t, sink, "failed_pane_held", "claimed", tc.probe, tc.why)
		})
	}
	// A node that answers nothing holds on the probe deadline. t14Result waits
	// only 2s, so this calls releaseFailedSpawnRole with a 200ms parent deadline,
	// which the probe's own 5s deadline inherits: the wait is the code under test.
	t.Run("node timeout holds", func(t *testing.T) {
		hub, server, jobs, held := roleHolderHub(t, roleUnpanedOutcome(), "claimed", "failed")
		node := t14Node(t, hub, server, true)
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		app := &fleet.App{JobStore: jobs, Out: io.Discard, Err: io.Discard, Now: time.Now}
		released, probe := hub.releaseFailedSpawnRole(ctx, app, held, map[string]any{"state": "claimed"}, "42:implementer")
		if command := nodeCommandRead(t, node); string(command["op"]) != `"agents.list"` {
			t.Fatalf("probe=%s", command["op"])
		}
		if released || probe.state != heldPaneUnknown || probe.reason != "probe_timeout" {
			t.Fatalf("released=%v probe=%+v", released, probe)
		}
		if len(jobs.writes()) != 0 || jobs.state("test-job") != "claimed" {
			t.Fatalf("hub wrote hk: state=%v writes=%v", jobs.state("test-job"), jobs.writes())
		}
		assertRoleHeldBy(t, hub, held.Request.RequestID)
	})
}

func TestRoleReleaseOfTerminalHolderWithoutUsablePane(t *testing.T) {
	for _, tc := range []struct {
		name        string
		pane        string
		rows        []nodeAgentRow
		agentRows   []nodeAgentRow
		recordLabel string
		connect     bool
		panesOK     bool
		nodeErr     bool
		want        int
		branch      string
		probe       string
		reason      string
		wantPane    string
		wantFix     string
	}{
		{name: "label absent releases", connect: true, panesOK: true, rows: []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, want: http.StatusAccepted},
		{name: "label listed keeps reservation", connect: true, panesOK: true, rows: []nodeAgentRow{{PaneID: "w3:p1", Label: "test-job"}}, want: http.StatusConflict, branch: "agent_label_listed", probe: "present", reason: "agent_label_listed", wantPane: "w3:p1", wantFix: "close pane w3:p1 on machine-a (job test-job, request d676220b-e763-4af1-aefd-000000000001), then resubmit"},
		{name: "later label without pane ID preserves earlier pane match", connect: true, agentRows: []nodeAgentRow{{PaneID: "w3:p1", Name: "test-job"}, {Name: "recorded-job-label"}}, recordLabel: "recorded-job-label", want: http.StatusConflict, branch: "agent_label_listed", probe: "present", reason: "agent_label_listed", wantPane: "w3:p1", wantFix: "close pane w3:p1 on machine-a (job test-job, request d676220b-e763-4af1-aefd-000000000001), then resubmit"},
		{name: "label without pane ID stays unknown", connect: true, agentRows: []nodeAgentRow{{Name: "test-job"}}, want: http.StatusConflict, branch: "agent_label_without_pane_id", probe: "unknown", reason: "agent_label_without_pane_id"},
		{name: "invalid pane falls back to label", pane: "not/a/pane", connect: true, panesOK: true, rows: []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, want: http.StatusAccepted},
		{name: "incomplete list cause is traced", connect: true, want: http.StatusConflict, branch: "panes_ok_false", probe: "unknown", reason: "panes_ok_false"},
		{name: "node error cause is traced", connect: true, nodeErr: true, want: http.StatusConflict, branch: "node_error", probe: "unknown", reason: "node_error"},
		{name: "unreachable cause is traced", want: http.StatusConflict, branch: "node_unreachable", probe: "unknown", reason: "node_unreachable"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			outcome := roleUnpanedOutcome()
			outcome.Pane = tc.pane
			hub, server, jobs, _ := roleHolderHub(t, outcome, "lost", "failed")
			if tc.recordLabel != "" {
				jobs.mu.Lock()
				jobs.records["test-job"]["label"] = tc.recordLabel
				jobs.mu.Unlock()
			}
			sink := captureHubLog(hub)
			var node *websocket.Conn
			if tc.connect {
				node = t14Node(t, hub, server, true)
			}
			response := t14HTTPAsync(t, http.MethodPost, server.URL+"/v1/spawns", t14OperatorToken, roleSecondRequest())
			if node != nil {
				probe := nodeCommandRead(t, node)
				if tc.nodeErr {
					nodeCommandReplyTo(t, node, probe, map[string]any{"error": "herdr_failed"})
				} else if tc.agentRows != nil {
					nodeCommandReplyTo(t, node, probe, map[string]any{"result": map[string]any{"agents": tc.agentRows, "panes": []nodeAgentRow{}, "panes_ok": true}})
				} else {
					roleReplyPanes(t, node, probe, tc.rows, tc.panesOK)
				}
			}
			result := t14Result(t, response)
			if result.status != tc.want {
				t.Fatalf("status=%d body=%s, want %d", result.status, result.body, tc.want)
			}
			if tc.want == http.StatusConflict {
				assertHeldLine(t, sink, tc.branch, "lost", tc.probe, tc.reason)
				if tc.wantPane != "" {
					var body map[string]string
					if err := json.Unmarshal(result.body, &body); err != nil {
						t.Fatal(err)
					}
					if body["pane"] != tc.wantPane || body["fix"] != tc.wantFix {
						t.Fatalf("pane=%q fix=%q, want pane=%q fix=%q", body["pane"], body["fix"], tc.wantPane, tc.wantFix)
					}
				}
			} else if lines := heldRoleLines(t, sink); len(lines) != 0 {
				t.Fatalf("released role logged %v", lines)
			}
		})
	}
}

func TestRoleReleaseRetriesFailedReservationWrite(t *testing.T) {
	hub, server, _, held := roleHolderHub(t, roleUnpanedOutcome(), "lost", "failed")
	if _, err := hub.inbox.store.db.Exec(`CREATE TRIGGER fail_role_release BEFORE UPDATE OF task_role ON spawn_reservations WHEN NEW.task_role IS NULL BEGIN SELECT RAISE(ABORT, 'injected release failure'); END`); err != nil {
		t.Fatal(err)
	}
	node := t14Node(t, hub, server, true)
	first := t14HTTPAsync(t, http.MethodPost, server.URL+"/v1/spawns", t14OperatorToken, roleSecondRequest())
	roleReplyPanes(t, node, nodeCommandRead(t, node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	firstResult := t14Result(t, first)
	if firstResult.status != http.StatusConflict {
		t.Fatalf("first status=%d body=%s, want release write refusal", firstResult.status, firstResult.body)
	}
	var firstBody map[string]string
	if err := json.Unmarshal(firstResult.body, &firstBody); err != nil {
		t.Fatal(err)
	}
	if firstBody["fix"] != "the hub verified no holder pane is listed on machine-a but could not record the release; resubmit" {
		t.Fatalf("release failure guidance=%q", firstBody["fix"])
	}
	if _, err := hub.inbox.store.db.Exec(`DROP TRIGGER fail_role_release`); err != nil {
		t.Fatal(err)
	}
	second := t14HTTPAsync(t, http.MethodPost, server.URL+"/v1/spawns", t14OperatorToken, roleSecondRequest())
	roleReplyPanes(t, node, nodeCommandRead(t, node), []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	if result := t14Result(t, second); result.status != http.StatusAccepted {
		t.Fatalf("retry status=%d body=%s, want reservation released", result.status, result.body)
	}
	if owner, _, _, err := hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil && owner == held.Request.RequestID {
		t.Fatalf("reservation still belongs to failed holder %s", owner)
	}
}
