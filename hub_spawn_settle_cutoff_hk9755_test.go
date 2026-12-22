package panewire

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 9755 hub level: the genuine result of a node-level restart settle of a
// cut-off spawn, fed through the hub transport, ends the request
// terminal-failed with one SPAWN_FAILED and frees the role — the pane is
// verifiably absent because the node closed it, so the next claim's probe
// releases the reservation through the machinery that already exists.

// cutOffSettledNodeResult runs a genuine node-level restart settle of the
// acceptance case and returns its completed result. The completed row answers
// its replay at once, which the helper proves before handing the result over.
func cutOffSettledNodeResult(t *testing.T) hubSpawnResult {
	t.Helper()
	herdr := cutOffHerdr()
	f := newSettleFixture(t, herdr.run)
	f.recordPaneOpened(t)
	f.client.runSpawnSettle(t.Context())
	result := f.stored(t)
	if result == nil || result.RC == 0 || result.Error != "spawn_failed" || result.Retryable {
		t.Fatalf("settled as %+v", result)
	}
	peer, next := settlePeer(t)
	f.client.handleHubSpawn(t.Context(), peer, f.orphan)
	replayed := next()
	if replayed.RC != result.RC || replayed.Error != "spawn_failed" || replayed.Pane != result.Pane {
		t.Fatalf("the completed row's replay answered %+v, want the settled result %+v", replayed, *result)
	}
	return *result
}

// cutOffHub wires the lanes and the hk records the end-to-end demonstration
// needs: the owner and submitter lanes, a machine-a node connection, and the
// failed holder's hk job still claimed.
func cutOffHub(t *testing.T) (*HubServer, *httptest.Server, *hubAgent, *roleJobs) {
	t.Helper()
	h, _, destination := spawnNotifyHubLanes(t, "", "parent", "submitter")
	jobs := &roleJobs{records: map[string]map[string]any{"test-job": {"state": "claimed"}}}
	h.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: jobs, Out: out, Err: errout, Now: time.Now}, nil
	}
	server := httptest.NewServer(h.Handler())
	t.Cleanup(server.Close)
	return h, server, destination, jobs
}

func cutOffRequest(requestID string) fleet.Submission {
	req := reconcilingRequest()
	req.RequestID = requestID
	return req
}

// assertCutOffRoleFreed submits the same task and role under a new job id and
// drives the probe the way the wire carries it: herdr lists no w1:p1 (the
// node closed it), the holder's node writes its hk job lost, and the new
// claim takes the reservation.
func assertCutOffRoleFreed(t *testing.T, h *HubServer, server *httptest.Server, holder hubSpawnTask) {
	t.Helper()
	node := t14Node(t, h, server, true)
	response := t14HTTPAsync(t, http.MethodPost, server.URL+"/v1/spawns", t14OperatorToken, roleSecondRequest())
	command := nodeCommandRead(t, node)
	if string(command["op"]) != `"agents.list"` {
		t.Fatalf("probe=%s", command["op"])
	}
	roleReplyPanes(t, node, command, []nodeAgentRow{{PaneID: "w2:p9", Cwd: "/work/other"}}, true)
	roleReplyMarkLost(t, node, nodeJobMarkLostLost)
	if result := t14Result(t, response); result.status != http.StatusAccepted {
		t.Fatalf("the new claim was refused although the pane is verifiably gone: status=%d body=%s", result.status, result.body)
	}
	owner, job, _, err := h.inbox.store.spawnRoleOwner(t.Context(), "42:implementer")
	if err != nil || job != "test-job-r2" || owner == holder.Request.RequestID {
		t.Fatalf("reservation not freed: owner=%s job=%s err=%v", owner, job, err)
	}
}

func assertOneSpawnFailedPerLane(t *testing.T, injected []hubRelayInjectEvent) {
	t.Helper()
	if len(injected) != 2 {
		texts := make([]string, len(injected))
		for i, event := range injected {
			texts[i] = event.Text
		}
		t.Fatalf("lanes received %d notices, want owner and submitter once each: %q", len(injected), texts)
	}
	panes := map[string]int{}
	for _, event := range injected {
		if strings.Count(event.Text, "SPAWN_FAILED") != 1 || !strings.Contains(event.Text, "reason=spawn_failed") {
			t.Fatalf("final notice %q, want one SPAWN_FAILED with reason=spawn_failed", event.Text)
		}
		panes[event.Pane]++
	}
	if panes["w1:p1"] != 1 || panes["w1:p2"] != 1 {
		t.Fatalf("panes %v, want owner w1:p1 and submitter w1:p2 once each", panes)
	}
}

// A bound executing request whose node settles its cut-off spawn at the
// restart ends terminal-failed: the transport accepts the genuine result, the
// owner and the submitting lane each get one SPAWN_FAILED, and the role is
// freed because the pane the node closed is verifiably absent.
func TestHubEndsCutOffSettledSpawn_hk9755(t *testing.T) {
	result := cutOffSettledNodeResult(t)
	h, server, destination, _ := cutOffHub(t)
	task, _ := bindDispatch(t, h, cutOffRequest(t14RequestID(7001)))
	transport := directSpawnTransport{h: h, task: task}
	reply, err := transport.settleNodeResult(t.Context(), *task.Node, result, false)
	if err != nil || reply.RC == 0 || reply.Error != "spawn_failed" {
		t.Fatalf("settleNodeResult = %+v, %v", reply, err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status != "failed" {
		t.Fatalf("status %+v %v, want failed", saved, err)
	}
	assertOneSpawnFailedPerLane(t, deliveredSpawnTexts(t, h, destination))
	if injected := deliveredSpawnTexts(t, h, destination); len(injected) != 0 {
		t.Fatalf("a second flush delivered more: %+v", injected)
	}
	assertCutOffRoleFreed(t, h, server, task)
}

// The same ending after deadline_exceeded_unresolved: the owner already heard
// the unresolved SPAWN_FAILED, and the settled result is the correction that
// ends the request — one final SPAWN_FAILED per lane, the terminal status,
// the freed role.
func TestHubEndsCutOffSettledSpawnAfterUnresolved_hk9755(t *testing.T) {
	result := cutOffSettledNodeResult(t)
	h, server, destination, _ := cutOffHub(t)
	task, _ := bindDispatch(t, h, cutOffRequest(t14RequestID(7001)))
	timeout := hubSpawnOutcome{RC: 124, Stage: "landing", Reason: "timeout", Host: "machine-a"}
	if changed, err := h.inbox.store.completeSpawn(t.Context(), task, timeout, time.Now()); err != nil || !changed {
		t.Fatalf("timeout changed=%v err=%v", changed, err)
	}
	if got, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID); err != nil || got.Status != "deadline_exceeded" {
		t.Fatalf("setup: status %+v %v, want deadline_exceeded", got, err)
	}
	if injected := deliveredSpawnTexts(t, h, destination); len(injected) != 0 {
		t.Fatalf("a bound deadline notified a lane before it was final: %+v", injected)
	}
	if queued, err := h.inbox.store.noteUnresolvedSpawn(t.Context(), task, time.Now()); err != nil || !queued {
		t.Fatalf("unresolved queued=%v err=%v", queued, err)
	}
	unresolved := deliveredSpawnTexts(t, h, destination)
	if len(unresolved) != 2 {
		t.Fatalf("unresolved reached %d lanes, want owner and submitter: %+v", len(unresolved), unresolved)
	}
	for _, event := range unresolved {
		if strings.Count(event.Text, "SPAWN_FAILED") != 1 || !strings.Contains(event.Text, spawnUnresolvedReason) {
			t.Fatalf("unresolved notice %q, want one SPAWN_FAILED naming the unresolved reason", event.Text)
		}
	}
	transport := directSpawnTransport{h: h, task: task}
	reply, err := transport.settleNodeResult(t.Context(), *task.Node, result, false)
	if err != nil || reply.RC == 0 || reply.Error != "spawn_failed" {
		t.Fatalf("settleNodeResult = %+v, %v", reply, err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status != "failed" {
		t.Fatalf("status %+v %v, want failed", saved, err)
	}
	final := deliveredSpawnTexts(t, h, destination)
	assertOneSpawnFailedPerLane(t, final)
	if injected := deliveredSpawnTexts(t, h, destination); len(injected) != 0 {
		t.Fatalf("a second flush delivered more: %+v", injected)
	}
	assertCutOffRoleFreed(t, h, server, task)
}
