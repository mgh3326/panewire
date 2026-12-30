package panewire

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket/wsjson"
	"github.com/mgh3326/panewire/internal/fleet"
)

func runLandingLoginScreenHubSpawn(t *testing.T, retryable bool, capture string) hubSpawnResult {
	t.Helper()
	client := quotaClient(t)
	client.spawnConfigPath = t14SpawnConfig(t, t.TempDir())
	client.jobsInboxRoot = t.TempDir()
	dir := filepath.Join(client.jobsInboxRoot, "jobs", "job-11931")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "spawn-failure-123.txt"), []byte(capture), 0o600); err != nil {
		t.Fatal(err)
	}
	client.spawnEngine = func(context.Context, fleet.LaunchDir, string, string, string, string, time.Time, []string) (*hubSpawnOutput, fleet.Execution) {
		output := &hubSpawnOutput{}
		_, _ = output.Write([]byte("BRIEF_SUBMISSION_UNCONFIRMED: session=s pane=w:p1; harness shows its login screen\n"))
		output.jobID = "job-11931"
		return output, fleet.Execution{RC: fleet.ExitSubmitUnconfirmed, Stage: "landing", Retryable: retryable}
	}
	return client.runHubSpawn(t.Context(), hubOutboundMessage{
		RequestID: t14RequestID(11931), CWDKey: "repo-a", BriefInline: "brief", WaitSeconds: 1,
		Args: []string{"--job", "job-11931", "-m", "agy-flash38-medium"},
	})
}

func TestLoginScreenRetryReachesHubAndPlacesNextCandidate(t *testing.T) {
	nodeResult := runLandingLoginScreenHubSpawn(t, true, agyNewLoginScreen)
	if nodeResult.RC != fleet.ExitAuthUnavailable || !nodeResult.Retryable || spawnResultReason(nodeResult) != "spawn_failed:auth_unavailable" {
		t.Fatalf("node result=%+v reason=%q, want rc=88 retryable auth_unavailable", nodeResult, spawnResultReason(nodeResult))
	}
	if !strings.Contains(nodeResult.StdoutTail, loginScreenAuthMessage) {
		t.Fatalf("tail=%q, want %q", nodeResult.StdoutTail, loginScreenAuthMessage)
	}

	h, _, _ := spawnNotifyHubLane(t, "", "operator-desk")
	server := httptest.NewServer(h.Handler())
	defer server.Close()
	node := t14Node(t, h, server, true)

	request := autoSpawnRequest()
	task, _, err := h.inbox.store.claimSpawn(t.Context(), request, "job-11931", "parent", time.Now())
	if err != nil {
		t.Fatal(err)
	}
	transport := &directSpawnTransport{h: h, task: task}
	type answer struct {
		reply fleet.HubSpawnReply
		err   error
	}
	done := make(chan answer, 1)
	nodeReq := refusalNodeRequest(request, 11931, "machine-a")
	nodeReq.Args = []string{"--job", "job-11931", "-m", "agy-flash38-medium", "-l", "job-11931", "--role", "implementer"}
	go func() {
		reply, err := dispatchPlacedSpawn(boundedContext(t), transport, nodeReq)
		done <- answer{reply, err}
	}()
	sent := t14ReadNodeSpawn(t, node)
	if err := wsjson.Write(t.Context(), node, map[string]any{
		"type":        "job.spawn.result",
		"request_id":  sent.RequestID,
		"rc":          nodeResult.RC,
		"job_id":      nodeResult.JobID,
		"pane":        nodeResult.Pane,
		"error":       nodeResult.Error,
		"stage":       nodeResult.Stage,
		"retryable":   nodeResult.Retryable,
		"stdout_tail": nodeResult.StdoutTail,
	}); err != nil {
		t.Fatal(err)
	}
	got := <-done
	if got.err != nil || got.reply.RC != fleet.ExitAuthUnavailable {
		t.Fatalf("dispatch reply=%+v err=%v, want rc=88", got.reply, got.err)
	}

	saved, err := h.inbox.store.spawnTask(t.Context(), request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if saved.Status != "accepted" || saved.Node != nil {
		t.Fatalf("saved task=%+v, want unbound accepted for retry", saved)
	}
	if len(saved.Exclusions) != 1 || saved.Exclusions[0].Machine != "machine-a" || saved.Exclusions[0].Profile != "agy-flash38-medium" || saved.Exclusions[0].Reason != "spawn_failed:auth_unavailable" {
		t.Fatalf("exclusions=%+v, want agy-flash38-medium on machine-a excluded for auth_unavailable", saved.Exclusions)
	}
	next := boundaryTestNode(saved, 11932, "machine-a")
	next.Args = []string{"-m", "codex-terra61-high"}
	placed, err := h.inbox.store.bindSpawn(t.Context(), request.RequestID, saved.Attempt, next, time.Now().UTC())
	if err != nil || placed.Status != "bound" || placed.Node == nil || placed.Node.RequestID != next.RequestID {
		t.Fatalf("next candidate bind failed: placed=%+v err=%v", placed, err)
	}
}
