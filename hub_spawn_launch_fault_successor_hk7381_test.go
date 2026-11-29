package panewire

import (
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func TestCleanedLaunchFaultQueuesOneSuccessorAndOnlySuccessNotice_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	old := launchFaultTask(t, h, 31, "")
	node := *old.Node
	node.SuccessorEligible = true
	old.Node = &node
	transport := directSpawnTransport{h: h, task: old}
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt, result.SuccessorLost = node.RequestID, timeRef(h.now()), true
	_, err := transport.settleNodeResult(t.Context(), node, result, false)
	var hubErr *fleet.HubError
	if !errors.As(err, &hubErr) || hubErr.Kind != "hub_spawn_pending" {
		t.Fatalf("settle result = %v, want pending successor", err)
	}

	oldSaved, err := h.inbox.store.spawnTask(t.Context(), old.Request.RequestID)
	if err != nil || oldSaved.Status != "lost" || oldSaved.Outcome.Reason != "launch_fault(shell_start_fault)" {
		t.Fatalf("predecessor = status %q outcome %+v err %v, want terminal lost launch_fault", oldSaved.Status, oldSaved.Outcome, err)
	}
	nextID := launchFaultSuccessorRequestID(old.Request.RequestID)
	next, err := h.inbox.store.spawnTask(t.Context(), nextID)
	if err != nil || next.Job == old.Job || next.Status != "accepted" {
		t.Fatalf("successor = job %q status %q err %v", next.Job, next.Status, err)
	}
	if hubSpawnArg(next.Request.Args, "--parent-job") != old.Job || hubSpawnArg(next.Request.Args, "--exclude-host") != "machine-a" || hubSpawnArg(next.Request.Args, "--task") != "" {
		t.Fatalf("successor args = %v, want parent lineage, host exclusion and inherited task", next.Request.Args)
	}
	var role string
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT task_role FROM spawn_reservations WHERE request_id=?`, nextID).Scan(&role); err != nil || role != "732131:implementer" {
		t.Fatalf("successor task role = %q err %v", role, err)
	}
	var oldNotices int
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM spawn_notifications WHERE request_id=?`, old.Request.RequestID).Scan(&oldNotices); err != nil || oldNotices != 0 {
		t.Fatalf("predecessor notices = %d err %v, want none", oldNotices, err)
	}
	if _, err = h.inbox.store.completeSpawn(t.Context(), next, hubSpawnOutcome{RC: 0}, h.now().UTC()); err != nil {
		t.Fatal(err)
	}
	var successorNotices int
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM spawn_notifications WHERE request_id=? AND owner='parent'`, nextID).Scan(&successorNotices); err != nil || successorNotices != 1 {
		t.Fatalf("successor notices = %d err %v, want one SPAWNED", successorNotices, err)
	}
}

func TestCleanedLaunchFaultSuccessorTransactionSurvivesRestart_hk7381(t *testing.T) {
	path := filepath.Join(t.TempDir(), "inbox.sqlite3")
	newHub := func() *HubServer {
		h, err := NewHubServer(HubServerConfig{Tokens: map[string]string{"operator": t14OperatorToken, "machine-a": "node-token"}, InboxStorePath: path})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = h.Close() })
		return h
	}
	h := newHub()
	old := launchFaultTask(t, h, 32, "")
	node := *old.Node
	node.SuccessorEligible = true
	old.Node = &node
	next, job, err := launchFaultSuccessorRequest(old, node.Machine)
	if err != nil {
		t.Fatal(err)
	}
	outcome := hubSpawnOutcome{RC: 70, Stage: "launch", Reason: "launch_fault(shell_start_fault)", Host: node.Machine, NodeResult: true}
	if _, created, err := h.inbox.store.replaceSpawnLaunchFaultWithSuccessor(t.Context(), old, next, job, outcome, h.now().UTC()); err != nil || !created {
		t.Fatalf("replace successor created=%v err=%v", created, err)
	}
	if err = h.Close(); err != nil {
		t.Fatal(err)
	}
	h = newHub()
	predecessor, err := h.inbox.store.spawnTask(t.Context(), old.Request.RequestID)
	if err != nil || predecessor.Status != "lost" {
		t.Fatalf("restarted predecessor status=%q err=%v", predecessor.Status, err)
	}
	restored, err := h.inbox.store.spawnTask(t.Context(), next.RequestID)
	if err != nil || restored.Job != job || restored.Status != "accepted" {
		t.Fatalf("restarted successor job=%q status=%q err=%v", restored.Job, restored.Status, err)
	}
	if _, created, err := h.inbox.store.replaceSpawnLaunchFaultWithSuccessor(t.Context(), old, next, job, outcome, h.now().UTC()); err != nil || created {
		t.Fatalf("replayed transition created=%v err=%v, want existing successor", created, err)
	}
	var count int
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM spawn_operations WHERE replaced_from=? AND replaced_reason='claim'`, old.Job).Scan(&count); err != nil || count != 1 {
		t.Fatalf("successors after replay = %d err %v, want exactly one", count, err)
	}
}

func TestCleanedLaunchFaultSuccessorLimitEndsWithOneFailure_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTaskWithJob(t, h, 33, "", "launch-fault-33-q1-q2")
	node := *task.Node
	node.SuccessorCapable = true
	task.Node = &node
	transport := directSpawnTransport{h: h, task: task}
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt = node.RequestID, timeRef(h.now())
	if _, err := transport.settleNodeResult(t.Context(), node, result, false); err != nil {
		t.Fatalf("settle at successor limit: %v", err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status != "failed" || saved.Outcome.Reason != "launch_fault(shell_start_fault)" {
		t.Fatalf("limit outcome = status %q reason %q err %v", saved.Status, saved.Outcome.Reason, err)
	}
	var successors, notices int
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM spawn_operations WHERE replaced_from=?`, task.Job).Scan(&successors); err != nil {
		t.Fatal(err)
	}
	if err = h.inbox.store.db.QueryRowContext(t.Context(), `SELECT COUNT(*) FROM spawn_notifications WHERE request_id=? AND result LIKE '%launch_fault(shell_start_fault)%'`, task.Request.RequestID).Scan(&notices); err != nil {
		t.Fatal(err)
	}
	if successors != 0 || notices != 1 {
		t.Fatalf("successors=%d failure notices=%d, want no successor and one final SPAWN_FAILED", successors, notices)
	}
}

func timeRef(value time.Time) *time.Time { return &value }
