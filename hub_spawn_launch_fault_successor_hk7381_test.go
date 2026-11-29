package panewire

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
	statusRequest := httptest.NewRequest(http.MethodGet, "/v1/spawns/"+old.Request.RequestID, nil)
	statusRequest.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	statusRequest.SetPathValue("request_id", old.Request.RequestID)
	statusResponse := httptest.NewRecorder()
	h.handleSpawnOperation(statusResponse, statusRequest)
	var publicStatus struct {
		Status            string `json:"status"`
		ReplacedByRequest string `json:"replaced_by_request_id"`
		ReplacedByJob     string `json:"replaced_by_job_id"`
	}
	if err := json.Unmarshal(statusResponse.Body.Bytes(), &publicStatus); err != nil || statusResponse.Code != http.StatusOK || publicStatus.Status != "replaced" {
		t.Fatalf("predecessor status code=%d value=%+v err=%v", statusResponse.Code, publicStatus, err)
	}
	nextID := launchFaultSuccessorRequestID(old.Request.RequestID)
	next, err := h.inbox.store.spawnTask(t.Context(), nextID)
	if err != nil || next.Job == old.Job || next.Status != "accepted" {
		t.Fatalf("successor = job %q status %q err %v", next.Job, next.Status, err)
	}
	if publicStatus.ReplacedByRequest != nextID || publicStatus.ReplacedByJob != next.Job {
		t.Fatalf("predecessor replacement link = %+v, want request %s job %s", publicStatus, nextID, next.Job)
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

func TestLaunchFaultSuccessorKeepsReviewerMetadataAndAddsReport_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 34, "")
	for i, arg := range task.Request.Args {
		if arg == "--role" {
			task.Request.Args[i+1] = "reviewer"
		}
	}
	task.Request.Args = append(task.Request.Args, "--author-family", "anthropic", "--builder-job", "builder-34")
	task.Request.Args = removeHubArgPair(task.Request.Args, "--report")
	task.Request.Args = removeHubArgPair(task.Request.Args, "--report-relative")
	task.Request.Brief = "Review the submitted implementation."
	next, _, err := launchFaultSuccessorRequest(task, "machine-a")
	if err != nil {
		t.Fatal(err)
	}
	if hubSpawnArg(next.Args, "--parent-job") != task.Job || hubSpawnArg(next.Args, "--task") != "" || hubSpawnArg(next.Args, "--author-family") != "anthropic" || hubSpawnArg(next.Args, "--builder-job") != "builder-34" {
		t.Fatalf("review successor args = %v", next.Args)
	}
	if hubSpawnArg(next.Args, "--report-relative") == "" || next.Brief != task.Request.Brief || strings.Contains(next.Brief, "quota limit") {
		t.Fatalf("review successor report=%q brief=%q", hubSpawnArg(next.Args, "--report-relative"), next.Brief)
	}
	if _, err := fleet.ValidateSubmission(next); err != nil {
		t.Fatalf("review successor submission validation: %v", err)
	}
}

func TestLaunchFaultReviewerSuccessorMovesBuilderReportToItsDirectory_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 35, "")
	for i, arg := range task.Request.Args {
		if arg == "--role" {
			task.Request.Args[i+1] = "reviewer"
		}
	}
	task.Request.Args = append(task.Request.Args, "--author-family", "anthropic", "--builder-job", "builder-35", "--report-relative", "builder-35/report.md")
	next, job, err := launchFaultSuccessorRequest(task, "machine-a")
	if err != nil {
		t.Fatal(err)
	}
	if got := hubSpawnArg(next.Args, "--report-relative"); got != job+"/report.md" {
		t.Fatalf("successor report=%q, want its own directory %s/report.md", got, job)
	}
	if _, err := fleet.ValidateSubmission(next); err != nil {
		t.Fatalf("review successor submission validation: %v", err)
	}
}

func TestLaunchFaultSuccessorOmitsQuotaContinuationAndAddsReport_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 44, "")
	task.Request.Brief = "The failed attempt never started this work."
	next, job, err := launchFaultSuccessorRequest(task, "machine-a")
	if err != nil {
		t.Fatal(err)
	}
	if next.Brief != task.Request.Brief || strings.Contains(next.Brief, "quota limit") || strings.Contains(next.Brief, "Continue the earlier job") {
		t.Fatalf("successor brief carries a false quota continuation: %q", next.Brief)
	}
	if report := hubSpawnArg(next.Args, "--report-relative"); report != job+"/report.md" {
		t.Fatalf("successor report=%q, want %s/report.md", report, job)
	}
}

func removeHubArgPair(args []string, flag string) []string {
	for i := len(args) - 2; i >= 0; i-- {
		if args[i] == flag {
			args = append(args[:i], args[i+2:]...)
		}
	}
	return args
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

func TestLaunchFaultSuccessorSettlesAfterDeadlineFence_hk7381(t *testing.T) {
	for i, storedStatus := range []string{"deadline_exceeded", "deadline_exceeded_grant"} {
		t.Run(storedStatus, func(t *testing.T) {
			h, _, _ := spawnNotifyHubLanes(t, "", "parent")
			old := launchFaultTask(t, h, 40+i, "")
			node := *old.Node
			node.SuccessorCapable, node.SuccessorEligible = true, true
			old.Node = &node
			if _, err := h.inbox.store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET status=? WHERE request_id=?`, storedStatus, old.Request.RequestID); err != nil {
				t.Fatal(err)
			}
			transport := directSpawnTransport{h: h, task: old}
			result := shellStartFaultResult()
			result.RequestID, result.CompletedAt, result.SuccessorLost = node.RequestID, timeRef(h.now()), true
			_, err := transport.settleNodeResult(t.Context(), node, result, true)
			var hubErr *fleet.HubError
			if !errors.As(err, &hubErr) || hubErr.Kind != "hub_spawn_pending" {
				t.Fatalf("settle deadline-fenced result: %v, want pending successor", err)
			}
			saved, err := h.inbox.store.spawnTask(t.Context(), old.Request.RequestID)
			if err != nil || saved.Status != "lost" {
				t.Fatalf("predecessor status=%q err=%v, want lost", saved.Status, err)
			}
			if _, err := h.inbox.store.spawnTask(t.Context(), launchFaultSuccessorRequestID(old.Request.RequestID)); err != nil {
				t.Fatalf("successor missing after deadline fence: %v", err)
			}
		})
	}
}

func TestSubmitWindowAtSuccessorLimitStillMovesToNextHost_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTaskWithJob(t, h, 43, "", "launch-fault-43-q1-q2")
	node := *task.Node
	node.SuccessorCapable = true
	transport := directSpawnTransport{h: h, task: task}
	result := hubSpawnResult{RC: 70, Error: "submit_window", Stage: "launch", Retryable: true, RequestID: node.RequestID, CompletedAt: timeRef(h.now())}
	if _, err := transport.settleNodeResult(t.Context(), node, result, false); err != nil {
		t.Fatalf("settle submit window: %v", err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status == "failed" || saved.Status == "lost" {
		t.Fatalf("submit-window status=%q err=%v, want nonterminal retry behavior", saved.Status, err)
	}
}

func TestSuccessorIneligibleConsultDoesNotLookLikeLimitExhaustion_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 45, "")
	for i, arg := range task.Request.Args {
		if arg == "--role" {
			task.Request.Args[i+1] = "consult"
		}
	}
	task.Request.Args = append(task.Request.Args, "--author-family", "anthropic")
	node := *task.Node
	node.Args = append([]string(nil), task.Request.Args...)
	node.SuccessorCapable = true
	if launchFaultSuccessorEligible(task) {
		t.Fatal("consult unexpectedly eligible for parent-job successor")
	}
	if launchFaultSuccessorLimitReached(task, node, shellStartFaultResult()) {
		t.Fatal("consult ineligibility was treated as exhausted successor limit")
	}
	limited := task
	limited.Job = "launch-fault-limit-q1-q2"
	if !launchFaultSuccessorLimitReached(limited, node, shellStartFaultResult()) {
		t.Fatal("exhausted successor name budget did not trigger the limit")
	}
}

func TestIneligibleConsultShellStartFaultStillRetriesNextHost_hk7381(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 46, "")
	for i, arg := range task.Request.Args {
		if arg == "--role" {
			task.Request.Args[i+1] = "consult"
		}
	}
	task.Request.Args = append(task.Request.Args, "--author-family", "anthropic")
	node := *task.Node
	node.Args = append([]string(nil), task.Request.Args...)
	node.SuccessorCapable = true
	transport := directSpawnTransport{h: h, task: task}
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt = node.RequestID, timeRef(h.now())
	if _, err := transport.settleNodeResult(t.Context(), node, result, false); err != nil {
		t.Fatalf("settle consult shell fault: %v", err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status == "failed" {
		t.Fatalf("consult shell-fault status=%q err=%v, want next-host retry", saved.Status, err)
	}
}

func timeRef(value time.Time) *time.Time { return &value }
