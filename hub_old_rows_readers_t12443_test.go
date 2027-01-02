package panewire

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Every reader of a stored brief or snapshot body that can start or write
// something, against a row the old-rows clearing emptied.

// clearStoredBrief empties the stored brief of a request with the clearing's
// own rewrite.
func clearStoredBrief(t *testing.T, s *laneInboxStore, requestID string) {
	t.Helper()
	emptied, ok := emptiedBrief(oldRowsPayload(t, s, requestID))
	if !ok {
		t.Fatalf("the payload of %s has no brief to empty", requestID)
	}
	oldRowsExec(t, s, `UPDATE spawn_operations SET payload=? WHERE request_id=?`, emptied, requestID)
}

func clearedHolder(t *testing.T, h *HubServer, job string) hubSpawnTask {
	t.Helper()
	holder, err := h.inbox.store.latestSpawnForJob(t.Context(), job)
	if err != nil {
		t.Fatal(err)
	}
	clearStoredBrief(t, h.inbox.store, holder.Request.RequestID)
	holder, err = h.inbox.store.latestSpawnForJob(t.Context(), job)
	if err != nil || !briefCleared(holder.Request) {
		t.Fatalf("brief not cleared: %+v %v", holder.Request, err)
	}
	return holder
}

func noSuccessor(t *testing.T, h *HubServer, job string) {
	t.Helper()
	var n int
	if err := h.inbox.store.db.QueryRow(`SELECT COUNT(*) FROM spawn_operations WHERE job<>?`, job).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d other operations were claimed", n)
	}
}

func TestOldRowsClearedBriefReviewerQuotaStop_t12443(t *testing.T) {
	f := newQuotaReplaceFixture(t, "reviewer", "mwr-12-p1")
	clearedHolder(t, f.hub, f.job)
	done := make(chan bool, 1)
	go func() {
		_, ok := f.hub.replaceQuotaStopped(t.Context(), "machine-a", quotaStopEvent(f.job, f.stopPool))
		done <- ok
	}()
	f.serveCommands(t, 4) // probe, capture, close, mark_lost
	if <-done {
		t.Fatal("a replacement was reported")
	}
	noSuccessor(t, f.hub, f.job)
	eventually(t, 2*time.Second, "the owner's give-up notice names the reason", func() bool {
		notices := quotaGiveUpNotices(f.destination)
		return len(notices) == 1 && strings.Contains(notices[0].Text, oldRowsBriefCleared)
	})
}

func TestOldRowsClearedBriefImplementerHandover_t12443(t *testing.T) {
	const job = "cleared-job"
	f := handoverFixture(t, job, 1, 0)
	clearedHolder(t, f.hub, job)
	f.holder.Request.Brief = ""
	// No pane or worktree command is sent: sweepReplay serves none.
	f.hub.mu.Lock()
	before := len(f.hub.nodeCommands)
	f.hub.mu.Unlock()
	result := sweepHandoverWithResumes(t, f, window5h(), nil, map[string]any{"found": false, "quota_resumes": 0})
	if result.why != oldRowsBriefCleared {
		t.Fatalf("sweep=%+v", result)
	}
	f.hub.mu.Lock()
	sent := len(f.hub.nodeCommands) - before
	f.hub.mu.Unlock()
	if sent != 0 {
		t.Fatalf("%d node commands left pending", sent)
	}
	if rows, err := f.hub.inbox.store.poolActionsOf(t.Context(), job); err != nil || len(rows) != 0 {
		t.Fatalf("rows=%+v err=%v", rows, err)
	}
	noSuccessor(t, f.hub, job)
	lines := ownerLines(t, f.hub, "pool-exhausted:")
	if len(lines) != 1 || !strings.Contains(lines[0], oldRowsBriefCleared) {
		t.Fatalf("notice=%q", lines)
	}
}

func TestOldRowsClearedBriefLadderStep_t12443(t *testing.T) {
	f := newEscalateFixture(t, "pw-task-42")
	clearedHolder(t, f.hub, f.job)
	result, commands := f.escalate(t, nil)
	if result.Code != oldRowsBriefCleared || result.Job != "" {
		t.Fatalf("result=%+v", result)
	}
	if len(commands) != 0 {
		t.Fatalf("the author's node was asked: %v", commandOps(commands))
	}
	noSuccessor(t, f.hub, f.job)
}

func TestOldRowsClearedBriefLaunchFault_t12443(t *testing.T) {
	h, _, _ := spawnNotifyHubLanes(t, "", "parent")
	task := launchFaultTask(t, h, 90, "")
	node := *task.Node
	node.SuccessorCapable, node.SuccessorEligible = true, true
	task.Node = &node
	clearStoredBrief(t, h.inbox.store, task.Request.RequestID)
	task.Request.Brief = ""
	transport := directSpawnTransport{h: h, task: task}
	result := shellStartFaultResult()
	result.RequestID, result.CompletedAt, result.SuccessorLost = node.RequestID, timeRef(h.now()), true
	if _, err := transport.settleNodeResult(t.Context(), node, result, false); err != nil {
		t.Fatalf("settle: %v", err)
	}
	saved, err := h.inbox.store.spawnTask(t.Context(), task.Request.RequestID)
	if err != nil || saved.Status != "failed" || saved.Outcome.Reason != oldRowsBriefCleared {
		t.Fatalf("status=%q reason=%q err=%v", saved.Status, saved.Outcome.Reason, err)
	}
	noSuccessor(t, h, task.Job)
}

// A placement, a placement retry and a restart's recovery all run here.
func TestOldRowsClearedBriefPlacement_t12443(t *testing.T) {
	h := asyncSpawnHub(t)
	request := durableSpawnRequest()
	if _, _, err := h.inbox.store.claimSpawn(t.Context(), request, "test-job", "parent", h.now()); err != nil {
		t.Fatal(err)
	}
	clearStoredBrief(t, h.inbox.store, request.RequestID)
	task, err := h.inbox.store.spawnTask(t.Context(), request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	h.spawnNewApp = func(io.Writer, io.Writer) (*fleet.App, error) {
		t.Error("placement ran without a brief")
		return nil, errors.New("no app")
	}
	h.executeSpawnTask(t.Context(), task)
	saved, err := h.inbox.store.spawnTask(t.Context(), request.RequestID)
	if err != nil || !spawnTerminalStatus(saved.Status) || saved.Outcome.Reason != oldRowsBriefCleared || saved.Node != nil {
		t.Fatalf("status=%q outcome=%+v err=%v", saved.Status, saved.Outcome, err)
	}
}

func TestOldRowsClearedBriefReplay_t12443(t *testing.T) {
	h := asyncSpawnHub(t)
	request := durableSpawnRequest()
	submit := func(request fleet.Submission) *httptest.ResponseRecorder {
		raw, err := json.Marshal(request)
		if err != nil {
			t.Fatal(err)
		}
		r := httptest.NewRequest(http.MethodPost, "/v1/spawns", bytes.NewReader(raw))
		r.Header.Set("Authorization", "Bearer "+t14OperatorToken)
		w := httptest.NewRecorder()
		h.Handler().ServeHTTP(w, r)
		return w
	}
	if w := submit(request); w.Code != http.StatusAccepted {
		t.Fatalf("accept=%d %s", w.Code, w.Body)
	}
	task, err := h.inbox.store.spawnTask(t.Context(), request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := h.inbox.store.completeSpawn(t.Context(), task, hubSpawnOutcome{RC: 0, Stage: "done", Host: "machine-a", Pane: "w1:p1"}, h.now()); err != nil {
		t.Fatal(err)
	}
	accepted := submit(request)
	clearStoredBrief(t, h.inbox.store, request.RequestID)
	stored := oldRowsPayload(t, h.inbox.store, request.RequestID)
	if w := submit(request); w.Code != accepted.Code || w.Body.String() != accepted.Body.String() || !strings.Contains(w.Body.String(), `"succeeded"`) {
		t.Fatalf("replay=%d %s, was %d %s", w.Code, w.Body, accepted.Code, accepted.Body)
	}
	changed := request
	changed.Brief = "another brief"
	if w := submit(changed); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), "idempotency_payload_conflict") {
		t.Fatalf("changed replay=%d %s", w.Code, w.Body)
	}
	empty := request
	empty.Brief = ""
	if w := submit(empty); w.Code != http.StatusBadRequest {
		t.Fatalf("empty brief=%d %s", w.Code, w.Body)
	}
	if got := oldRowsPayload(t, h.inbox.store, request.RequestID); got != stored {
		t.Fatalf("a replay wrote the brief back: %s", got)
	}

	// A retryable row never ends, so the clearing does not reach it; were it
	// empty, a replay would start no new attempt.
	oldRowsExec(t, h.inbox.store, `UPDATE spawn_operations SET status='retryable' WHERE request_id=?`, request.RequestID)
	oldRowsExec(t, h.inbox.store, `DELETE FROM spawn_reservations WHERE request_id=?`, request.RequestID)
	if w := submit(request); w.Code != http.StatusConflict || !strings.Contains(w.Body.String(), oldRowsBriefCleared) {
		t.Fatalf("retryable replay=%d %s", w.Code, w.Body)
	}
	after, err := h.inbox.store.spawnTask(t.Context(), request.RequestID)
	if err != nil || after.Attempt != task.Attempt || after.Status != "retryable" {
		t.Fatalf("attempt=%d status=%q err=%v", after.Attempt, after.Status, err)
	}
}

// The builders refuse on their own, whoever calls them: a note added to an
// empty brief would otherwise be sent as the whole brief.
func TestOldRowsClearedBriefSuccessorBuilders_t12443(t *testing.T) {
	old := durableSpawnRequest()
	old.Brief = ""
	read := nodeHandoverCheckResult{Branch: "wk/task", Top: "/work/project.test-job"}
	for name, build := range map[string]func() error{
		"quota replacement": func() error {
			_, err := quotaReplacementRequest(old, "test-job", "test-job-q1", "claude", "reviewer")
			return err
		},
		"hand-over": func() error {
			_, err := handoverSuccessorRequest(old, "test-job", "test-job-q1", "claude", "machine-a", window5h(), read, nil)
			return err
		},
		"ladder step": func() error {
			_, err := escalateAuthorSubmission(old, hubEscalateAuthorRequest{Task: "42", Job: "test-job", Profile: "sonnet", Effort: "xhigh"}, "test-job-l1")
			return err
		},
		"launch fault": func() error {
			_, _, err := launchFaultSuccessorRequest(hubSpawnTask{Request: old, Job: "test-job"}, "machine-a")
			return err
		},
	} {
		if err := build(); !errors.Is(err, errBriefCleared) {
			t.Errorf("%s: %v, want %s", name, err, oldRowsBriefCleared)
		}
	}
}

// Readers that need only what a request names still read a cleared one.
func TestOldRowsClearedBriefKeepsItsIdentity_t12443(t *testing.T) {
	request := durableSpawnRequest()
	request.Args = append(request.Args, "--effort", "high", "--containment", "hk:42")
	for i, arg := range request.Args {
		if arg == "-m" {
			request.Args[i+1] = "sonnet"
		}
	}
	request.Brief = ""
	spawn, err := storedSpawn(request)
	if err != nil || spawn.Job != "test-job" || spawn.Role != "implementer" {
		t.Fatalf("spawn=%+v err=%v", spawn, err)
	}
	if request.Brief != "" {
		t.Fatal("the caller's request was changed")
	}
	if got := livePlacedProfile(hubSpawnTask{Request: request, Status: "succeeded"}); got != "sonnet" {
		t.Fatalf("placed profile=%q", got)
	}
	submission, spawn, _, err := validateLadderHolder(request, "A", "parent")
	if err != nil || spawn.Job != "test-job" || !briefCleared(submission) {
		t.Fatalf("ladder holder=%+v %v", spawn, err)
	}
}

func TestOldRowsClearedSnapshotReaders_t12443(t *testing.T) {
	h := asyncSpawnHub(t)
	s := h.inbox.store
	request := durableSpawnRequest()
	if _, _, err := s.claimSpawn(t.Context(), request, "test-job", "parent", h.now()); err != nil {
		t.Fatal(err)
	}
	task, err := s.spawnTask(t.Context(), request.RequestID)
	if err != nil {
		t.Fatal(err)
	}
	id := request.RequestID
	oldRowsSnapshot(t, s, id, task.Attempt, 1, oldRowsClearedSnapshot)
	row := func() string {
		t.Helper()
		var recorded int
		var body string
		if err := s.db.QueryRow(`SELECT recorded,payload FROM spawn_placement_snapshots WHERE request_id=? AND attempt=?`, id, task.Attempt).Scan(&recorded, &body); err != nil {
			t.Fatal(err)
		}
		var outbox int
		if err := s.db.QueryRow(`SELECT COUNT(*) FROM placement_record_outbox`).Scan(&outbox); err != nil {
			t.Fatal(err)
		}
		return strings.Join([]string{body, string(rune('0' + recorded)), string(rune('0' + outbox))}, " ")
	}
	const untouched = "{} 1 0"
	check := func(step string) {
		t.Helper()
		if got := row(); got != untouched {
			t.Fatalf("%s left %q", step, got)
		}
	}

	payload, _, recorded, err := s.spawnPlacementSnapshot(t.Context(), id, task.Attempt)
	if err != nil || payload != nil || !recorded {
		t.Fatalf("payload=%q recorded=%v err=%v", payload, recorded, err)
	}
	transport := &directSpawnTransport{h: h, task: task}
	if _, chosen := transport.savedPlacementChoice(t.Context(), "", ""); chosen {
		t.Fatal("a choice was read from a cleared body")
	}
	h.deliverPlacementRecord(t.Context(), id, task.Attempt)
	check("the delivery")

	// A deferred save of the attempt, with a base or without, is dropped.
	deferred := placementDeferredSave{RequestID: id, Attempt: task.Attempt, Payload: []byte(`{"chosen":"machine-a"}`)}
	for name, base := range map[string]*placementDeferredBase{
		"without a base": nil,
		"with a base":    {Exists: true, Payload: []byte(`{"chosen":"machine-b"}`)},
		"with no row":    {},
	} {
		deferred.Base = base
		resolved, _, err := h.recoverDeferredPlacementSnapshot(t.Context(), deferred)
		if err != nil || !resolved {
			t.Fatalf("%s: resolved=%v err=%v", name, resolved, err)
		}
		check("the deferred save " + name)
	}

	if err := os.WriteFile(h.inbox.deferredPath, []byte("damaged"), 0o600); err != nil {
		t.Fatal(err)
	}
	h.placementAppMu.Lock()
	h.placementDeferredSaves, h.placementDeferredLoaded = nil, false // read the file again
	h.placementAppMu.Unlock()
	if release, err := h.lockPlacementTrace(t.Context(), task, true); err == nil {
		release()
		t.Fatal("a replay took a cleared body for a trace")
	}
	check("the replay")

	// An unrecorded body is never cleared; were it, no record would be written
	// from it and none would be owed.
	oldRowsExec(t, s, `UPDATE spawn_placement_snapshots SET recorded=0 WHERE request_id=?`, id)
	oldRowsExec(t, s, `INSERT INTO placement_record_outbox(request_id,attempt) VALUES(?,?)`, id, task.Attempt)
	pending, err := s.pendingPlacementSnapshots(t.Context())
	if err != nil || len(pending) != 0 {
		t.Fatalf("pending=%+v err=%v", pending, err)
	}
	tx, err := s.beginTx(context.WithoutCancel(t.Context()))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.freezeSpawnPlacementForRetry(t.Context(), tx, task); err != nil {
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	if got := row(); got != "{} 0 1" {
		t.Fatalf("the freeze left %q", got)
	}
}
