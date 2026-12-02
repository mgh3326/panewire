package panewire

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

func (f *escalateFixture) postEscalateAuthor(t *testing.T, request hubEscalateAuthorRequest, token string, wantStatus int) hubEscalateAuthorResult {
	t.Helper()
	status, _, raw := t14HTTP(t, "POST", f.server.URL+"/v1/jobs/escalate-author", token, request)
	if status != wantStatus {
		t.Fatalf("HTTP %d, want %d: %s", status, wantStatus, raw)
	}
	var result hubEscalateAuthorResult
	if status != http.StatusUnauthorized {
		if err := json.Unmarshal(raw, &result); err != nil {
			t.Fatal(err)
		}
	}
	return result
}

func (f *escalateFixture) withdrawLadderStep(t *testing.T, request hubEscalateAuthorRequest, want string) {
	t.Helper()
	result := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusOK)
	if result.Code != want {
		t.Fatalf("withdraw got %+v, want %s", result, want)
	}
}

func (f *escalateFixture) assertWithdrawnLadderStep(t *testing.T, request hubEscalateAuthorRequest, wantRole string) {
	t.Helper()
	store := f.hub.inbox.store
	if stage, err := store.latestLadderSpawnForJob(t.Context(), f.job+"-l1"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("successor operation survives: %s, %v", stage.Status, err)
	}
	if row, found := f.owed(t); found {
		t.Fatalf("owed row survives: %+v", row)
	}
	_, role, _, err := store.spawnRoleOwner(t.Context(), "42:implementer")
	if role != wantRole || (wantRole == "" && !errors.Is(err, sql.ErrNoRows)) || (wantRole != "" && err != nil) {
		t.Fatalf("role owner %q, %v; want %q", role, err, wantRole)
	}
	rows, err := store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	var notices []string
	for _, row := range rows {
		if strings.Contains(row.Event.Text, "withdrawn:") {
			notices = append(notices, row.Event.Text)
		}
	}
	if len(notices) != 1 || !strings.Contains(notices[0], "withdrawn: "+request.WithdrawReason) {
		t.Fatalf("want exactly one withdrawal notice for %s, got %q", request.WithdrawReason, notices)
	}
}

func TestEscalateAuthorWithdrawDeferred(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	request := f.request()
	if got := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusOK); got.Code != "deferred" || got.ExpiresAt == "" {
		t.Fatalf("want deferred with expiry, got %+v", got)
	}
	request.WithdrawReason = "pr_closed"
	f.postEscalateAuthor(t, request, "node-token", http.StatusUnauthorized)
	wrong := request
	wrong.Round++
	f.withdrawLadderStep(t, wrong, "unknown")
	if row, found := f.owed(t); !found || row.Round != request.Round {
		t.Fatalf("withdrawing a different round changed the owed step: %+v", row)
	}
	f.withdrawLadderStep(t, request, "withdrawn")
	f.assertWithdrawnLadderStep(t, request, f.job)

	f.update(func() { f.paneStatus = "" })
	f.hub.resumeDeferredLadderSteps(t.Context())
	clock.Advance(25 * time.Hour)
	f.hub.expireStagedLadderSteps(t.Context())
	f.hub.resumeDeferredLadderSteps(t.Context())
	retry := request
	retry.WithdrawReason = ""
	if got := f.postEscalateAuthor(t, retry, t14OperatorToken, http.StatusOK); got.Code != "withdrawn" {
		t.Fatalf("retry after withdrawal got %+v", got)
	}
	retry.WithdrawReason = "pr_merged"
	f.withdrawLadderStep(t, retry, "already_ended")
	f.withdrawLadderStep(t, wrong, "unknown")
	f.assertWithdrawnLadderStep(t, request, f.job)
}

func (f *escalateFixture) stageUnboundSuccessor(t *testing.T, now time.Time) {
	t.Helper()
	request := f.request()
	store := f.hub.inbox.store
	holder, err := store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	next, err := escalateAuthorSubmission(holder.Request, request, f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	next.LadderStep = &fleet.LadderStepIdentity{Parent: f.job, Round: request.Round, PR: request.PR}
	if _, _, err := store.claimSpawnReplacing(t.Context(), next, f.job+"-l1", "parent", now, holder.Request.RequestID, "42:implementer", "staged", ""); err != nil {
		t.Fatal(err)
	}
}

func TestEscalateAuthorWithdrawUnbound(t *testing.T) {
	f, clock := deferFixture(t)
	request := f.request()
	f.stageUnboundSuccessor(t, clock.Now())
	request.WithdrawReason = "pr_merged"
	f.withdrawLadderStep(t, request, "withdrawn")
	clock.Advance(25 * time.Hour)
	f.hub.expireStagedLadderSteps(t.Context())
	f.hub.resumeDeferredLadderSteps(t.Context())
	f.withdrawLadderStep(t, request, "already_ended")
	f.assertWithdrawnLadderStep(t, request, f.job)
}

func TestEscalateAuthorWithdrawKeepsFreshRoleFree(t *testing.T) {
	f := newEscalateChainFixture(t, "pw-task-withdraw-q1", "pw-task-withdraw", handoverFixtureRequest)
	store := f.hub.inbox.store
	holder, err := store.latestSpawnForJob(t.Context(), f.job)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(t.Context(), `UPDATE spawn_reservations SET task_role=NULL WHERE request_id=?`, holder.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	pause, reached, release := pauseLadderCall()
	defer release()
	f.hub.ladderBeforeBind = pause
	escalating := f.startEscalateAuthor(t, f.request())
	awaitLadderBarrier(t, reached, "first binding")
	if _, job, _, err := store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job+"-l1" {
		t.Fatalf("the stage must claim the free role: %q, %v", job, err)
	}
	request := f.withdrawPausedEscalation(t)
	release()
	got := t14Result(t, escalating)
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "withdrawn" {
		t.Fatalf("escalation after withdrawal: HTTP %d %s (%v)", got.status, got.body, err)
	}
	f.assertWithdrawnLadderStep(t, request, "")
	if ops := commandOps(f.take()); ladderActingCloseSent(ops) {
		t.Fatalf("withdrawn step sent a close: %v", ops)
	}
}

func TestEscalateAuthorWithdrawRetainsAmbiguousLegacyRole(t *testing.T) {
	f := newEscalateChainFixture(t, "pw-task-withdraw-legacy-q1", "pw-task-withdraw-legacy", handoverFixtureRequest)
	f.stageUnboundSuccessor(t, f.hub.now())
	store := f.hub.inbox.store
	stage, err := store.latestLadderSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	stage.Request.LadderStep.RoleFrom = nil
	payload, err := json.Marshal(stage.Request)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.db.ExecContext(t.Context(), `UPDATE spawn_operations SET payload=? WHERE request_id=?`, string(payload), stage.Request.RequestID); err != nil {
		t.Fatal(err)
	}
	request := f.request()
	request.WithdrawReason = "pr_closed"
	got := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusServiceUnavailable)
	if !strings.Contains(got.Reason, "role transfer") {
		t.Fatalf("withdrawal must name the unresolved role transfer: %+v", got)
	}
	if _, job, _, err := store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != stage.Job {
		t.Fatalf("the stage must retain its role until explicit resolution: %q, %v", job, err)
	}
	if withdrawn, err := store.ladderWithdrawn(t.Context(), request); err != nil || withdrawn {
		t.Fatalf("an unresolved withdrawal must leave no committed notice: %v, %v", withdrawn, err)
	}
}

func (f *escalateFixture) newWithdrawalPeer(t *testing.T) (*HubServer, string) {
	t.Helper()
	peer, err := NewHubServer(HubServerConfig{
		Tokens:         map[string]string{"operator": t14OperatorToken},
		InboxStorePath: f.storePath,
		Logger:         slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	peer.spawnNewApp = f.hub.spawnNewApp
	server := httptest.NewServer(peer.Handler())
	t.Cleanup(server.Close)
	return peer, server.URL + "/v1/jobs/escalate-author"
}

func TestEscalateAuthorWithdrawFencesActivationAcrossHubs(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-withdraw-shared", true)
	f.stageBoundLiveSuccessor(t)
	f.fenceAnswer = nodeLadderClosed
	f.explicitRebind = true
	_, peerURL := f.newWithdrawalPeer(t)
	pause, reached, release := pauseLadderCall()
	defer release()
	f.hub.ladderBeforeTaskCheck = pause
	f.hub.ladderAfterCommit = func() error {
		if f.stageOutcome(t) == stageActivated {
			return errors.New("withdrawn stage was accepted")
		}
		return nil
	}
	request := f.request()
	escalating := f.startEscalateAuthor(t, request)
	awaitLadderBarrier(t, reached, "the final task check before acceptance")
	request.WithdrawReason = "pr_merged"
	status, _, raw := t14HTTP(t, "POST", peerURL, t14OperatorToken, request)
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(raw, &result); err != nil || status != http.StatusOK || result.Code != "bound" {
		t.Fatalf("peer withdrawal: HTTP %d %s (%v)", status, raw, err)
	}
	release()
	got := t14Result(t, escalating)
	if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "withdrawn" {
		t.Fatalf("settlement after peer withdrawal: HTTP %d %s (%v)", got.status, got.body, err)
	}
	f.assertWithdrawnLadderStep(t, request, "")
}

func TestEscalateAuthorWithdrawNewerOwedRoundFencesOlderStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-withdraw-older-owed", true)
	f.answer = nodeLadderClosed
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderDeadline] = true
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderRecovery] = true
	f.hub.mu.Unlock()
	older := f.request()
	f.update(func() { f.paneStatus = "working" })
	if got := f.postEscalateAuthor(t, older, t14OperatorToken, http.StatusOK); got.Code != deferredCode {
		t.Fatalf("want deferred, got %+v", got)
	}
	f.update(func() { f.paneStatus = "" })
	peer, peerURL := f.newWithdrawalPeer(t)
	beforeOldStep, oldStep, releaseOldStep := pauseLadderCall()
	beforeNewStep, newStep, releaseNewStep := pauseLadderCall()
	beforeBind, binding, releaseBind := pauseLadderCall()
	defer releaseOldStep()
	defer releaseNewStep()
	defer releaseBind()
	f.hub.ladderBeforeStep = beforeOldStep
	f.hub.ladderBeforeBind = beforeBind
	peer.ladderBeforeStep = beforeNewStep
	runningOld := f.startEscalateAuthor(t, older)
	awaitLadderBarrier(t, oldStep, "old owed step")
	newer := older
	newer.Round++
	runningNew := t14HTTPAsync(t, "POST", peerURL, t14OperatorToken, newer)
	awaitLadderBarrier(t, newStep, "new owed step")
	if row, found := f.owed(t); !found || row.Round != newer.Round {
		t.Fatalf("the newer round must own the owed row: %+v, %v", row, found)
	}
	releaseOldStep()
	var finishedOld bool
	select {
	case <-binding:
	case got := <-runningOld:
		finishedOld = true
		var result hubEscalateAuthorResult
		if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "pending" {
			t.Fatalf("old step after the owed move: HTTP %d %s (%v)", got.status, got.body, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("old step did not return or reach the binding barrier")
	}
	newer.WithdrawReason = "pr_closed"
	got := t14Result(t, t14HTTPAsync(t, "POST", peerURL, t14OperatorToken, newer))
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "withdrawn" {
		t.Fatalf("withdrawing the newer round: HTTP %d %s (%v)", got.status, got.body, err)
	}
	releaseBind()
	if !finishedOld {
		t14Result(t, runningOld)
	}
	releaseNewStep()
	t14Result(t, runningNew)
	f.assertPausedStepWithdrawn(t, newer)
}

func TestEscalateAuthorWithdrawOwedMoveKeepsAnAlreadyClaimedStage(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-withdraw-claim-wins", true)
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderDeadline] = true
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderRecovery] = true
	f.hub.mu.Unlock()
	older := f.request()
	f.update(func() { f.paneStatus = "working" })
	if got := f.postEscalateAuthor(t, older, t14OperatorToken, http.StatusOK); got.Code != deferredCode {
		t.Fatalf("want deferred, got %+v", got)
	}
	f.update(func() { f.paneStatus = "" })
	peer, peerURL := f.newWithdrawalPeer(t)
	beforeTask, checkingTask, releaseTask := pauseLadderCall()
	beforeBind, binding, releaseBind := pauseLadderCall()
	defer releaseTask()
	defer releaseBind()
	newApp := peer.spawnNewApp
	peer.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		app, err := newApp(out, errout)
		if err != nil {
			return nil, err
		}
		taskState := app.TaskState
		app.TaskState = func(ctx context.Context, task string) (fleet.TaskStatus, error) {
			beforeTask()
			return taskState(ctx, task)
		}
		return app, nil
	}
	f.hub.ladderBeforeBind = beforeBind
	newer := older
	newer.Round++
	runningNew := t14HTTPAsync(t, "POST", peerURL, t14OperatorToken, newer)
	awaitLadderBarrier(t, checkingTask, "newer round's task check")
	runningOld := f.startEscalateAuthor(t, older)
	awaitLadderBarrier(t, binding, "older round's staged claim")
	releaseTask()
	got := t14Result(t, runningNew)
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "pending" {
		t.Fatalf("newer move after the older claim: HTTP %d %s (%v)", got.status, got.body, err)
	}
	if row, found := f.owed(t); !found || row.Round != older.Round {
		t.Fatalf("the owed row must remain attached to its stage: %+v, %v", row, found)
	}
	request := f.withdrawPausedEscalation(t)
	releaseBind()
	t14Result(t, runningOld)
	f.assertPausedStepWithdrawn(t, request)
}

func TestEscalateAuthorWithdrawNewerOwedRoundRecoversExistingOlderStage(t *testing.T) {
	for _, bound := range []bool{false, true} {
		name := "unbound"
		if bound {
			name = "bound"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-withdraw-older-"+name, true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			request := f.request()
			if got := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusOK); got.Code != deferredCode {
				t.Fatalf("want deferred, got %+v", got)
			}
			if bound {
				f.stageBoundLiveSuccessor(t)
				f.fenceAnswer = nodeLadderClosed
			} else {
				f.stageUnboundSuccessor(t, clock.Now())
			}
			// Emulate a row left behind by a hub where the owed move and
			// stage claim could each win on a different read.
			request.Round++
			payload, err := json.Marshal(request)
			if err != nil {
				t.Fatal(err)
			}
			store := f.hub.inbox.store
			if _, err := store.db.ExecContext(t.Context(), `UPDATE ladder_deferred_steps SET round=?,request=? WHERE task_id=? AND pr=?`, request.Round, string(payload), request.Task, request.PR); err != nil {
				t.Fatal(err)
			}
			f.take()
			request.WithdrawReason = "pr_merged"
			if bound {
				f.withdrawLadderStep(t, request, "bound")
				if ops := commandOps(f.take()); len(ops) != 0 {
					t.Fatalf("withdraw sent node commands for an older bound close: %v", ops)
				}
				clock.Advance(25 * time.Hour)
				f.hub.expireStagedLadderSteps(t.Context())
				f.assertWithdrawnLadderStep(t, request, "")
			} else {
				f.withdrawLadderStep(t, request, "withdrawn")
				f.assertPausedStepWithdrawn(t, request)
			}
		})
	}
}

func TestEscalateAuthorWithdrawBound(t *testing.T) {
	for _, via := range []string{"expiry", "owed-resume", "handler-retry"} {
		t.Run(via, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-bound-withdraw", true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			request := f.request()
			if got := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusOK); got.Code != "deferred" {
				t.Fatalf("want deferred before staging, got %+v", got)
			}
			f.stageBoundLiveSuccessor(t)
			f.update(func() { f.fenceAnswer = nodeLadderClosed })
			f.take()
			request.WithdrawReason = "pr_merged"
			f.withdrawLadderStep(t, request, "bound")
			if ops := commandOps(f.take()); len(ops) != 0 {
				t.Fatalf("withdraw sent node commands for a bound close: %v", ops)
			}
			if got := f.stageOutcome(t); got != stageKept {
				t.Fatalf("withdraw touched the bound stage: %s", got)
			}
			f.withdrawLadderStep(t, request, "already_ended")

			switch via {
			case "expiry":
				clock.Advance(25 * time.Hour)
				f.hub.expireStagedLadderSteps(t.Context())
			case "owed-resume":
				f.hub.resumeDeferredLadderSteps(t.Context())
			case "handler-retry":
				retry := request
				retry.WithdrawReason = ""
				if got := f.postEscalateAuthor(t, retry, t14OperatorToken, http.StatusOK); got.Code != "withdrawn" {
					t.Fatalf("settling a withdrawn step got %+v", got)
				}
			}
			f.assertWithdrawnLadderStep(t, request, "")
			f.withdrawLadderStep(t, request, "already_ended")
		})
	}
}

func (f *escalateFixture) startEscalateAuthor(t *testing.T, request hubEscalateAuthorRequest) <-chan t14HTTPResult {
	t.Helper()
	raw, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	call := httptest.NewRequestWithContext(t.Context(), "POST", "/v1/jobs/escalate-author", bytes.NewReader(raw))
	call.Header.Set("Authorization", "Bearer "+t14OperatorToken)
	recorder := httptest.NewRecorder()
	escalating := make(chan t14HTTPResult, 1)
	go func() {
		f.hub.Handler().ServeHTTP(recorder, call)
		escalating <- t14HTTPResult{status: recorder.Code, body: recorder.Body.Bytes()}
	}()
	return escalating
}

func TestEscalateAuthorWithdrawWhileCloseReplyPending(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-inflight-withdraw", true)
	closeStarted := make(chan struct{})
	sendClosed := make(chan struct{})
	defer func() {
		select {
		case <-sendClosed:
		default:
			close(sendClosed)
		}
	}()
	f.mu.Lock()
	reply := f.extraReply
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		if op == nodeCommandLadderClose {
			close(closeStarted)
			<-sendClosed
			return map[string]any{"result": nodeLadderCloseResult{State: nodeLadderClosed}}
		}
		return reply(op, command)
	}
	f.mu.Unlock()

	request := f.request()
	url := f.server.URL + "/v1/jobs/escalate-author"
	escalating := f.startEscalateAuthor(t, request)
	select {
	case <-closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("node did not receive the acting close")
	}
	request.WithdrawReason = "pr_closed"
	withdrawal := t14Result(t, t14HTTPAsync(t, "POST", url, t14OperatorToken, request))
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(withdrawal.body, &result); err != nil || withdrawal.status != http.StatusOK || result.Code != "bound" {
		t.Fatalf("withdrawal while the close is blocked: HTTP %d %s (%v)", withdrawal.status, withdrawal.body, err)
	}
	close(sendClosed)
	settled := t14Result(t, escalating)
	if err := json.Unmarshal(settled.body, &result); err != nil || settled.status != http.StatusOK || result.Code != "withdrawn" {
		t.Fatalf("settling the closed verdict: HTTP %d %s (%v)", settled.status, settled.body, err)
	}
	f.assertWithdrawnLadderStep(t, request, "")
}

func TestEscalateAuthorWithdrawPreservesEarlierRoundSupersession(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	earlier := f.request()
	later := earlier
	later.Round++
	for _, r := range []hubEscalateAuthorRequest{earlier, later} {
		if got := f.postEscalateAuthor(t, r, t14OperatorToken, http.StatusOK); got.Code != "deferred" {
			t.Fatalf("round %d got %+v", r.Round, got)
		}
	}
	later.WithdrawReason = "pr_closed"
	f.withdrawLadderStep(t, later, "withdrawn")
	f.take()
	if got := f.postEscalateAuthor(t, earlier, t14OperatorToken, http.StatusOK); got.Code != deferredSupersededCode {
		t.Fatalf("earlier round became runnable after withdrawal: %+v", got)
	}
	if ops := commandOps(f.take()); len(ops) != 0 {
		t.Fatalf("superseded round sent node commands: %v", ops)
	}
	f.assertWithdrawnLadderStep(t, later, f.job)
}

func TestEscalateAuthorWithdrawRetriesClosedHolderEnd(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-withdraw-write-lost", true)
	f.stageBoundLiveSuccessor(t)
	f.update(func() { f.fenceAnswer, f.markLostFails = nodeLadderClosed, true })
	request := f.request()
	request.WithdrawReason = "pr_merged"
	f.withdrawLadderStep(t, request, "bound")
	f.hub.expireStagedLadderSteps(t.Context())
	if got := f.stageOutcome(t); got != stageKept {
		t.Fatalf("failed lost mark discarded the recovery stage: %s", got)
	}
	f.update(func() { f.markLostFails = false })
	f.hub.expireStagedLadderSteps(t.Context())
	ops := commandOps(f.take())
	var marks int
	for _, op := range ops {
		if op == nodeCommandJobMarkLost {
			marks++
		}
	}
	if marks != 2 {
		t.Fatalf("want one lost write attempt per settlement pass, got %v", ops)
	}
	f.assertWithdrawnLadderStep(t, request, "")
}

func TestEscalateAuthorWithdrawBeforeFirstBinding(t *testing.T) {
	for _, phase := range []string{"capture", "before-bind"} {
		t.Run(phase, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-before-bind-withdraw", true)
			f.answer = nodeLadderClosed
			paused := make(chan struct{})
			resume := make(chan struct{})
			unpause := sync.OnceFunc(func() { close(resume) })
			defer unpause()
			pause := func() {
				close(paused)
				<-resume
			}
			if phase == "capture" {
				reply := f.extraReply
				f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
					if op == nodeCommandPaneCapture {
						pause()
					}
					return reply(op, command)
				}
			} else {
				f.hub.ladderBeforeBind = pause
			}
			request := f.request()
			escalating := f.startEscalateAuthor(t, request)
			select {
			case <-paused:
			case <-time.After(2 * time.Second):
				t.Fatalf("escalation did not reach %s", phase)
			}
			request.WithdrawReason = "pr_closed"
			url := f.server.URL + "/v1/jobs/escalate-author"
			withdrawal := t14Result(t, t14HTTPAsync(t, "POST", url, t14OperatorToken, request))
			var result hubEscalateAuthorResult
			if err := json.Unmarshal(withdrawal.body, &result); err != nil || withdrawal.status != http.StatusOK || result.Code != "withdrawn" {
				t.Fatalf("withdrawal during %s: HTTP %d %s (%v)", phase, withdrawal.status, withdrawal.body, err)
			}
			f.assertWithdrawnLadderStep(t, request, f.job)
			unpause()
			settled := t14Result(t, escalating)
			if err := json.Unmarshal(settled.body, &result); err != nil || settled.status != http.StatusOK || result.Code != "withdrawn" {
				t.Fatalf("escalation after withdrawal: HTTP %d %s (%v)", settled.status, settled.body, err)
			}
			ops := commandOps(f.take())
			if slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose) || slices.Contains(ops, nodeCommandJobMarkLost) {
				t.Fatalf("withdrawn unbound stage acted: %v", ops)
			}
			f.assertWithdrawnLadderStep(t, request, f.job)
		})
	}
}

func TestEscalateAuthorWithdrawManualReleaseDropsOwedRow(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-manual-withdraw", true)
	f.update(func() { f.paneStatus, f.fenceAnswer = "working", nodeLadderUnknown })
	request := f.request()
	if got := f.postEscalateAuthor(t, request, t14OperatorToken, http.StatusOK); got.Code != "deferred" {
		t.Fatalf("want deferred before staging, got %+v", got)
	}
	f.stageBoundLiveSuccessor(t)
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	request.WithdrawReason = "pr_merged"
	f.withdrawLadderStep(t, request, "bound")
	recorder := releaseLadderHTTP(t, f.hub, stage.Request.RequestID, t14OperatorToken, "", "checked the unresolved close")
	if recorder.Code != http.StatusOK {
		t.Fatalf("release status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	f.assertWithdrawnLadderStep(t, request, f.job)
	t14HTTPStatus, _, raw := t14HTTP(t, "GET", f.server.URL+"/v1/spawns/"+stage.Request.RequestID, t14OperatorToken, nil)
	if t14HTTPStatus != http.StatusNotFound {
		t.Fatalf("rollback check for the stage: HTTP %d %s", t14HTTPStatus, raw)
	}
	f.hub.resumeDeferredLadderSteps(t.Context())
	f.assertWithdrawnLadderStep(t, request, f.job)
}

// pauseLadderCall blocks the first caller until release.
func pauseLadderCall() (hook func(), reached chan struct{}, release func()) {
	reached = make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	return func() { once.Do(func() { close(reached); <-resume }) }, reached, sync.OnceFunc(func() { close(resume) })
}

func awaitLadderBarrier(t *testing.T, c <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-c:
	case <-time.After(5 * time.Second):
		t.Fatalf("did not reach %s", what)
	}
}

func (f *escalateFixture) withdrawPausedEscalation(t *testing.T) hubEscalateAuthorRequest {
	t.Helper()
	request := f.request()
	request.WithdrawReason = "pr_closed"
	url := f.server.URL + "/v1/jobs/escalate-author"
	got := t14Result(t, t14HTTPAsync(t, "POST", url, t14OperatorToken, request))
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(got.body, &result); err != nil || got.status != http.StatusOK || result.Code != "withdrawn" {
		t.Fatalf("withdraw while paused: HTTP %d %s (%v)", got.status, got.body, err)
	}
	return request
}

func (f *escalateFixture) assertPausedStepWithdrawn(t *testing.T, request hubEscalateAuthorRequest) {
	t.Helper()
	ops := commandOps(f.take())
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) || slices.Contains(ops, nodeCommandJobMarkLost) {
		t.Errorf("withdrawn step acted on the author: %v", ops)
	}
	if row, found := f.owed(t); found {
		t.Errorf("owed row revived: %s/%s", row.State, row.FinalCode)
	}
	f.assertWithdrawnLadderStep(t, request, f.job)
	rows, err := f.hub.inbox.store.list("parent", false)
	if err != nil || len(rows) != 1 {
		t.Fatalf("want only the withdrawal event, found %d events, error %v", len(rows), err)
	}
}

func TestEscalateAuthorWithdrawFencesStaleStageClaim(t *testing.T) {
	for _, existing := range []bool{true, false} {
		name := "first-call"
		if existing {
			name = "retry"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-withdraw-claim", true)
			f.answer = nodeLadderClosed
			if existing {
				f.stageUnboundSuccessor(t, f.hub.now())
			}
			hook, reached, release := pauseLadderCall()
			defer release()
			f.hub.ladderBeforeStep = hook
			done := f.startEscalateAuthor(t, f.request())
			awaitLadderBarrier(t, reached, "step entry")
			request := f.withdrawPausedEscalation(t)
			release()
			reply := t14Result(t, done)
			f.assertPausedStepWithdrawn(t, request)
			var result hubEscalateAuthorResult
			if err := json.Unmarshal(reply.body, &result); err != nil || reply.status != http.StatusOK || result.Code != "withdrawn" {
				t.Fatalf("escalation after withdrawal: HTTP %d %s (%v)", reply.status, reply.body, err)
			}
		})
	}
}

func TestEscalateAuthorWithdrawDuringOwedResume(t *testing.T) {
	for _, expires := range []bool{false, true} {
		name := "before-stage"
		if expires {
			name = "past-window"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-withdraw-resume", true)
			f.answer = nodeLadderClosed
			f.hub.mu.Lock()
			f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderDeadline] = true
			f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderRecovery] = true
			f.hub.mu.Unlock()
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			if got := f.postEscalateAuthor(t, f.request(), t14OperatorToken, http.StatusOK); got.Code != "deferred" {
				t.Fatalf("want deferred, got %+v", got)
			}
			f.update(func() { f.paneStatus = "" })
			hook, reached, release := pauseLadderCall()
			defer release()
			if expires {
				f.stageUnboundSuccessor(t, clock.Now())
				clock.Advance(25 * time.Hour)
				f.hub.ladderBeforeOwed = hook
			} else {
				f.hub.ladderBeforeStep = hook
			}
			done := make(chan struct{})
			go func() {
				defer close(done)
				f.hub.resumeDeferredLadderSteps(t.Context())
			}()
			awaitLadderBarrier(t, reached, "owed resume")
			request := f.withdrawPausedEscalation(t)
			release()
			awaitLadderBarrier(t, done, "owed sweep completion")
			f.assertPausedStepWithdrawn(t, request)
		})
	}
}

func TestEscalateAuthorWithdrawOlderRoundLeavesNewerRetryable(t *testing.T) {
	f, _ := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	earlier := f.request()
	if got := f.postEscalateAuthor(t, earlier, t14OperatorToken, http.StatusOK); got.Code != "deferred" {
		t.Fatalf("want earlier round deferred, got %+v", got)
	}
	hook, reached, release := pauseLadderCall()
	defer release()
	f.hub.ladderBeforeOwed = hook
	newer := earlier
	newer.Round++
	done := f.startEscalateAuthor(t, newer)
	awaitLadderBarrier(t, reached, "newer round reading the owed step")
	earlier.WithdrawReason = "pr_closed"
	f.withdrawLadderStep(t, earlier, "withdrawn")
	release()
	reply := t14Result(t, done)
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(reply.body, &result); err != nil || reply.status != http.StatusOK || result.Code != "pending" {
		t.Fatalf("newer round must remain retryable: HTTP %d %s (%v)", reply.status, reply.body, err)
	}
	if result := f.postEscalateAuthor(t, newer, t14OperatorToken, http.StatusOK); result.Code != "deferred" {
		t.Fatalf("newer round retry got %+v", result)
	}
	if row, found := f.owed(t); !found || row.Round != newer.Round || row.State != ladderDeferralWaiting {
		t.Fatalf("newer round not owed after retry: %+v", row)
	}
}

func TestEscalateAuthorWithdrawQueuedRoundPreservesTerminalCutoff(t *testing.T) {
	f, clock := deferFixture(t)
	f.update(func() { f.paneStatus = "working" })
	earlier := f.request()
	if got := f.postEscalateAuthor(t, earlier, t14OperatorToken, http.StatusOK); got.Code != "deferred" {
		t.Fatalf("want earlier round deferred, got %+v", got)
	}
	clock.Advance(25 * time.Hour)
	f.hub.resumeDeferredLadderSteps(t.Context())
	before, found := f.owed(t)
	if !found || before.State != ladderDeferralEnded || before.FinalCode != deferredExpiredCode {
		t.Fatalf("expected terminal expiry, got %+v", before)
	}
	hook, reached, release := pauseLadderCall()
	defer release()
	f.hub.ladderBeforeLock = hook
	queued := earlier
	queued.Round++
	done := f.startEscalateAuthor(t, queued)
	awaitLadderBarrier(t, reached, "queued escalation")
	withdraw := queued
	withdraw.WithdrawReason = "pr_closed"
	f.withdrawLadderStep(t, withdraw, "already_ended")
	if after, found := f.owed(t); !found || after != before {
		t.Fatalf("withdrawal changed terminal cutoff: before %+v, after %+v", before, after)
	}
	release()
	reply := t14Result(t, done)
	var result hubEscalateAuthorResult
	if err := json.Unmarshal(reply.body, &result); err != nil || reply.status != http.StatusOK || result.Code != deferredExpiredCode {
		t.Fatalf("queued escalation lost the expiry: HTTP %d %s (%v)", reply.status, reply.body, err)
	}
	queued.Round++
	if got := f.postEscalateAuthor(t, queued, t14OperatorToken, http.StatusOK); got.Code != deferredExpiredCode {
		t.Fatalf("later round lost the expiry: %+v", got)
	}
}
