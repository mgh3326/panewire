package panewire

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

type ladderCommitConnector struct {
	inner driver.Driver
	path  string
	hook  func()
}

func (c ladderCommitConnector) Driver() driver.Driver { return c.inner }

func (c ladderCommitConnector) Connect(context.Context) (driver.Conn, error) {
	conn, err := c.inner.Open(c.path)
	if err != nil {
		return nil, err
	}
	return ladderCommitConn{Conn: conn, hook: c.hook}, nil
}

type ladderCommitConn struct {
	driver.Conn
	hook func()
}

func (c ladderCommitConn) Begin() (driver.Tx, error) {
	tx, err := c.Conn.Begin()
	if err != nil {
		return nil, err
	}
	return ladderCommitTx{Tx: tx, hook: c.hook}, nil
}

type ladderCommitTx struct {
	driver.Tx
	hook func()
}

func (tx ladderCommitTx) Commit() error {
	tx.hook()
	return tx.Tx.Commit()
}

// ladderCloseFixture is a chain whose holder node advertises ladder_close_v1
// and whose hub knows the job's grant (epoch 3). answer is what the node says
// to pane.ladder_close ("" or "none": no readable answer); fenceAnswer is its
// answer to the fence. stageAtSend is the stage's binding when the close was
// sent.
type ladderCloseFixture struct {
	*escalateFixture
	answer, fenceAnswer string
	stageAtSend         *fleet.LadderCloseBinding
	closeArgs           nodeLadderCloseArgs
}

func newLadderCloseFixture(t *testing.T, job string, capable bool) *ladderCloseFixture {
	t.Helper()
	f := &ladderCloseFixture{escalateFixture: newEscalateFixture(t, job), fenceAnswer: nodeLadderFenced}
	f.hub.mu.Lock()
	f.hub.nodes["machine-a"].capabilities = map[string]bool{hubCapabilityCloseQuestion: true, hubCapabilityLadderClose: capable}
	f.hub.jobs[job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: job, Epoch: 3}, Node: "machine-a"}
	f.hub.mu.Unlock()
	f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
		switch op {
		case nodeCommandPaneCloseStatus:
			return map[string]any{"result": nodeCloseOpStatusResult{State: nodeCloseOpNone, Attempt: "attempt-1"}}
		case nodeCommandLadderClose:
			f.mu.Lock()
			_ = json.Unmarshal(command["args"], &f.closeArgs)
			f.mu.Unlock()
			if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), job+"-l1"); err == nil {
				f.stageAtSend = stagedLadderClose(stage)
			}
			if f.answer == "" || f.answer == "none" {
				return map[string]any{"error": "journal_failed"}
			}
			result := nodeLadderCloseResult{State: f.answer}
			if f.answer == nodeLadderRefused {
				result.Reason = nodePaneChanged
			}
			return map[string]any{"result": result}
		case nodeCommandLadderFence:
			if f.fenceAnswer == "none" {
				return map[string]any{"error": "journal_failed"}
			}
			return map[string]any{"result": nodeLadderCloseResult{State: f.fenceAnswer}}
		}
		return nil
	}
	return f
}

// A capable node is asked with pane.ladder_close under the K the stage froze
// before the send, never pane.close, and its closed verdict activates the
// successor.
func TestEscalateAuthorLadderCloseOnACapableNode(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865", true)
	f.answer = nodeLadderClosed
	placed := placedAnywhere
	result, commands := f.escalate(t, &placed)
	ops := commandOps(commands)
	if result.Job != f.job+"-l1" || !slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	bound := f.stageAtSend
	if bound == nil || bound.Protocol != fleet.LadderCloseProtocolV1 || bound.Node != "machine-a" || bound.Epoch != 3 || bound.Attempt != "attempt-1" || bound.Pane != roleHeldPane {
		t.Fatalf("binding frozen before the send=%+v", bound)
	}
	args := f.closeArgs
	if args.Job != f.job || args.RequestID != bound.RequestID || args.Node != bound.Node || args.Epoch != bound.Epoch || args.Attempt != bound.Attempt || args.PaneID != bound.Pane || args.Name != f.job {
		t.Fatalf("pane.ladder_close args=%+v stored=%+v", args, bound)
	}
}

// A holder on a node without the capability gets no close and no marker; the
// stage stays and retries (hk 5867).
func TestEscalateAuthorNodeWithoutCapabilityGetsNoCloseAndRetries(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-old", false)
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if result.Code != "pending" || slices.Contains(ops, nodeCommandPaneClose) || slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stage.Status != "staged" {
		t.Fatalf("stage=%+v err=%v", stage, err)
	}
	if bound := stagedLadderClose(stage); bound != nil {
		t.Fatalf("stage binding=%+v, want nil", bound)
	}
}

// An unknown or unanswered verdict keeps the stage, activates nothing and
// files one decision event, however often the step is asked again.
func TestEscalateAuthorLadderCloseUnknownKeepsTheStage(t *testing.T) {
	for _, answer := range []string{nodeLadderUnknown, "none"} {
		t.Run(answer, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-unknown", true)
			f.answer = answer
			for range 2 {
				result, _ := f.escalate(t, nil)
				if result.Code != "pending" {
					t.Fatalf("result=%+v", result)
				}
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if err != nil || stage.Status != "staged" {
				t.Fatalf("stage=%+v err=%v", stage, err)
			}
			f.awaitInfo(t, "unresolved")
			// A window that proves nothing more is filed: the repeat shares the
			// first step's event id. awaitInfo drained the first event.
			time.Sleep(300 * time.Millisecond)
			for _, text := range f.infoTexts() {
				if strings.Contains(text, "unresolved") {
					t.Fatalf("a second decision event: %q", text)
				}
			}
		})
	}
}

// A refusal the node answered closes nothing: the stage is released with
// today's refusal, and no fence is sent for a K the node answered.
func TestEscalateAuthorLadderCloseRefusedReleasesTheStage(t *testing.T) {
	for _, answer := range []string{nodeLadderRefused, nodeLadderFenced} {
		t.Run(answer, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-refused", true)
			f.answer = answer
			result, commands := f.escalate(t, nil)
			// A refused close with the pane changed or a prompt on screen keeps the step owed
			// (hk 7483); a fenced answer is still a refusal.
			wantCode := "pane_not_closed"
			if answer == nodeLadderRefused {
				wantCode = "deferred"
			}
			if result.Code != wantCode || result.AuthorEnded || slices.Contains(commandOps(commands), nodeCommandLadderFence) {
				t.Fatalf("result=%+v ops=%v", result, commandOps(commands))
			}
			if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
				t.Fatal("the stage was kept")
			}
			if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
				t.Fatalf("holder role job=%q err=%v", job, err)
			}
		})
	}
}

// Withdrawing a stage whose close was sent fences its request id first; a
// fence the node does not settle keeps the stage and answers pending.
func TestEscalateAuthorWithdrawingASentStageFencesFirst(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-fence", true)
	f.answer = nodeLadderUnknown
	if result, _ := f.escalate(t, nil); result.Code != "pending" {
		t.Fatalf("result=%+v", result)
	}
	// The task moves to another job: the replay withdraws the stage.
	f.mu.Lock()
	f.taskBound = "another-job"
	f.mu.Unlock()
	f.fenceAnswer = nodeLadderUnknown
	if result, _ := f.escalate(t, nil); result.Code != "pending" {
		t.Fatalf("a stage whose fence was not confirmed answered %+v", result)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != nil {
		t.Fatalf("stage lost: %v", err)
	}
	f.fenceAnswer = nodeLadderFenced
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if result.Code != "job_mismatch" || !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("result=%+v ops=%v", result, ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the fenced stage was kept")
	}
}

// stageBoundCompletedSuccessor stages a completed author's successor whose
// close binding is already frozen, as a step that sent its close and stopped.
func (f *ladderCloseFixture) stageBoundCompletedSuccessor(t *testing.T) {
	t.Helper()
	f.completeAuthorRecord(t)
	f.stageCompletedSuccessor(t, false)
	requestID, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.hub.inbox.store.bindStagedClose(t.Context(), stage.Request.RequestID, fleet.LadderCloseBinding{Protocol: fleet.LadderCloseProtocolV1,
		RequestID: requestID, Node: "machine-a", Epoch: 3, Attempt: "attempt-1", Pane: roleHeldPane, Name: f.job, AgentStatus: "idle", Cwd: "/work/" + f.job + "-checkout"}); err != nil {
		t.Fatal(err)
	}
}

// Reading what a stage's close did never sends a close: a node that has no
// record of the K would run it. The expiry pass of a completed author whose
// pane is present must leave the pane, and release the stage through the fence.
func TestExpiredLadderStageReadsTheNodeRecordWithoutSendingAClose(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-5865-expiry", true)
	f.answer = nodeLadderClosed
	f.stageBoundCompletedSuccessor(t)
	f.take()
	f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
	f.hub.expireStagedLadderSteps(t.Context())
	ops := commandOps(f.take())
	if slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandPaneClose) || !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("ops=%v", ops)
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatal("the expired stage remains")
	}
	f.awaitInfo(t, "staged_expired")
}

// A replay whose pane is gone reads the K through the fence: a fenced K (the
// node closed nothing) is an author that ended independently, an unknown one
// keeps the stage with the decision, and no close is sent either way.
func TestEscalateAuthorReplayReadsTheKWithoutSendingAClose(t *testing.T) {
	for _, tc := range []struct{ fence, want, wantStage string }{
		{nodeLadderFenced, "parent_ended", ""},
		{nodeLadderUnknown, "pending", "staged"},
	} {
		t.Run(tc.fence, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-5865-replay", true)
			f.fenceAnswer = tc.fence
			f.stageBoundCompletedSuccessor(t)
			f.paneAbsent = true
			result, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if result.Code != tc.want || slices.Contains(ops, nodeCommandLadderClose) || !slices.Contains(ops, nodeCommandLadderFence) {
				t.Fatalf("result=%+v ops=%v", result, ops)
			}
			stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
			if (tc.wantStage == "") != (err != nil) || err == nil && stage.Status != tc.wantStage {
				t.Fatalf("stage=%+v err=%v", stage, err)
			}
		})
	}
}

func TestEscalateAuthorLadderCloseCompletedAfterHubRestart(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-restart", true)
	f.completeAuthorRecord(t)
	f.hub.mu.Lock()
	delete(f.hub.jobs, f.job)
	f.hub.mu.Unlock()
	f.jobs.mu.Lock()
	f.jobs.records[f.job]["owner_node"] = "machine-a"
	f.jobs.records[f.job]["owner_epoch"] = float64(3)
	f.jobs.mu.Unlock()
	f.answer = nodeLadderClosed
	result, _ := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" || f.closeArgs.Epoch != 3 {
		t.Fatalf("the completed author must land with durable epoch 3, got %+v, close=%+v", result, f.closeArgs)
	}
}

func TestEscalateAuthorLadderCloseRequiresAvailableOwnership(t *testing.T) {
	for _, source := range []string{"missing owner", "cache", "job record", "malformed job record", "reassigning"} {
		t.Run(source, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-owner-moved", true)
			f.completeAuthorRecord(t)
			f.hub.mu.Lock()
			delete(f.hub.jobs, f.job)
			if source == "reassigning" {
				f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 3}, Node: "machine-a", Reassigning: true}
			}
			if source == "cache" {
				f.hub.jobs[f.job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: f.job, Epoch: 4}, Node: "machine-b"}
			}
			f.hub.mu.Unlock()
			if source == "job record" || source == "malformed job record" {
				f.jobs.mu.Lock()
				f.jobs.records[f.job]["owner_node"] = "machine-b"
				if source == "job record" {
					f.jobs.records[f.job]["owner_epoch"] = float64(4)
				}
				f.jobs.mu.Unlock()
			}
			if source == "reassigning" {
				f.jobs.mu.Lock()
				f.jobs.records[f.job]["owner_node"] = "machine-a"
				f.jobs.records[f.job]["owner_epoch"] = float64(3)
				f.jobs.mu.Unlock()
			}
			f.answer = nodeLadderRefused
			got, commands := f.escalate(t, nil)
			ops := commandOps(commands)
			if got.Code != "pending" || slices.Contains(ops, nodeCommandPaneCloseStatus) || slices.Contains(ops, nodeCommandLadderClose) {
				t.Fatalf("contradictory ownership must stop before requesting a close binding, got %+v ops=%v", got, ops)
			}
		})
	}
}

func TestEscalateAuthorDeferredDeadlineWhileSavingFirstBinding(t *testing.T) {
	for _, limit := range []string{"stage", "owed window", "owed window with rollback"} {
		t.Run(limit, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-expired-bind", true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			first := f.call(t, 0)
			if first.Code != deferredCode {
				t.Fatalf("setup: want deferred, got %+v", first)
			}
			deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			if limit != "stage" {
				clock.Advance(deadline.Sub(clock.Now()) - time.Second)
			}
			f.update(func() { f.paneStatus = "" })

			db := f.hub.inbox.store.db
			if limit == "owed window with rollback" {
				if _, err := db.Exec(`CREATE TRIGGER reject_expiry_reason BEFORE UPDATE ON ladder_deferred_steps WHEN NEW.reason = 'stage_expired' BEGIN SELECT RAISE(ABORT, 'expiry write failed'); END`); err != nil {
					t.Fatal(err)
				}
			}
			type bindWait struct {
				conn      *sql.Conn
				waitCount int64
				err       error
			}
			waiting := make(chan bindWait, 1)
			reply := f.extraReply
			f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
				if op == nodeCommandPaneCapture {
					// Hold the only connection after capture. The next store
					// operation is the first close binding.
					conn, err := db.Conn(t.Context())
					waiting <- bindWait{conn, db.Stats().WaitCount, err}
				}
				return reply(op, command)
			}
			result := make(chan hubEscalateAuthorResult, 1)
			callErr := make(chan error, 1)
			go func() {
				got, err := f.hub.escalateAuthor(t.Context(), f.request())
				result <- got
				callErr <- err
			}()

			var wait bindWait
			select {
			case wait = <-waiting:
			case <-time.After(3 * time.Second):
				t.Fatal("the stage did not reach capture")
			}
			if wait.err != nil {
				t.Fatal(wait.err)
			}
			defer wait.conn.Close()
			eventually(t, time.Second, "the close binding to wait for the store connection", func() bool {
				return db.Stats().WaitCount > wait.waitCount
			})
			if limit == "stage" {
				clock.Advance(10 * time.Minute)
			} else {
				clock.Advance(deadline.Sub(clock.Now()))
			}
			if err := wait.conn.Close(); err != nil {
				t.Fatal(err)
			}

			var got hubEscalateAuthorResult
			select {
			case got = <-result:
			case <-time.After(3 * time.Second):
				t.Fatal("the escalation did not settle after the binding write")
			}
			err = <-callErr
			if limit == "owed window with rollback" {
				if err == nil {
					t.Fatal("the expiry withdrawal must roll back")
				}
				stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
				if err != nil || stage.Status != "staged" || !clock.Now().Before(stage.Deadline) {
					t.Fatalf("the stage must remain inside its own deadline, got %+v err=%v", stage, err)
				}
				if stagedLadderClose(stage) != nil {
					t.Error("the failed withdrawal left a usable close binding")
				}
				if _, err := db.Exec(`DROP TRIGGER reject_expiry_reason`); err != nil {
					t.Fatal(err)
				}
				f.extraReply = reply
				got = f.call(t, 0)
			} else if err != nil {
				t.Fatal(err)
			}
			ops := commandOps(f.take())
			if slices.Contains(ops, nodeCommandLadderClose) || slices.Contains(ops, nodeCommandLadderFence) {
				t.Errorf("the unsent binding must be withdrawn without a close or fence, got ops=%v", ops)
			}
			if limit != "stage" {
				if got.Code != deferredExpiredCode {
					t.Errorf("the exact owed cutoff must end the step, got %+v", got)
				}
			} else if got.Code != deferredCode || got.Reason != deferReasonStageExpired || got.ExpiresAt != first.ExpiresAt {
				t.Errorf("the stage deadline must leave the step owed at %s, got %+v", first.ExpiresAt, got)
			}
			if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
				t.Fatalf("the author must regain the role, got %q err=%v", job, err)
			}
		})
	}
}

func TestEscalateAuthorDeferredWindowEndsDuringBindingCommit(t *testing.T) {
	for _, rollback := range []bool{false, true} {
		name := "release"
		if rollback {
			name = "retry after failed release"
		}
		t.Run(name, func(t *testing.T) {
			f := newLadderCloseFixture(t, "pw-task-expired-commit", true)
			clock := newDeferClock()
			f.hub.now = clock.Now
			f.update(func() { f.paneStatus = "working" })
			first := f.call(t, 0)
			if first.Code != deferredCode {
				t.Fatalf("setup: want deferred, got %+v", first)
			}
			deadline, err := time.Parse(time.RFC3339Nano, first.ExpiresAt)
			if err != nil {
				t.Fatal(err)
			}
			clock.Advance(deadline.Sub(clock.Now()) - time.Second)
			f.update(func() { f.paneStatus = "" })

			store := f.hub.inbox.store
			var path string
			if err := store.db.QueryRow("SELECT file FROM pragma_database_list WHERE name='main'").Scan(&path); err != nil {
				t.Fatal(err)
			}
			var armed atomic.Bool
			advanced := false
			db := sql.OpenDB(ladderCommitConnector{inner: store.db.Driver(), path: path, hook: func() {
				if armed.Swap(false) {
					clock.Advance(deadline.Sub(clock.Now()))
					advanced = true
				}
			}})
			db.SetMaxOpenConns(1)
			old := store.db
			store.db = db
			if err := old.Close(); err != nil {
				t.Fatal(err)
			}
			if rollback {
				if _, err := db.Exec(`CREATE TRIGGER reject_expiry_reason BEFORE UPDATE ON ladder_deferred_steps WHEN NEW.reason = 'stage_expired' BEGIN SELECT RAISE(ABORT, 'expiry write failed'); END`); err != nil {
					t.Fatal(err)
				}
			}
			reply := f.extraReply
			f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
				if op == nodeCommandPaneCapture {
					// The binding save is the first transaction after capture.
					armed.Store(true)
				}
				return reply(op, command)
			}

			got, err := f.hub.escalateAuthor(t.Context(), f.request())
			if !advanced || !clock.Now().Equal(deadline) {
				t.Fatal("the binding commit did not reach the advertised cutoff")
			}
			if rollback {
				if err == nil {
					t.Error("the expiry withdrawal must roll back")
				}
				if _, err := db.Exec(`DROP TRIGGER reject_expiry_reason`); err != nil {
					t.Fatal(err)
				}
				f.extraReply = reply
				got = f.call(t, 0)
			} else if err != nil {
				t.Fatal(err)
			}
			ops := commandOps(f.take())
			if got.Code != deferredExpiredCode || slices.Contains(ops, nodeCommandLadderClose) {
				t.Errorf("the cutoff must prevent the first close, got %+v ops=%v", got, ops)
			}
			if rollback != slices.Contains(ops, nodeCommandLadderFence) {
				t.Errorf("only a retry with a saved binding needs a fence, got %v", ops)
			}
			if _, err := store.latestSpawnForJob(t.Context(), f.job+"-l1"); err != sql.ErrNoRows {
				t.Errorf("the expired stage must be withdrawn, got err=%v", err)
			}
			if _, job, _, err := store.spawnRoleOwner(t.Context(), "42:implementer"); err != nil || job != f.job {
				t.Errorf("the author must regain the role, got %q err=%v", job, err)
			}
		})
	}
}
