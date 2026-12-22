package panewire

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// hk 9785: job.close writes job.revoked in the node's ledger and nothing else,
// so a withdrawn reviewer that is still working kept working and completed
// beside the owner's replacement. It is now reaped with force and its hk record
// ends lost; an implementer is never forced. Each test goes through the real
// withdrawal entry, an owner revocation.

// workingSuccessor lands a quota-stop successor of the given role and registers
// its predecessor, so f.revoke withdraws it.
func workingSuccessor(t *testing.T, role, job string) (*quotaReplaceFixture, hubSpawnTask, *syncBuffer) {
	t.Helper()
	logs := &syncBuffer{}
	f := newQuotaReplaceFixtureLogged(t, role, job, nil, logs)
	f.registerPredecessor(t)
	task := f.claimQuotaSuccessor(t, false)
	f.landQuotaSuccessor(t, task)
	return f, task, logs
}

// expectNodeCommand reads the next node command, which must be op and one the
// node would accept: reading in turn asserts the order of the commands.
func (f *quotaReplaceFixture) expectNodeCommand(t *testing.T, op string) map[string]json.RawMessage {
	t.Helper()
	command := nodeCommandRead(t, f.node)
	if got := strings.Trim(string(command["op"]), `"`); got != op {
		t.Fatalf("node command %s, want %s (%s)", got, op, command["args"])
	}
	if _, ok := decodeNodeCommandArgs(op, command["args"]); !ok {
		t.Fatalf("the node would refuse %s: %s", op, command["args"])
	}
	return command
}

// serveWorkingPane answers the hub's probe: the successor's pane is there and
// working, so pane.close cannot take it.
func (f *quotaReplaceFixture) serveWorkingPane(t *testing.T, task hubSpawnTask) {
	t.Helper()
	f.serveList(t, workingRow(task, roleHeldPane))
}

// serveList answers the next agents.list with these panes. A node sends an
// empty list, never null.
func (f *quotaReplaceFixture) serveList(t *testing.T, rows ...nodeAgentRow) {
	t.Helper()
	roleReplyPanes(t, f.node, f.expectNodeCommand(t, nodeCommandAgentsList), append([]nodeAgentRow{}, rows...), true)
}

func workingRow(task hubSpawnTask, pane string) nodeAgentRow {
	return nodeAgentRow{PaneID: pane, Name: hubSpawnArg(task.Request.Args, "-l"), AgentStatus: "working", Cwd: "/work/project.checkout"}
}

// onHubHost makes the successor's host the hub's own, so the hub writes the
// record itself. The fixture's app has no clock; that write needs one.
func onHubHost(t *testing.T) {
	t.Helper()
	env := filepath.Join(t.TempDir(), "hub-node.env")
	if err := os.WriteFile(env, []byte("HUB_MACHINE_ID=machine-a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PANEWIRE_NODE_ENV", env)
}

func (f *quotaReplaceFixture) useClock() {
	f.hub.spawnNewApp = func(out, errout io.Writer) (*fleet.App, error) {
		return &fleet.App{JobStore: f.jobs, Now: time.Now, Out: out, Err: errout}, nil
	}
}

// nodeCloseAnswer is what the node's own job.close answers for this command
// against a ledger holding the owner's claim and then events. It pins the
// refusal text the hub reads the terminal record's kind from.
func nodeCloseAnswer(t *testing.T, task hubSpawnTask, command map[string]json.RawMessage, owner string, events ...string) any {
	t.Helper()
	root := t.TempDir()
	ledger := []map[string]any{{"kind": "job.claim", "payload": map[string]any{"owner_lane": owner}}}
	for _, kind := range events {
		ledger = append(ledger, map[string]any{"kind": kind})
	}
	markLostJobEvents(t, root, task.Job, ledger...)
	result, code := (&HubClient{jobsInboxRoot: root}).runNodeCommand(t.Context(), nodeCommandJobClose, command["args"])
	if code != "" {
		t.Fatalf("node job.close error %s", code)
	}
	return result
}

// serveJobClose answers job.close as the node does for a claim followed by events.
func (f *quotaReplaceFixture) serveJobClose(t *testing.T, task hubSpawnTask, events ...string) {
	t.Helper()
	command := f.expectNodeCommand(t, nodeCommandJobClose)
	nodeCommandReplyTo(t, f.node, command, map[string]any{"result": nodeCloseAnswer(t, task, command, "parent", events...)})
}

// serveJobReap reads job.reap, which must force, name the successor's owner and
// carry no expect, and answers it with reply (nil leaves it unanswered).
func (f *quotaReplaceFixture) serveJobReap(t *testing.T, task hubSpawnTask, reply map[string]any) {
	t.Helper()
	command := f.expectNodeCommand(t, nodeCommandJobReap)
	var args map[string]any
	if err := json.Unmarshal(command["args"], &args); err != nil {
		t.Fatal(err)
	}
	if len(args) != 3 || args["job"] != task.Job || args["lane"] != task.Owner || args["force"] != true {
		t.Fatalf("job.reap args %s", command["args"])
	}
	if reply != nil {
		nodeCommandReplyTo(t, f.node, command, reply)
	}
}

func reapOutcome(outcome string) map[string]any {
	return map[string]any{"result": map[string]any{"outcome": outcome, "pane": roleHeldPane}}
}

// serveMarkLost reads job.mark_lost, which must end the successor's record with
// predecessor_revoked, and plays the node's write.
func (f *quotaReplaceFixture) serveMarkLost(t *testing.T, task hubSpawnTask) {
	t.Helper()
	command := f.expectNodeCommand(t, nodeCommandJobMarkLost)
	var args nodeJobMarkLostArgs
	if err := json.Unmarshal(command["args"], &args); err != nil {
		t.Fatal(err)
	}
	if args.Job != task.Job || args.PaneID != roleHeldPane || args.EndReason != quotaPredecessorRevoked {
		t.Fatalf("job.mark_lost args %+v", args)
	}
	f.setRecord(task.Job, map[string]any{"state": "lost", "pool": "claude", "end_reason": quotaPredecessorRevoked})
	nodeCommandReplyTo(t, f.node, command, map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostLost}})
}

func (f *quotaReplaceFixture) setRecord(job string, record map[string]any) {
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	f.jobs.records[job] = record
}

func (f *quotaReplaceFixture) recordState(job string) any {
	f.jobs.mu.Lock()
	defer f.jobs.mu.Unlock()
	return f.jobs.records[job]["state"]
}

// awaitWithdrawalIdle waits for the withdrawal in flight to release the
// predecessor's job lock: everything it sends and logs is done by then, and a
// reconcile pass, which never waits for that lock, can take it.
func (f *quotaReplaceFixture) awaitWithdrawalIdle(t *testing.T) {
	t.Helper()
	eventually(t, 3*time.Second, "the withdrawal to release the job lock", func() bool {
		unlock, free := f.hub.tryLockWithoutPoolAction(t.Context(), f.job)
		if free {
			unlock()
		}
		return free
	})
}

// requireNoMoreNodeCommands proves nothing was sent beyond what was served: the
// next command on the node's socket is this marker.
func (f *quotaReplaceFixture) requireNoMoreNodeCommands(t *testing.T) {
	t.Helper()
	_, id, _, sent := f.hub.sendNodeCommand("machine-a", nodeCommandAgentsList, json.RawMessage("{}"))
	if !sent {
		t.Fatal("marker not sent")
	}
	defer f.hub.forgetNodeCommand(id)
	command := nodeCommandRead(t, f.node)
	var got string
	if err := json.Unmarshal(command["request_id"], &got); err != nil || got != id {
		t.Fatalf("an extra node command was sent: %s %s", command["op"], command["args"])
	}
}

// reconcilePass runs the periodic pass while serve answers its commands.
func (f *quotaReplaceFixture) reconcilePass(t *testing.T, serve func()) {
	t.Helper()
	done := make(chan struct{})
	ctx := t.Context()
	go func() {
		defer close(done)
		f.hub.reconcileQuotaReplacements(ctx)
	}()
	if serve != nil {
		serve()
	}
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("the reconcile pass did not finish")
	}
}

// requireSettled runs a later pass, which must send the node nothing.
func (f *quotaReplaceFixture) requireSettled(t *testing.T) {
	t.Helper()
	f.reconcilePass(t, nil)
	f.requireNoMoreNodeCommands(t)
}

func withdrawnLines(logs *syncBuffer) []string {
	return logs.lines("quota-stop successor withdrawn")
}

// Table 1, rows "receipt" and "refused: terminal record is job.revoked", with
// table 2, row "closed | pane-gone": the reviewer is reaped with force, the hub
// records the pane gone and releases its lane, and the record ends lost before
// the one withdrawn line.
func TestQuotaStopClosedPredecessorWorkingReviewerIsReapedAndEndsLost(t *testing.T) {
	for _, test := range []struct {
		name, job, reap string
		closed          []string // the ledger events job.close meets after the claim
		shell           bool     // a shell is still listed at the pane pane-gone names
	}{
		{name: "receipt then closed", job: "mwr-201-p1", reap: nodeJobReapClosed},
		{name: "receipt then pane-gone", job: "mwr-202-p1", reap: nodeJobReapPaneGone},
		{name: "already revoked then closed", job: "mwr-203-p1", reap: nodeJobReapClosed, closed: []string{"job.revoked"}},
		{name: "receipt then pane-gone with its shell left", job: "mwr-204-p1", reap: nodeJobReapPaneGone, shell: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			f.hub.mu.Lock()
			f.hub.jobs[task.Job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: task.Job, Epoch: 1, OwnerLane: "parent"}, Node: "machine-a", FencedNodes: map[string]uint64{}}
			f.hub.mu.Unlock()
			lanes := `{"lanes":{"parent":{"machine":"machine-b","pane":"w1:p1"},"review-pane":{"machine":"machine-a","pane":"` + roleHeldPane + `"}}}`
			if err := os.WriteFile(f.hub.reportRelayPath, []byte(lanes), 0o600); err != nil {
				t.Fatal(err)
			}
			f.revoke(t)
			f.serveWorkingPane(t, task)
			f.serveJobClose(t, task, test.closed...)
			f.serveJobReap(t, task, reapOutcome(test.reap))
			switch {
			case test.shell:
				f.serveList(t, nodeAgentRow{PaneID: roleHeldPane, Label: hubSpawnArg(task.Request.Args, "-l")})
			case test.reap == nodeJobReapPaneGone:
				f.serveList(t)
			}
			f.serveMarkLost(t, task)
			if line := requireWithdrawnLine(t, logs, test.job, task.Job); !strings.Contains(line, "via=job_close") {
				t.Fatalf("%q", line)
			}
			f.awaitWithdrawalIdle(t)
			f.hub.mu.Lock()
			gone := f.hub.jobs[task.Job].PaneGone
			f.hub.mu.Unlock()
			if !gone {
				t.Fatal("the reaped job's pane is not recorded gone")
			}
			routes := loadReportRelayRoutes(f.hub.reportRelayPath)
			if _, held := routes["review-pane"]; held {
				t.Fatal("the reaped pane's lane row was not released")
			}
			if _, held := routes["parent"]; !held {
				t.Fatal("another pane's lane row was released")
			}
			f.requireSettled(t)
			if lines := withdrawnLines(logs); len(lines) != 1 {
				t.Fatalf("withdrawn lines %q", lines)
			}
		})
	}
}

// Table 1, row "refused: terminal record is another kind": the job completed, so
// nothing is closed; it stays unsettled until a later pass reads the ended record.
func TestQuotaStopClosedPredecessorWorkingReviewerThatCompletedIsNotClosed(t *testing.T) {
	f, task, logs := workingSuccessor(t, "reviewer", "mwr-211-p1")
	f.revoke(t)
	f.serveWorkingPane(t, task)
	f.serveJobClose(t, task, "job.completed")
	f.awaitWithdrawalIdle(t)
	f.reconcilePass(t, func() { // Not settled: the record is still live.
		f.serveWorkingPane(t, task)
		f.serveJobClose(t, task, "job.completed")
	})
	f.requireNoMoreNodeCommands(t)
	f.setRecord(task.Job, map[string]any{"state": "completed", "pool": "claude"})
	f.requireSettled(t)
	if lines := logs.lines("job_close_unconfirmed"); len(lines) != 0 {
		t.Fatalf("a completed job is not an unconfirmed close: %q", lines)
	}
	if lines := withdrawnLines(logs); len(lines) != 0 {
		t.Fatalf("withdrawn lines %q", lines)
	}
	if state := f.recordState(task.Job); state != "completed" {
		t.Fatalf("record %v", state)
	}
}

// Table 1, row "anything else": job_close_unconfirmed, nothing closed, not settled.
func TestQuotaStopClosedPredecessorWorkingReviewerUnconfirmedCloseClosesNothing(t *testing.T) {
	scripted := func(reply map[string]any) func(*testing.T, *quotaReplaceFixture, hubSpawnTask, map[string]json.RawMessage) {
		return func(t *testing.T, f *quotaReplaceFixture, _ hubSpawnTask, command map[string]json.RawMessage) {
			t.Helper()
			nodeCommandReplyTo(t, f.node, command, reply)
		}
	}
	for _, test := range []struct {
		name, job string
		answer    func(*testing.T, *quotaReplaceFixture, hubSpawnTask, map[string]json.RawMessage)
	}{
		{"job unknown", "mwr-221-p1", scripted(map[string]any{"result": hubJobCloseResult{Refusal: "job_unknown"}})},
		{"close failed", "mwr-222-p1", scripted(map[string]any{"result": hubJobCloseResult{Failure: "close_failed"}})},
		{"node error", "mwr-223-p1", scripted(map[string]any{"error": "jobs_root_unset"})},
		{"another lane's job", "mwr-224-p1", func(t *testing.T, f *quotaReplaceFixture, task hubSpawnTask, command map[string]json.RawMessage) {
			t.Helper()
			nodeCommandReplyTo(t, f.node, command, map[string]any{"result": nodeCloseAnswer(t, task, command, "other-lane")})
		}},
		{"no answer", "mwr-225-p1", func(*testing.T, *quotaReplaceFixture, hubSpawnTask, map[string]json.RawMessage) {}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			if test.name == "no answer" {
				f.hub.nodeCommandWait = 500 * time.Millisecond
			}
			f.revoke(t)
			f.serveWorkingPane(t, task)
			test.answer(t, f, task, f.expectNodeCommand(t, nodeCommandJobClose))
			eventually(t, 3*time.Second, "the unconfirmed close to be logged", func() bool { return len(logs.lines("job_close_unconfirmed")) == 1 })
			f.awaitWithdrawalIdle(t)
			f.reconcilePass(t, func() { // Not settled: the pass asks again.
				f.serveWorkingPane(t, task)
				test.answer(t, f, task, f.expectNodeCommand(t, nodeCommandJobClose))
			})
			f.requireNoMoreNodeCommands(t)
			if lines := withdrawnLines(logs); len(lines) != 0 {
				t.Fatalf("withdrawn lines %q", lines)
			}
			if state := f.recordState(task.Job); state != "spawned" {
				t.Fatalf("record %v", state)
			}
		})
	}
}

// Table 1, row "any other role": an implementer is never reaped, whatever
// job.close answers, since its worktree can hold unpushed work.
func TestQuotaStopClosedPredecessorWorkingImplementerIsNeverReaped(t *testing.T) {
	for _, test := range []struct {
		name, job       string
		answer          []string // ledger events after the claim; job_unknown when unknown
		unknown         bool
		withdrawn, warn int
	}{
		{name: "receipt", job: "mwr-231-p1", withdrawn: 1},
		{name: "already revoked", job: "mwr-232-p1", answer: []string{"job.revoked"}},
		{name: "completed", job: "mwr-233-p1", answer: []string{"job.completed"}},
		{name: "job unknown", job: "mwr-234-p1", unknown: true, warn: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, task, logs := workingSuccessor(t, "implementer", test.job)
			serve := func() {
				f.serveWorkingPane(t, task)
				if test.unknown {
					nodeCommandReplyTo(t, f.node, f.expectNodeCommand(t, nodeCommandJobClose), map[string]any{"result": hubJobCloseResult{Refusal: "job_unknown"}})
					return
				}
				f.serveJobClose(t, task, test.answer...)
			}
			f.revoke(t)
			serve()
			f.awaitWithdrawalIdle(t)
			f.requireNoMoreNodeCommands(t)
			if lines := withdrawnLines(logs); len(lines) != test.withdrawn {
				t.Fatalf("withdrawn lines %q", lines)
			}
			for _, line := range withdrawnLines(logs) {
				if !strings.Contains(line, "via=job_close") {
					t.Fatalf("%q", line)
				}
			}
			if lines := logs.lines("job_close_unconfirmed"); len(lines) != test.warn {
				t.Fatalf("unconfirmed lines %q", lines)
			}
			f.reconcilePass(t, serve)
			f.requireNoMoreNodeCommands(t)
			if state := f.recordState(task.Job); state != "spawned" {
				t.Fatalf("record %v", state)
			}
		})
	}
}

// Table 2, row "any other outcome, an error or no answer": pane_not_closed with
// the outcome, nothing written, and the next pass tries again. That pass meets
// the job.revoked record the first one left, closes the pane, ends the record
// with predecessor_revoked and logs the withdrawal exactly once.
func TestQuotaStopClosedPredecessorWorkingReviewerReapFailureIsRetried(t *testing.T) {
	failures := []struct {
		name, job, logged string
		reply             map[string]any
	}{
		{"protected", "mwr-241-p1", nodeJobReapProtected, reapOutcome(nodeJobReapProtected)},
		{"pane changed", "mwr-242-p1", nodeJobReapPaneChanged, reapOutcome(nodeJobReapPaneChanged)},
		{"job working", "mwr-243-p1", nodeJobReapJobWorking, reapOutcome(nodeJobReapJobWorking)},
		{"pane blocked", "mwr-244-p1", nodeJobReapPaneBlocked, reapOutcome(nodeJobReapPaneBlocked)},
		{"owner mismatch", "mwr-245-p1", nodeJobReapOwnerMismatch, reapOutcome(nodeJobReapOwnerMismatch)},
		{"not a job", "mwr-246-p1", nodeJobReapNotAJob, map[string]any{"result": map[string]any{"outcome": nodeJobReapNotAJob}}},
		{"identity unconfirmed", "mwr-247-p1", nodeJobReapIdentityUnconfirmed, reapOutcome(nodeJobReapIdentityUnconfirmed)},
		{"close failed", "mwr-248-p1", "close_failed", map[string]any{"error": "close_failed"}},
		{"herdr failed", "mwr-249-p1", "herdr_failed", map[string]any{"error": "herdr_failed"}},
		{"no answer", "mwr-250-p1", "no_answer", nil},
	}
	for _, test := range failures {
		t.Run(test.name, func(t *testing.T) {
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			if test.reply == nil {
				f.hub.nodeCommandWait = 500 * time.Millisecond
			}
			f.revoke(t)
			f.serveWorkingPane(t, task)
			f.serveJobClose(t, task)
			f.serveJobReap(t, task, test.reply)
			eventually(t, 3*time.Second, "the failed reap to be logged", func() bool { return len(logs.lines("reason=pane_not_closed")) == 1 })
			if line := logs.lines("reason=pane_not_closed")[0]; !strings.Contains(line, "outcome="+test.logged) || !strings.Contains(line, "successor="+task.Job) {
				t.Fatalf("%q lacks outcome=%s", line, test.logged)
			}
			f.awaitWithdrawalIdle(t)
			f.requireNoMoreNodeCommands(t)
			if lines := withdrawnLines(logs); len(lines) != 0 {
				t.Fatalf("withdrawn after a failed reap: %q", lines)
			}
			if state := f.recordState(task.Job); state != "spawned" {
				t.Fatalf("record %v", state)
			}
			f.reconcilePass(t, func() {
				f.serveWorkingPane(t, task)
				f.serveJobClose(t, task, "job.revoked")
				f.serveJobReap(t, task, reapOutcome(nodeJobReapClosed))
				f.serveMarkLost(t, task)
			})
			if line := requireWithdrawnLine(t, logs, test.job, task.Job); !strings.Contains(line, "via=job_close") {
				t.Fatalf("%q", line)
			}
			f.requireSettled(t)
			if lines := withdrawnLines(logs); len(lines) != 1 {
				t.Fatalf("withdrawn lines %q", lines)
			}
		})
	}
}

// A successor that completes between job.close and the record write keeps its
// completed record: no withdrawn line, and later passes send nothing. The node
// answers "completed" once the ledger has job.completed; a `done` the forced
// close cut off before that leaves hk refusing the write (mark_lost_failed).
func TestQuotaStopClosedPredecessorWorkingReviewerThatCompletesFirstKeepsItsRecord(t *testing.T) {
	for _, test := range []struct {
		name, job string
		reply     map[string]any
	}{
		{"ledger has the completion", "mwr-261-p1", map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostCompleted}}},
		{"hk refuses the write", "mwr-262-p1", map[string]any{"error": "mark_lost_failed"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			f.revoke(t)
			f.serveWorkingPane(t, task)
			f.serveJobClose(t, task)
			// `panewire done` lands while the reap is in flight.
			f.setRecord(task.Job, map[string]any{"state": "completed", "pool": "claude"})
			f.serveJobReap(t, task, reapOutcome(nodeJobReapClosed))
			nodeCommandReplyTo(t, f.node, f.expectNodeCommand(t, nodeCommandJobMarkLost), test.reply)
			f.awaitWithdrawalIdle(t)
			f.requireSettled(t)
			if lines := withdrawnLines(logs); len(lines) != 0 {
				t.Fatalf("a completed successor is not withdrawn: %q", lines)
			}
			if state := f.recordState(task.Job); state != "completed" {
				t.Fatalf("record %v", state)
			}
		})
	}
}

// The record write is the last step: refused, it is retried and logs nothing
// until it lands; landed although its answer was lost, it is logged at once.
func TestQuotaStopClosedPredecessorWorkingReviewerRecordDecidesTheWrite(t *testing.T) {
	t.Run("refused then retried", func(t *testing.T) {
		f, task, logs := workingSuccessor(t, "reviewer", "mwr-263-p1")
		f.revoke(t)
		f.serveWorkingPane(t, task)
		f.serveJobClose(t, task)
		f.serveJobReap(t, task, reapOutcome(nodeJobReapClosed))
		nodeCommandReplyTo(t, f.node, f.expectNodeCommand(t, nodeCommandJobMarkLost), map[string]any{"result": map[string]any{"outcome": nodeJobMarkLostPaneListed}})
		eventually(t, 3*time.Second, "the refused write to be logged", func() bool { return len(logs.lines("reason=record_not_written")) == 1 })
		f.awaitWithdrawalIdle(t)
		if lines := withdrawnLines(logs); len(lines) != 0 {
			t.Fatalf("withdrawn without a record: %q", lines)
		}
		f.reconcilePass(t, func() {
			f.serveWorkingPane(t, task)
			f.serveJobClose(t, task, "job.revoked")
			f.serveJobReap(t, task, reapOutcome(nodeJobReapPaneGone))
			f.serveList(t)
			f.serveMarkLost(t, task)
		})
		requireWithdrawnLine(t, logs, "mwr-263-p1", task.Job)
		f.requireSettled(t)
	})
	t.Run("answer lost after the write", func(t *testing.T) {
		f, task, logs := workingSuccessor(t, "reviewer", "mwr-264-p1")
		f.revoke(t)
		f.serveWorkingPane(t, task)
		f.serveJobClose(t, task)
		f.serveJobReap(t, task, reapOutcome(nodeJobReapClosed))
		command := f.expectNodeCommand(t, nodeCommandJobMarkLost)
		f.setRecord(task.Job, map[string]any{"state": "lost", "pool": "claude", "end_reason": quotaPredecessorRevoked})
		nodeCommandReplyTo(t, f.node, command, map[string]any{"error": "mark_lost_failed"})
		requireWithdrawnLine(t, logs, "mwr-264-p1", task.Job)
		f.awaitWithdrawalIdle(t)
		f.requireSettled(t)
		if lines := withdrawnLines(logs); len(lines) != 1 {
			t.Fatalf("withdrawn lines %q", lines)
		}
	})
}

// On the hub's own host the hub writes the record itself, and its write answers
// success for a record that had completed: only the record tells them apart.
func TestQuotaStopClosedPredecessorWorkingReviewerOnTheHubHost(t *testing.T) {
	for _, test := range []struct {
		name, job, state string
		completes        bool
		withdrawn        int
	}{
		{name: "written lost", job: "mwr-265-p1", state: "lost", withdrawn: 1},
		{name: "completed first", job: "mwr-266-p1", state: "completed", completes: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			onHubHost(t)
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			f.useClock()
			f.revoke(t)
			f.serveWorkingPane(t, task)
			f.serveJobClose(t, task)
			if test.completes {
				f.setRecord(task.Job, map[string]any{"state": "completed", "pool": "claude"})
			}
			f.serveJobReap(t, task, reapOutcome(nodeJobReapClosed))
			eventually(t, 3*time.Second, "the record to end", func() bool { return f.recordState(task.Job) == test.state })
			f.awaitWithdrawalIdle(t)
			f.requireSettled(t) // no job.mark_lost either: the marker is next.
			if lines := withdrawnLines(logs); len(lines) != test.withdrawn {
				t.Fatalf("withdrawn lines %q", lines)
			}
			f.jobs.mu.Lock()
			withdrawn := quotaRecordWithdrawn(f.jobs.records[task.Job])
			f.jobs.mu.Unlock()
			if withdrawn == test.completes {
				t.Fatalf("record %v", f.recordState(task.Job))
			}
		})
	}
}

// job.reap looks up only the pane id the job landed in, so a pane herdr moved
// answers pane-gone while its reviewer works on. Unless the hub's own list then
// has the successor nowhere else, nothing is released, written or logged as
// withdrawn, and the next pass tries again.
func TestQuotaStopClosedPredecessorWorkingReviewerInAMovedPaneIsNotRecordedGone(t *testing.T) {
	const moved = "w5:p1"
	for _, test := range []struct {
		name, job, first, listed string // first: the pane the pass's first list names
		hubHost, unreadable      bool
	}{
		{name: "moved before the pass", job: "mwr-291-p1", first: moved, listed: moved},
		{name: "moved between the list and the reap", job: "mwr-292-p1", first: roleHeldPane, listed: moved},
		{name: "on the hub host", job: "mwr-293-p1", first: moved, listed: moved, hubHost: true},
		{name: "second list unreadable", job: "mwr-294-p1", first: roleHeldPane, listed: "node_error", unreadable: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.hubHost {
				onHubHost(t)
			}
			f, task, logs := workingSuccessor(t, "reviewer", test.job)
			f.useClock()
			f.hub.mu.Lock()
			f.hub.jobs[task.Job] = &hubJobRecord{HubActiveJob: HubActiveJob{JobID: task.Job, Epoch: 1, OwnerLane: "parent"}, Node: "machine-a", FencedNodes: map[string]uint64{}}
			f.hub.mu.Unlock()
			if err := os.WriteFile(f.hub.reportRelayPath, []byte(`{"lanes":{"review-pane":{"machine":"machine-a","pane":"`+roleHeldPane+`"}}}`), 0o600); err != nil {
				t.Fatal(err)
			}
			serve := func(events ...string) {
				f.serveList(t, workingRow(task, test.first))
				f.serveJobClose(t, task, events...)
				f.serveJobReap(t, task, reapOutcome(nodeJobReapPaneGone))
				if test.unreadable {
					nodeCommandReplyTo(t, f.node, f.expectNodeCommand(t, nodeCommandAgentsList), map[string]any{"error": "herdr_failed"})
					return
				}
				f.serveList(t, workingRow(task, moved))
			}
			untouched := func() {
				t.Helper()
				f.requireNoMoreNodeCommands(t)
				f.hub.mu.Lock()
				gone := f.hub.jobs[task.Job].PaneGone
				f.hub.mu.Unlock()
				if gone {
					t.Fatal("a pane that is not gone was recorded gone")
				}
				if _, held := loadReportRelayRoutes(f.hub.reportRelayPath)["review-pane"]; !held {
					t.Fatal("the lane row was released")
				}
				if state := f.recordState(task.Job); state != "spawned" {
					t.Fatalf("record %v", state)
				}
				if lines := withdrawnLines(logs); len(lines) != 0 {
					t.Fatalf("withdrawn lines %q", lines)
				}
			}
			f.revoke(t)
			serve()
			eventually(t, 3*time.Second, "the unclosed pane to be logged", func() bool { return len(logs.lines("reason=pane_not_closed")) == 1 })
			if line := logs.lines("reason=pane_not_closed")[0]; !strings.Contains(line, "outcome=pane-gone") || !strings.Contains(line, "listed="+test.listed) {
				t.Fatalf("%q", line)
			}
			f.awaitWithdrawalIdle(t)
			untouched()
			f.reconcilePass(t, func() { serve("job.revoked") })
			untouched()
		})
	}
}

// The whole chain on the node's own handlers: job.close writes job.revoked and
// leaves the pane working, the forced job.reap closes it, and job.mark_lost
// still writes the record although the ledger already holds job.revoked.
func TestQuotaStopClosedPredecessorWorkingReviewerEndsOnTheNodeHandlers(t *testing.T) {
	f, task, logs := workingSuccessor(t, "reviewer", "mwr-271-p1")
	label := hubSpawnArg(task.Request.Args, "-l")
	root := t.TempDir()
	markLostJobEvents(t, root, task.Job,
		map[string]any{"kind": "job.claim", "payload": map[string]any{"owner_lane": "parent", "agent_label": label}},
		map[string]any{"kind": "job.spawned", "payload": map[string]any{"pane_id": roleHeldPane, "label": label, "owner_lane": "parent"}})
	working := nodeAgentJSON(roleHeldPane, label, "working", "/work/project.checkout")
	herdr := &nodeFakeHerdr{agents: []string{nodeAgentList(working)}, panes: `{"result":{"panes":[` + working + `]}}`}
	herdr.onClose = func() { // under herdr.mu: the closed pane leaves both lists.
		herdr.agents, herdr.agentRead, herdr.panes = []string{nodeAgentList()}, 0, markLostEmptyPanes
	}
	worker := &HubClient{jobsInboxRoot: root, spawnJournalDir: t.TempDir(), nodeHerdr: herdr.run, nodeJobs: f.jobs, machineID: "machine-a"}
	f.revoke(t)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, op := range []string{nodeCommandAgentsList, nodeCommandJobClose, nodeCommandJobReap, nodeCommandJobMarkLost} {
		command := f.expectNodeCommand(t, op)
		if op == nodeCommandJobReap && herdr.called("pane", "close") != 0 {
			t.Fatal("job.close closed the pane")
		}
		result, code := worker.runNodeCommand(ctx, op, command["args"])
		if code != "" {
			t.Fatalf("node %s error %s", op, code)
		}
		nodeCommandReplyTo(t, f.node, command, map[string]any{"result": result})
	}
	requireWithdrawnLine(t, logs, "mwr-271-p1", task.Job)
	if _, err := os.Stat(filepath.Join(root, "jobs", task.Job, "events", "00003-job.revoked.json")); err != nil {
		t.Fatalf("job.close left no terminal record: %v", err)
	}
	if closes := herdr.called("pane", "close"); closes != 1 {
		t.Fatalf("pane closes %d", closes)
	}
	f.jobs.mu.Lock()
	record := f.jobs.records[task.Job]
	f.jobs.mu.Unlock()
	if !quotaRecordWithdrawn(record) {
		t.Fatalf("record %v", record)
	}
}
