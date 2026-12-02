package panewire

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
	"github.com/mgh3326/panewire/internal/jobowner"
)

// The timing boundary of an owed first close against a real node journal (hk
// 7982, hk 7874; consult-7934-ss "Contract / PR B" item 5). The node is real:
// its journal, its request and K fences, its skew-aware final admission gate
// and its ownership lock run as in production; only herdr is a fake.

// toCutoffMinus moves the hub's clock to d before the owed cutoff.
func toCutoffMinus(clock *deferClock, row ladderDeferral, d time.Duration) {
	clock.Advance(row.deadline().Add(-d).Sub(clock.Now()))
}

func (f *ladderCloseFixture) laneEventCount(t *testing.T) int {
	t.Helper()
	rows, err := f.hub.inbox.store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	return len(rows)
}

func fenceFrame(t *testing.T, b fleet.LadderCloseBinding, job, requestID string, requestOnly bool) json.RawMessage {
	t.Helper()
	args := nodeLadderFenceArgs{RequestID: requestID, Job: job, Node: b.Node, Epoch: b.Epoch, Attempt: b.Attempt, PaneID: b.Pane}
	if requestOnly {
		yes := true
		args.RequestOnly = &yes
	}
	return mustJSON(args)
}

func TestLadderOwedCloseRunsThroughTheRealNodeJournal(t *testing.T) {
	f, _, _ := owedFixture(t, "pw-task-7982-real-happy")
	n := f.useRealNode(t)
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Job != f.job+"-l1" || countLadderCloses(commandOps(commands)) != 1 {
		t.Fatalf("result=%+v ops=%v", result, commandOps(commands))
	}
	if n.paneCloses() != 1 {
		t.Fatalf("the node must close the pane once, closed %d", n.paneCloses())
	}
	if states := ladderRecordStates(t, n.client); len(states) != 1 || states[0] != nodeLadderClosed {
		t.Fatalf("the journal must hold one closed K: %v", states)
	}
}

// A frame the hub admitted before the cutoff and the node received after the
// node's own bound allows is refused at the node's final gate: zero runner
// calls, no journal record, and the step ends once through the bound
// settlement. The node's bound is two minutes, so a skewed node clock moves
// the refusal point and the hub's clock alone cannot decide it.
func TestLadderOwedLateDeliveryIsRefusedAtTheNodeGate(t *testing.T) {
	for i, tc := range []struct {
		name      string
		before    time.Duration // hub clock before the cutoff
		skew      time.Duration // node clock minus hub clock
		wantClose bool
	}{
		{name: "inside the node bound", before: 90 * time.Second},
		{name: "exactly at the node bound is refused", before: ladderActBeforeClockBound},
		{name: "one millisecond outside the bound runs", before: ladderActBeforeClockBound + time.Millisecond, wantClose: true},
		{name: "a node clock ahead of the hub refuses early", before: 5 * time.Minute, skew: 4 * time.Minute},
		{name: "a node clock behind the hub still runs", before: 3 * time.Minute, skew: -time.Minute, wantClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock, row := owedFixture(t, fmt.Sprintf("pw-task-7982-gate%d", i))
			n := f.useRealNode(t)
			n.skew = tc.skew
			toCutoffMinus(clock, row, tc.before)
			// A placement is offered in every case, so a close the node should
			// have refused ends the step with its own assertion below and never
			// leaves the handler waiting for a placement.
			result, commands := f.escalate(t, &placedAnywhere)
			if countLadderCloses(commandOps(commands)) != 1 {
				t.Fatalf("the hub admits the frame before the cutoff: ops=%v", commandOps(commands))
			}
			if tc.wantClose {
				if result.Job != f.job+"-l1" || n.paneCloses() != 1 {
					t.Fatalf("the close must run once: %+v closes=%d", result, n.paneCloses())
				}
				return
			}
			if n.paneCloses() != 0 || len(ladderRecordStates(t, n.client)) != 0 {
				t.Fatalf("a refused first close runs nothing and stores nothing: closes=%d records=%v", n.paneCloses(), ladderRecordStates(t, n.client))
			}
			if result.Code != "pane_not_closed" {
				t.Fatalf("the cutoff refusal settles the step once: %+v", result)
			}
			if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job {
				t.Fatalf("the author keeps its role: %v", got)
			}
			if rows := f.laneEventCount(t); rows != 1 {
				t.Fatalf("want one event for the final refusal, got %d", rows)
			}
		})
	}
}

// A writer that is held past the cutoff writes no frame: the admission check
// runs after the slot is held. The committed binding is then settled through
// the nonacting request fence, never inferred from the send.
func TestLadderOwedHeldWriterPastTheCutoffSendsNoFrame(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-held-writer")
	n := f.useRealNode(t)
	toCutoffMinus(clock, row, 10*time.Second)
	f.hub.ladderBeforeSend = func() { clock.Advance(10 * time.Second) }
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) {
		t.Fatalf("no acting frame may be written past the cutoff: %v", ops)
	}
	if !slices.Contains(ops, nodeCommandLadderFence) {
		t.Fatalf("the binding must be settled through its fence: %v", ops)
	}
	if n.paneCloses() != 0 || result.Code == "" || result.Job != "" {
		t.Fatalf("the step must end with no close: %+v closes=%d", result, n.paneCloses())
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job {
		t.Fatalf("the author keeps its role: %v", got)
	}
}

// A close that ran before the cutoff and whose reply was lost is recovered
// after the cutoff: the K's closed verdict governs, the successor is handed
// off, and no second close is sent.
func TestLadderOwedClosedBeforeTheCutoffIsRecoveredAfterIt(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-recover-closed")
	n := f.useRealNode(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	// The node closes the pane and the reply is lost with the caller.
	f.dropCloseReply = func() bool {
		cancel()
		return true
	}
	if result, err := f.hub.escalateAuthor(ctx, f.request()); err != nil || result.Code != "pending" {
		t.Fatalf("a lost reply keeps the stage: %+v err=%v", result, err)
	}
	if n.paneCloses() != 1 {
		t.Fatalf("setup: the node must have closed the pane once, closed %d", n.paneCloses())
	}
	f.dropCloseReply = nil
	clock.Advance(row.deadline().Sub(clock.Now()) + time.Second)
	f.take()
	result, commands := f.escalate(t, &placedAnywhere)
	ops := commandOps(commands)
	if result.Job != f.job+"-l1" {
		t.Fatalf("a pre-cutoff close recovers into a handoff after the cutoff: %+v ops=%v", result, ops)
	}
	if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) || n.paneCloses() != 1 {
		t.Fatalf("recovery reads the journal and never closes again: ops=%v closes=%d", ops, n.paneCloses())
	}
}

// A request fence bars one request and leaves the K without a verdict: the
// same owed step restages under a fresh request id, with the original cutoff,
// and the node acts once for it.
func TestLadderOwedRequestFenceRestagesUnderAFreshRequestWithTheSameCutoff(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-restage")
	n := f.useRealNode(t)
	first, err := fleet.NewRequestID()
	if err != nil {
		t.Fatal(err)
	}
	binding := f.stageScopedStage(t, n, row, first, 10*time.Minute)
	clock.Advance(10 * time.Minute)
	f.hub.expireStagedLadderSteps(t.Context())
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || len(got.events) != 0 {
		t.Fatalf("a proved request fence keeps the step owed and the author in place: %v", got)
	}
	if record, found := readRequestRecord(t, n.client, first); !found || record.State != nodeLadderFenced {
		t.Fatalf("the node must hold the request tombstone: %+v found=%v", record, found)
	}
	kept, found := f.owed(t)
	if !found || kept.State != ladderDeferralWaiting || kept.FirstMS != row.FirstMS || !kept.deadline().Equal(row.deadline()) {
		t.Fatalf("the original window must survive the restage: %+v (was %+v)", kept, row)
	}
	f.take()
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Job != f.job+"-l1" {
		t.Fatalf("the restaged step must hand off: %+v ops=%v", result, commandOps(commands))
	}
	args := ladderCloseArgsOf(t, commands)
	if args.RequestID == first || args.ActBeforeMS == nil || *args.ActBeforeMS != *binding.ActBeforeMS {
		t.Fatalf("a fresh request must keep the original cutoff: %+v first=%s binding=%+v", args, first, binding)
	}
	if n.paneCloses() != 1 {
		t.Fatalf("the node must close once, closed %d", n.paneCloses())
	}
}

// A request tombstone is replayed after a node restart: the hub's first fence
// answers a replay, so the scope is unproven by that answer. The hub asks again
// with a previously unused id (round 3's nonacting probe), and the fresh
// tombstone proves a request-scoped fence. Neither frame acts.
func TestLadderOwedRequestTombstoneReplayAfterNodeRestartIsClassifiedByAFreshProbe(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-replay")
	n := f.useRealNode(t)
	first, _ := fleet.NewRequestID()
	binding := f.stageScopedStage(t, n, row, first, 10*time.Minute)
	// An earlier invocation fenced the request, then the hub restarted before it
	// released the stage; the node restarted too.
	reply := n.run(nodeCommandLadderFence, fenceFrame(t, binding, f.job, first, true))
	if reply["error"] != nil {
		t.Fatalf("setup fence: %v", reply)
	}
	n.restart(t)
	f.take()
	clock.Advance(10 * time.Minute)
	f.hub.expireStagedLadderSteps(t.Context())
	commands := f.take()
	fences := 0
	seen := map[string]bool{first: true}
	for _, command := range commands {
		if op := string(command["op"]); op != `"`+nodeCommandLadderFence+`"` {
			if op == `"`+nodeCommandLadderClose+`"` || op == `"`+nodeCommandPaneClose+`"` {
				t.Fatalf("settling never acts: %s", op)
			}
			continue
		}
		var args nodeLadderFenceArgs
		if err := json.Unmarshal(command["args"], &args); err != nil {
			t.Fatal(err)
		}
		if args.RequestOnly == nil || !*args.RequestOnly {
			t.Fatalf("every fence of a scoped binding is request-only: %+v", args)
		}
		seen[args.RequestID] = true
		fences++
	}
	if fences != 2 || len(seen) != 2 {
		t.Fatalf("want the replayed fence and one probe under a new id, got %d fences over %d ids", fences, len(seen))
	}
	if n.paneCloses() != 0 {
		t.Fatalf("a fence never closes: %d", n.paneCloses())
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || len(got.events) != 0 {
		t.Fatalf("a request-scoped fence keeps the step owed: %v", got)
	}
	if kept, found := f.owed(t); !found || kept.State != ladderDeferralWaiting {
		t.Fatalf("the owed row must stay waiting: %+v found=%v", kept, found)
	}
}

// A K tombstone written without scope (by a hub that fenced the whole K) is
// final for that K: the probe finds the K tombstone and answers it as a replay,
// so the scoped step ends and never restages.
func TestLadderOwedLegacyKTombstoneWithoutScopeIsFinal(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-legacy-k")
	n := f.useRealNode(t)
	first, _ := fleet.NewRequestID()
	binding := f.stageScopedStage(t, n, row, first, 10*time.Minute)
	legacy, _ := fleet.NewRequestID()
	if reply := n.run(nodeCommandLadderFence, fenceFrame(t, binding, f.job, legacy, false)); reply["error"] != nil {
		t.Fatalf("setup K fence: %v", reply)
	}
	f.take()
	clock.Advance(10 * time.Minute)
	f.hub.expireStagedLadderSteps(t.Context())
	ops := commandOps(f.take())
	if ladderActingCloseSent(ops) || n.paneCloses() != 0 {
		t.Fatalf("no close may follow a K fence: %v", ops)
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job {
		t.Fatalf("the author keeps its role: %v", got)
	}
	if kept, found := f.owed(t); found && kept.State == ladderDeferralWaiting {
		t.Fatalf("a K fence is final for the K: the step must not stay owed: %+v", kept)
	}
	if f.laneEventCount(t) != 1 {
		t.Fatalf("the ended step files one notice, got %d events", f.laneEventCount(t))
	}
}

// An acting close delayed in the network and delivered after the hub settled
// the binding finds the tombstone and never runs, whether the hub fenced the
// request or the whole K.
func TestLadderOwedDelayedOldCloseFindsTheFence(t *testing.T) {
	for _, requestOnly := range []bool{true, false} {
		name := "K fence"
		if requestOnly {
			name = "request fence"
		}
		t.Run(name, func(t *testing.T) {
			f, _, row := owedFixture(t, "pw-task-7982-delayed"+map[bool]string{true: "r", false: "k"}[requestOnly])
			n := f.useRealNode(t)
			first, _ := fleet.NewRequestID()
			binding := f.stageScopedStage(t, n, row, first, 10*time.Minute)
			if reply := n.run(nodeCommandLadderFence, fenceFrame(t, binding, f.job, first, requestOnly)); reply["error"] != nil {
				t.Fatalf("setup fence: %v", reply)
			}
			late := ladderCloseArgs(f.job, binding)
			reply := n.run(nodeCommandLadderClose, mustJSON(late))
			result, ok := reply["result"].(nodeLadderCloseResult)
			if !ok || result.State != nodeLadderFenced || n.paneCloses() != 0 {
				t.Fatalf("a delayed old close must find the fence: %+v closes=%d", reply, n.paneCloses())
			}
		})
	}
}

// Row 7: a connection that loses an extension after the binding committed is
// never sent the first frame. Settlement needs the same extensions to ask the
// node, so with none it stays unresolved with one decision, and a connection
// that has them again settles the binding through its fence and never acts.
func TestLadderOwedExtensionLostAfterBindWithholdsTheFirstDispatch(t *testing.T) {
	f, _, row := owedFixture(t, "pw-task-7982-ext-lost")
	n := f.useRealNode(t)
	f.hub.ladderAfterBind = func() {
		f.hub.mu.Lock()
		delete(f.hub.nodes["machine-a"].capabilities, hubCapabilityLadderRecovery)
		f.hub.mu.Unlock()
	}
	result, commands := f.escalate(t, nil)
	ops := commandOps(commands)
	if result.Code != "pending" || ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) || n.paneCloses() != 0 {
		t.Fatalf("no first frame on a connection that lost an extension: %+v ops=%v", result, ops)
	}
	if got := outcomeOf(t, f); got.stage != "kept" || !slices.Equal(got.events, []string{"unresolved:esc"}) {
		t.Fatalf("the binding stays with one decision: %v", got)
	}
	stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
	if err != nil || stagedLadderClose(stage) == nil || stagedLadderClose(stage).ActBeforeMS == nil || *stagedLadderClose(stage).ActBeforeMS != row.deadline().UnixMilli() {
		t.Fatalf("the committed binding keeps its cutoff: %+v err=%v", stage, err)
	}
	f.hub.ladderAfterBind = nil
	f.extend(true)
	f.take()
	result, commands = f.escalate(t, nil)
	if ladderActingCloseSent(commandOps(commands)) || n.paneCloses() != 0 {
		t.Fatalf("a committed binding is settled, never acted on, by a later call: %v", commandOps(commands))
	}
	if result.Code != deferredCode {
		t.Fatalf("a request fence inside the open window keeps the step owed: %+v", result)
	}
	if kept, found := f.owed(t); !found || kept.State != ladderDeferralWaiting || kept.FirstMS != row.FirstMS {
		t.Fatalf("the original window survives: %+v found=%v", kept, found)
	}
}

// Row 18: a request fence of a stage that is still current withdraws the step
// to its existing owed reason and original cutoff, with the author's role back
// and nothing said to the owner.
func TestLadderOwedRequestFenceOfACurrentStageKeepsTheOwedReason(t *testing.T) {
	f, _, row := owedFixture(t, "pw-task-7982-current")
	n := f.useRealNode(t)
	first, _ := fleet.NewRequestID()
	f.stageScopedStage(t, n, row, first, 0)
	f.take()
	result, _ := f.escalate(t, nil)
	if result.Code != deferredCode || result.Reason != row.Reason {
		t.Fatalf("the step stays owed for its existing reason: %+v want reason %q", result, row.Reason)
	}
	if kept, found := f.owed(t); !found || kept.State != ladderDeferralWaiting || kept.FirstMS != row.FirstMS || !kept.deadline().Equal(row.deadline()) {
		t.Fatalf("the original cutoff survives: %+v found=%v", kept, found)
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || len(got.events) != 0 {
		t.Fatalf("stage released, author restored, owner told nothing: %v", got)
	}
	if n.paneCloses() != 0 {
		t.Fatalf("a fence never closes: %d", n.paneCloses())
	}
}

// Row 19: a conclusive fence once the cutoff has been reached ends the step
// with one final notice and creates no fresh request: the next call finds no
// stage and sends no frame.
func TestLadderOwedConclusiveFenceAfterTheCutoffEndsTheStepWithoutAFreshRequest(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-after-cutoff")
	n := f.useRealNode(t)
	first, _ := fleet.NewRequestID()
	f.stageScopedStage(t, n, row, first, 10*time.Minute)
	clock.Advance(row.deadline().Sub(clock.Now()))
	f.take()
	f.hub.expireStagedLadderSteps(t.Context())
	f.hub.resumeDeferredLadderSteps(t.Context())
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || !slices.Equal(got.events, []string{"preflight:pane_not_closed"}) {
		t.Fatalf("one final notice, the author restored: %v", got)
	}
	f.take()
	result, commands := f.escalate(t, nil)
	if ladderActingCloseSent(commandOps(commands)) || slices.Contains(commandOps(commands), nodeCommandLadderFence) || n.paneCloses() != 0 {
		t.Fatalf("no fresh request after the cutoff: %v", commandOps(commands))
	}
	if _, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		t.Fatalf("no stage may be created after the cutoff: %+v", result)
	}
}

// Row 10: a receipt the node does not accept (the hub's grant was revoked)
// is a known refusal: zero close, no journal record, and the step ends once.
func TestLadderOwedRevokedGrantIsAKnownRefusal(t *testing.T) {
	f, _, _ := owedFixture(t, "pw-task-7982-revoked")
	n := f.useRealNode(t)
	if err := jobowner.Revoke(filepath.Join(n.root, "jobs"), f.job, 4); err != nil {
		t.Fatal(err)
	}
	result, commands := f.escalate(t, nil)
	if result.Code != "pane_not_closed" || countLadderCloses(commandOps(commands)) != 1 {
		t.Fatalf("a refused first close ends the step once: %+v ops=%v", result, commandOps(commands))
	}
	if n.paneCloses() != 0 || len(ladderRecordStates(t, n.client)) != 0 {
		t.Fatalf("a refusal runs nothing and stores nothing: closes=%d records=%v", n.paneCloses(), ladderRecordStates(t, n.client))
	}
	if got := outcomeOf(t, f); got.stage != "released" || got.role != f.job || len(got.events) != 1 {
		t.Fatalf("the author keeps its role, one event: %v", got)
	}
}

// Row 11: an ownership lock the node cannot take leaves the close unknown: the
// first close is not run, the verdict is preserved as unresolved with one
// decision, and the stage stays bound.
func TestLadderOwedBusyOwnerLockIsUnresolved(t *testing.T) {
	f, _, _ := owedFixture(t, "pw-task-7982-lock-busy")
	n := f.useRealNode(t)
	release, held, err := jobowner.TryLock(filepath.Join(n.root, "jobs"), f.job)
	if err != nil || !held {
		t.Fatalf("setup: held=%v err=%v", held, err)
	}
	defer release()
	result, _ := f.escalate(t, nil)
	if result.Code != "pending" || n.paneCloses() != 0 {
		t.Fatalf("no close without the ownership proof: %+v closes=%d", result, n.paneCloses())
	}
	if got := outcomeOf(t, f); got.stage != "kept" || !slices.Equal(got.events, []string{"unresolved:esc"}) {
		t.Fatalf("the verdict stays unresolved with one decision: %v", got)
	}
}
