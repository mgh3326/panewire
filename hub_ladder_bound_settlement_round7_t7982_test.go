package panewire

import (
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The three round-7 findings on #1016 (r4758054482, r4758054500, r4758075485),
// through the real handler and sweep entry points, with barriers at the fence
// reply, after the lost mark and at the last task check (consult-7934-ss
// "Contract / PR B" item 4). Each case changes the world at one barrier and
// asserts the durable result: at most one successor accepted or placed, zero
// rebinds for a superseded or independently ended step, one logical event, and
// no contradictory notice.

type barrierName string

const (
	atFenceReply barrierName = "fence reply"
	afterLost    barrierName = "after the lost mark"
	atTaskCheck  barrierName = "last task check"
)

func (f *ladderCloseFixture) setBarrier(name barrierName, change func()) {
	switch name {
	case atFenceReply:
		f.hub.ladderAfterVerdict = change
	case afterLost:
		f.hub.ladderAfterMarkLost = change
	case atTaskCheck:
		f.hub.ladderBeforeTaskCheck = change
	}
}

type barrierCase struct {
	name     string
	verdict  string
	barrier  barrierName
	change   func(f *ladderCloseFixture)
	want     boundOutcome
	markLost int
}

func barrierCases() []barrierCase {
	independent := func(f *ladderCloseFixture) { f.endHolder("quota_stop pool=claude") }
	escalated := func(f *ladderCloseFixture) {
		f.jobs.mu.Lock()
		f.jobs.records[f.job]["state"] = "escalated"
		f.jobs.mu.Unlock()
	}
	matching := func(f *ladderCloseFixture) { f.endHolder(fleet.LadderStepEndReason(5, f.job+"-l1")) }
	moved := func(f *ladderCloseFixture) {
		f.mu.Lock()
		f.taskBound = "another-job"
		f.mu.Unlock()
	}
	return []barrierCase{
		// r4758054482: an unrelated loss during the fence of a settled close.
		{name: "closed, unrelated loss", verdict: nodeLadderClosed, barrier: atFenceReply, change: independent,
			want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		{name: "closed, unrelated escalation", verdict: nodeLadderClosed, barrier: atFenceReply, change: escalated,
			want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		{name: "gone, unrelated loss", verdict: nodeLadderGone, barrier: atFenceReply, change: independent,
			want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		// ...and the matching end resumes the positive handoff.
		{name: "closed, late matching end", verdict: nodeLadderClosed, barrier: atFenceReply, change: matching,
			want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "gone, late matching end", verdict: nodeLadderGone, barrier: atFenceReply, change: matching,
			want: boundOutcome{stage: "accepted", role: "*successor"}},
		// r4758075485: the task still names the parent while the author is
		// stopped by something else; and a task that moves later never places.
		{name: "closed, task moves at the fence reply", verdict: nodeLadderClosed, barrier: atFenceReply, change: moved,
			want: boundOutcome{stage: "released", role: "*holder", events: []string{"preflight:job_mismatch"}}},
		{name: "closed, task moves after the lost mark", verdict: nodeLadderClosed, barrier: afterLost, change: moved,
			want: boundOutcome{stage: "released", events: []string{"preflight:job_mismatch"}}, markLost: 1},
		{name: "closed, task moves at the last check", verdict: nodeLadderClosed, barrier: atTaskCheck, change: moved,
			want: boundOutcome{stage: "released", events: []string{"preflight:job_mismatch"}}, markLost: 1},
		{name: "gone, task moves at the last check", verdict: nodeLadderGone, barrier: atTaskCheck, change: moved,
			want: boundOutcome{stage: "released", events: []string{"preflight:job_mismatch"}}, markLost: 1},
	}
}

func TestBoundSettlementSurvivesChangesAtEachBarrier(t *testing.T) {
	for i, tc := range barrierCases() {
		for j, caller := range boundCallers[:2] { // the handler retry and the expiry sweep
			t.Run(fmt.Sprintf("%s at the %s/%s", tc.name, tc.barrier, caller.name), func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-b%d-%d", i, j), true)
				f.stageBoundLiveSuccessor(t)
				f.fenceAnswer = tc.verdict
				f.explicitRebind = true
				f.lateClock()
				f.take()
				var fired sync.Once
				f.setBarrier(tc.barrier, func() { fired.Do(func() { tc.change(f) }) })
				want := tc.want
				switch want.role {
				case "*successor":
					want.role = f.job + "-l1"
				case "*holder":
					want.role = f.job
				}
				ops := caller.run(t, f, want.stage == "accepted")
				if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) {
					t.Fatalf("a committed stage is never closed again: %v", ops)
				}
				if got := outcomeOf(t, f); got.stage != want.stage || got.role != want.role || !slices.Equal(got.events, want.events) {
					t.Fatalf("got %v, want %v (ops %v)", got, want, ops)
				}
				marks := 0
				for _, op := range ops {
					if op == nodeCommandJobMarkLost {
						marks++
					}
				}
				if marks != tc.markLost {
					t.Fatalf("job.mark_lost sent %d times, want %d: %v", marks, tc.markLost, ops)
				}
				if want.stage == "released" && len(f.rebindArgs) != 0 {
					t.Fatalf("a superseded or ended step must not rebind the task: %v", f.rebindArgs)
				}
				if want.stage == "accepted" && caller.name == "handler retry" && (len(f.rebindArgs) != 4 || f.rebindArgs[2] != f.job+"-l1") {
					t.Fatalf("the handoff rebinds the task to the successor: %v", f.rebindArgs)
				}
			})
		}
	}
}

// A proven fence with unreadable inventory settles once as pane_not_closed for
// a live author and for a completed one, however often the sweep or the retry
// runs: the unknown inventory neither retains the stage forever nor reports an
// end (r4758054500).
func TestBoundSettlementUnknownInventoryAfterAProvenFenceSettlesOnce(t *testing.T) {
	for _, completed := range []bool{false, true} {
		for j, caller := range boundCallers[:2] {
			name := "live"
			if completed {
				name = "completed"
			}
			t.Run(name+"/"+caller.name, func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-u%v%d", completed, j), true)
				if completed {
					f.stageBoundCompletedSuccessor(t)
				} else {
					f.stageBoundLiveSuccessor(t)
				}
				f.fenceAnswer = nodeLadderFenced
				f.update(func() { f.panesUnknown = true })
				f.lateClock()
				want := boundOutcome{stage: "released", events: []string{"preflight:pane_not_closed"}}
				if !completed {
					want.role = f.job
				}
				for round := range 2 {
					caller.run(t, f, false)
					if got := outcomeOf(t, f); got.stage != want.stage || got.role != want.role || !slices.Equal(got.events, want.events) {
						t.Fatalf("round %d: got %v, want %v", round, got, want)
					}
				}
			})
		}
	}
}

// A retry racing the expiry sweep settles the stage once: one successor, one
// rebind at most, no contradictory notice.
func TestBoundSettlementRetryRacingExpirySettlesOnce(t *testing.T) {
	f := newLadderCloseFixture(t, "pw-task-7982-race", true)
	f.stageBoundLiveSuccessor(t)
	f.fenceAnswer = nodeLadderClosed
	f.explicitRebind = true
	f.lateClock()
	f.take()
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		f.hub.expireStagedLadderSteps(t.Context())
	}()
	f.escalate(t, &placedAnywhere)
	wg.Wait()
	ops := commandOps(f.take())
	if ladderActingCloseSent(ops) {
		t.Fatalf("no acting close from a committed stage: %v", ops)
	}
	if got := outcomeOf(t, f); got.stage != "accepted" || len(got.events) != 0 {
		t.Fatalf("one successor, no contradictory notice: %v", got)
	}
	if len(f.rebindArgs) != 4 || f.rebindArgs[2] != f.job+"-l1" {
		t.Fatalf("the task is rebound once, to the successor: %v", f.rebindArgs)
	}
}
