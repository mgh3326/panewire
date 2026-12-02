package panewire

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// One decision for every caller (hk 7982; consult-7934-ss "Contract / PR B"
// item 3): the handler's retry of a committed row, the expiry sweep and the
// stage resume read the same facts and leave the same durable result and the
// same logical events for the same circumstances. Each circumstance names its
// expected outcome outright, so a caller that drifts fails against the
// contract and not against another caller.

type boundOutcome struct {
	stage  string // kept, released or accepted
	role   string // the job that holds the task role, "" for none
	events []string
}

func (o boundOutcome) String() string {
	return fmt.Sprintf("stage=%s role=%q events=%v", o.stage, o.role, o.events)
}

// laneEventKinds is the terminal and decision events filed to the owner lane,
// as their kinds ("ended:parent_ended", "preflight:pane_not_closed",
// "unresolved:esc"), sorted. The handoff's own notice is filed when the
// placement outcome is processed, whoever accepted the stage, so it is not one
// of them.
func laneEventKinds(t *testing.T, f *ladderCloseFixture) []string {
	t.Helper()
	rows, err := f.hub.inbox.store.list("parent", false)
	if err != nil {
		t.Fatal(err)
	}
	prefix := fmt.Sprintf("ladder-step:%s:5:", f.job)
	var kinds []string
	for _, row := range rows {
		if after, ok := strings.CutPrefix(row.Event.EventID, prefix); ok {
			kinds = append(kinds, after)
		}
	}
	slices.Sort(kinds)
	return kinds
}

func outcomeOf(t *testing.T, f *ladderCloseFixture) boundOutcome {
	t.Helper()
	out := boundOutcome{stage: "released", events: laneEventKinds(t, f)}
	if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil {
		out.stage = "accepted"
		if stage.Status == "staged" {
			out.stage = "kept"
		}
	}
	if _, job, _, err := f.hub.inbox.store.spawnRoleOwner(t.Context(), "42:implementer"); err == nil {
		out.role = job
	}
	return out
}

// boundCaller runs one caller and returns the node commands it sent.
type boundCaller struct {
	name string
	run  func(t *testing.T, f *ladderCloseFixture, accepted bool) []string
}

func (f *ladderCloseFixture) lateClock() {
	f.hub.now = func() time.Time { return time.Now().Add(10 * time.Minute) }
}

// boundCallers are the automatic callers that settle a committed stage.
var boundCallers = []boundCaller{
	{"handler retry", func(t *testing.T, f *ladderCloseFixture, accepted bool) []string {
		var placed *hubSpawnOutcome
		if accepted {
			value := placedAnywhere
			placed = &value
		}
		_, commands := f.escalate(t, placed)
		return commandOps(commands)
	}},
	{"expiry sweep", func(t *testing.T, f *ladderCloseFixture, _ bool) []string {
		f.hub.expireStagedLadderSteps(t.Context())
		return commandOps(f.take())
	}},
	{"stage resume", func(t *testing.T, f *ladderCloseFixture, _ bool) []string {
		app, err := f.hub.newSpawnApp(io.Discard, io.Discard)
		if err != nil {
			t.Fatal(err)
		}
		stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
		if err != nil {
			t.Fatal(err)
		}
		f.hub.activateExpiredLadderStage(context.Background(), app, stage, f.job, "42", "42:implementer")
		return commandOps(f.take())
	}},
}

type boundCase struct {
	name      string
	completed bool
	verdict   string
	setup     func(f *ladderCloseFixture)
	want      boundOutcome
}

func boundCases() []boundCase {
	exact := func(f *ladderCloseFixture) { f.endHolder(fleet.LadderStepEndReason(5, f.job+"-l1")) }
	independent := func(f *ladderCloseFixture) { f.endHolder("quota_stop pool=claude") }
	pane := func(absent, unknown bool) func(*ladderCloseFixture) {
		return func(f *ladderCloseFixture) { f.update(func() { f.paneAbsent, f.panesUnknown = absent, unknown }) }
	}
	moved := func(f *ladderCloseFixture) {
		f.mu.Lock()
		f.taskBound = "another-job"
		f.mu.Unlock()
	}
	return []boundCase{
		// A live author.
		{name: "live: closed marks the author lost and hands off", verdict: nodeLadderClosed, want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "live: gone marks the author lost and hands off", verdict: nodeLadderGone, want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "live: closed after this step's own end resumes", verdict: nodeLadderClosed, setup: exact, want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "live: gone after this step's own end resumes", verdict: nodeLadderGone, setup: exact, want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "live: an independent loss ends the step", verdict: nodeLadderClosed, setup: independent, want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		{name: "live: a moved task supersedes a closed stage", verdict: nodeLadderClosed, setup: moved, want: boundOutcome{stage: "released", role: "*holder", events: []string{"preflight:job_mismatch"}}},
		{name: "live: a fence with the author present is staged_expired", verdict: nodeLadderFenced, want: boundOutcome{stage: "released", role: "*holder", events: []string{"preflight:staged_expired"}}},
		{name: "live: a fence with unreadable inventory settles once", verdict: nodeLadderFenced, setup: pane(false, true), want: boundOutcome{stage: "released", role: "*holder", events: []string{"preflight:pane_not_closed"}}},
		{name: "live: a fence with the pane gone waits for the end", verdict: nodeLadderFenced, setup: pane(true, false), want: boundOutcome{stage: "kept", role: "*successor"}},
		{name: "live: a final refusal settles", verdict: nodeLadderRefused, want: boundOutcome{stage: "released", role: "*holder", events: []string{"preflight:pane_not_closed"}}},
		{name: "live: an unknown record retains with one decision", verdict: nodeLadderUnknown, want: boundOutcome{stage: "kept", role: "*successor", events: []string{"unresolved:esc"}}},
		{name: "live: a fence after this step's own end never activates", verdict: nodeLadderFenced, setup: exact, want: boundOutcome{stage: "released", events: []string{"preflight:pane_not_closed"}}},
		// A completed author.
		{name: "completed: closed with the pane gone hands off", completed: true, verdict: nodeLadderClosed, setup: pane(true, false), want: boundOutcome{stage: "accepted", role: "*successor"}},
		{name: "completed: closed with the pane still listed waits", completed: true, verdict: nodeLadderClosed, want: boundOutcome{stage: "kept", role: "*successor"}},
		{name: "completed: closed with unreadable inventory asks once", completed: true, verdict: nodeLadderClosed, setup: pane(false, true), want: boundOutcome{stage: "kept", role: "*successor", events: []string{"unresolved:esc"}}},
		{name: "completed: gone ends the step", completed: true, verdict: nodeLadderGone, want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		{name: "completed: a fence with the pane gone ends the step", completed: true, verdict: nodeLadderFenced, setup: pane(true, false), want: boundOutcome{stage: "released", events: []string{"ended:parent_ended"}}},
		{name: "completed: a fence with the author present is staged_expired", completed: true, verdict: nodeLadderFenced, want: boundOutcome{stage: "released", events: []string{"preflight:staged_expired"}}},
		{name: "completed: a fence with unreadable inventory settles once", completed: true, verdict: nodeLadderFenced, setup: pane(false, true), want: boundOutcome{stage: "released", events: []string{"preflight:pane_not_closed"}}},
	}
}

func TestBoundSettlementIsOneDecisionForEveryCaller(t *testing.T) {
	for i, tc := range boundCases() {
		for j, caller := range boundCallers {
			t.Run(fmt.Sprintf("%s/%s", tc.name, caller.name), func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-c%d-%d", i, j), true)
				if tc.completed {
					f.stageBoundCompletedSuccessor(t)
				} else {
					f.stageBoundLiveSuccessor(t)
				}
				if tc.verdict == nodeLadderRefused {
					f.fenceAnswer = nodeLadderRefused
				} else {
					f.fenceAnswer = tc.verdict
				}
				if tc.setup != nil {
					tc.setup(f)
				}
				f.explicitRebind = true
				f.lateClock()
				f.take()
				want := tc.want
				switch want.role {
				case "*successor":
					want.role = f.job + "-l1"
				case "*holder":
					want.role = f.job
				}
				ops := caller.run(t, f, want.stage == "accepted")
				if ladderActingCloseSent(ops) || slices.Contains(ops, nodeCommandPaneClose) || slices.Contains(ops, nodeCommandPaneCapture) {
					t.Fatalf("settling a committed stage never closes or captures: %v", ops)
				}
				if got := outcomeOf(t, f); got.stage != want.stage || got.role != want.role || !slices.Equal(got.events, want.events) {
					t.Fatalf("got %v, want %v (ops %v)", got, want, ops)
				}
				if want.stage == "released" && len(f.rebindArgs) != 0 {
					t.Fatalf("a stage that was released must not rebind the task: %v", f.rebindArgs)
				}
			})
		}
	}
}
