package panewire

import (
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Owed pane-close enablement (hk 7982; consult-7934-ss "Scope / PR B" and
// "Contract / PR B" item 5): the first close of an owed step is a timed,
// request-scoped frame, sent only on a connection that carries both
// extensions, and never at or after the original owed cutoff.

// extend gives the fixture's node both ladder extensions (deadline and
// recovery); the base capability is the fixture's own.
func (f *ladderCloseFixture) extend(capable bool) {
	f.hub.mu.Lock()
	defer f.hub.mu.Unlock()
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderDeadline] = capable
	f.hub.nodes["machine-a"].capabilities[hubCapabilityLadderRecovery] = capable
}

// owedFixture is a ladder fixture whose step is owed: the author was busy at
// the first call, so the row exists with its original cutoff, and the author is
// idle again with the hub's clock under the test's control.
func owedFixture(t *testing.T, job string) (*ladderCloseFixture, *deferClock, ladderDeferral) {
	t.Helper()
	f := newLadderCloseFixture(t, job, true)
	f.extend(true)
	clock := newDeferClock()
	f.hub.now = clock.Now
	f.update(func() { f.paneStatus = "working" })
	if result := f.call(t, 0); result.Code != deferredCode {
		t.Fatalf("a busy author must owe the step: %+v", result)
	}
	row, found := f.owed(t)
	if !found {
		t.Fatal("no owed row")
	}
	f.update(func() { f.paneStatus = "" })
	f.take()
	return f, clock, row
}

// The first close of an owed step runs on a capable node: one timed frame whose
// cutoff is the owed row's original deadline, under a request-scoped binding
// persisted before the send, and its closed verdict hands the step off.
func TestLadderOwedCloseRunsOnACapableNode(t *testing.T) {
	f, _, row := owedFixture(t, "pw-task-7982-owed-capable")
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, &placedAnywhere)
	if result.Code != "" || result.Job != f.job+"-l1" {
		t.Fatalf("the owed step must hand off: %+v ops=%v", result, commandOps(commands))
	}
	if countLadderCloses(commandOps(commands)) != 1 {
		t.Fatalf("want one acting close, got %v", commandOps(commands))
	}
	bound := f.stageAtSend
	if bound == nil || bound.ActBeforeMS == nil || *bound.ActBeforeMS != row.deadline().UnixMilli() || !bound.RequestOnly {
		t.Fatalf("the binding frozen before the send must carry the owed cutoff and the request scope: %+v", bound)
	}
	args := ladderCloseArgsOf(t, commands)
	if args.ActBeforeMS == nil || *args.ActBeforeMS != row.deadline().UnixMilli() || args.RequestID != bound.RequestID {
		t.Fatalf("the frame must carry the binding's cutoff and request: %+v binding=%+v", args, bound)
	}
	// The row stays through acceptance until the placement outcome is processed.
	if _, found := f.owed(t); found {
		// escalateAuthorOutcome ran with the placement, which clears the row.
		t.Fatalf("the owed row must end with the placement outcome")
	}
}

// An owed step whose node lacks either extension on the exact connection gets
// no first close, no binding with a stripped cutoff and no plain fallback: it
// stays pending with the same unbound stage and the same window.
func TestLadderOwedCloseNeedsBothExtensionsOnTheExactConnection(t *testing.T) {
	for i, missing := range []string{hubCapabilityLadderDeadline, hubCapabilityLadderRecovery, hubCapabilityLadderClose} {
		t.Run(missing, func(t *testing.T) {
			f, _, row := owedFixture(t, fmt.Sprintf("pw-task-7982-owed-miss%d", i))
			f.hub.mu.Lock()
			delete(f.hub.nodes["machine-a"].capabilities, missing)
			f.hub.mu.Unlock()
			f.answer = nodeLadderClosed
			result, commands := f.escalate(t, &placedAnywhere)
			if result.Code != "pending" || ladderActingCloseSent(commandOps(commands)) || slices.Contains(commandOps(commands), nodeCommandPaneClose) {
				t.Fatalf("a connection missing %s must get no close: %+v ops=%v", missing, result, commandOps(commands))
			}
			assertUnboundLadderStage(t, f, nil)
			if got, found := f.owed(t); !found || got.FirstMS != row.FirstMS || got.State != ladderDeferralWaiting {
				t.Fatalf("the window changed: %+v found=%v", got, found)
			}
		})
	}
}

// The cutoff is exclusive on every side: at equality the step ends with
// deferred_expired and the node sees no frame, one millisecond before it the
// close runs.
func TestLadderOwedCloseIsRefusedAtTheCutoff(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-owed-equality")
	clock.Advance(row.deadline().Sub(clock.Now()))
	f.answer = nodeLadderClosed
	bound := false
	f.hub.ladderAfterBind = func() { bound = true }
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode || ladderActingCloseSent(commandOps(commands)) {
		t.Fatalf("at equality want deferred_expired and no close: %+v ops=%v", result, commandOps(commands))
	}
	if bound {
		t.Fatal("at equality no binding may be committed: the writer's refusal is the second line, not the first")
	}

	g, gclock, grow := owedFixture(t, "pw-task-7982-owed-before")
	gclock.Advance(grow.deadline().Sub(gclock.Now()) - time.Millisecond)
	g.answer = nodeLadderClosed
	got, gcommands := g.escalate(t, &placedAnywhere)
	if got.Job != g.job+"-l1" || countLadderCloses(commandOps(gcommands)) != 1 {
		t.Fatalf("one millisecond before the cutoff the close runs: %+v ops=%v", got, commandOps(gcommands))
	}
}

// Both deadlines of an owed binding are exclusive: the original window's end
// and the stage's admission window. The time is compared exactly, which a stored
// (millisecond) stage deadline cannot show, so the sample is tested directly.
func TestLadderDeadlinesPassedIsExclusiveOnBothDeadlines(t *testing.T) {
	row := &ladderDeferral{FirstMS: time.Date(2026, 12, 2, 0, 0, 0, 0, time.UTC).UnixMilli()}
	cutoff := row.deadline()
	later := hubSpawnTask{Deadline: cutoff.Add(time.Hour)}
	earlier := hubSpawnTask{Deadline: cutoff.Add(-time.Hour).Add(123 * time.Nanosecond)}
	for _, tc := range []struct {
		name     string
		now      time.Time
		stage    hubSpawnTask
		deferral *ladderDeferral
		want     bool
	}{
		{"before the cutoff", cutoff.Add(-time.Nanosecond), later, row, false},
		{"at the cutoff", cutoff, later, row, true},
		{"after the cutoff", cutoff.Add(time.Nanosecond), later, row, true},
		{"before the stage deadline", earlier.Deadline.Add(-time.Nanosecond), earlier, row, false},
		{"at the stage deadline", earlier.Deadline, earlier, row, true},
		{"after the stage deadline", earlier.Deadline.Add(time.Nanosecond), earlier, row, true},
		{"a step that is not owed is not time bound", cutoff.Add(time.Hour), later, nil, false},
	} {
		h := &HubServer{now: func() time.Time { return tc.now }}
		if got := h.ladderDeadlinesPassed(tc.stage, tc.deferral); got != tc.want {
			t.Errorf("%s: got %v, want %v", tc.name, got, tc.want)
		}
	}
}

// A commit that crosses the cutoff commits nothing: the clock is sampled inside
// the binding's transaction, so a clock that passes the cutoff between the
// candidate and the commit leaves no binding and sends no frame. The first
// case crosses before the commit starts, the second inside its transaction,
// after the first sample passed.
func TestLadderOwedCommitCrossingTheCutoffBindsNothing(t *testing.T) {
	for i, where := range []string{"before the commit", "inside the transaction"} {
		t.Run(where, func(t *testing.T) {
			f, clock, row := owedFixture(t, fmt.Sprintf("pw-task-7982-cross%d", i))
			cross := func() { clock.Advance(row.deadline().Sub(clock.Now())) }
			if where == "before the commit" {
				f.hub.ladderBeforeBind = cross
			} else {
				f.hub.ladderInBind = cross
			}
			bound := false
			f.hub.ladderAfterBind = func() {
				bound = true
				t.Error("a binding was committed across the cutoff")
			}
			f.answer = nodeLadderClosed
			result, commands := f.escalate(t, &placedAnywhere)
			if bound {
				return
			}
			if result.Code != deferredExpiredCode || ladderActingCloseSent(commandOps(commands)) {
				t.Fatalf("a commit crossing the cutoff must end the step with no close: %+v ops=%v", result, commandOps(commands))
			}
			if stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1"); err == nil && stagedLadderClose(stage) != nil {
				t.Fatalf("a binding was committed across the cutoff: %+v", stagedLadderClose(stage))
			}
			if got, found := f.owed(t); found && got.State == ladderDeferralWaiting {
				t.Fatalf("the step is still owed after the cutoff: %+v", got)
			}
		})
	}
}

// A pane capture that fails after the cutoff is not a refusal of the close: it
// never ran, so the step ends as deferred_expired and no final refusal is made
// up from the failed capture.
func TestLadderOwedCaptureFailurePastTheCutoffEndsTheStepExpired(t *testing.T) {
	f, clock, row := owedFixture(t, "pw-task-7982-owed-capture")
	f.captureFails = true
	f.hub.ladderAfterCapture = func() { clock.Advance(row.deadline().Sub(clock.Now())) }
	f.answer = nodeLadderClosed
	result, commands := f.escalate(t, nil)
	if result.Code != deferredExpiredCode || ladderActingCloseSent(commandOps(commands)) {
		t.Fatalf("a capture that failed past the cutoff ends the step expired: %+v ops=%v", result, commandOps(commands))
	}
	if events := laneEventKinds(t, f); !slices.Equal(events, []string{"preflight:deferred_expired"}) {
		t.Fatalf("one final notice, and no refusal made up from the failed capture: %v", events)
	}
}

// The persisted fields survive the store round trip, and a binding written by
// PR A's hub (no cutoff, no scope) reads back unchanged.
func TestLadderCloseBindingExtensionsRoundTrip(t *testing.T) {
	cutoff := time.Date(2026, 12, 3, 0, 0, 0, 0, time.UTC).UnixMilli()
	for _, binding := range []fleet.LadderCloseBinding{
		{Protocol: fleet.LadderCloseProtocolV1, RequestID: "r", Node: "machine-a", Epoch: 3, Attempt: "a", Pane: "w1:p1", Name: "n", ActBeforeMS: &cutoff, RequestOnly: true},
		{Protocol: fleet.LadderCloseProtocolV1, RequestID: "r", Node: "machine-a", Epoch: 3, Attempt: "a", Pane: "w1:p1", Name: "n"},
	} {
		raw, err := json.Marshal(binding)
		if err != nil {
			t.Fatal(err)
		}
		var back fleet.LadderCloseBinding
		if err := json.Unmarshal(raw, &back); err != nil {
			t.Fatal(err)
		}
		if (back.ActBeforeMS == nil) != (binding.ActBeforeMS == nil) || back.RequestOnly != binding.RequestOnly ||
			back.ActBeforeMS != nil && *back.ActBeforeMS != *binding.ActBeforeMS {
			t.Fatalf("round trip changed the binding: %s -> %+v", raw, back)
		}
		if binding.ActBeforeMS == nil && strings.Contains(string(raw), "act_before_ms") || binding.ActBeforeMS == nil && strings.Contains(string(raw), "request_only") {
			t.Fatalf("a base binding must not grow fields: %s", raw)
		}
	}
}
