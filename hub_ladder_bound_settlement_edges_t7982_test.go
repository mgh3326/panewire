package panewire

import (
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The writes of a bound settlement (hk 7982; consult-7934-ss "Contract / PR B"
// items 2-4): what the one transaction and the one compare-and-swap leave
// behind when the world changes after the facts were read. The decision table
// cannot see these: they are properties of the write, not of the facts.

// rawStage reads the columns the staged-to-accepted compare-and-swap owns.
func rawStage(t *testing.T, f *ladderCloseFixture, id string) (status string, claimedMS, deadlineMS int64, found bool) {
	t.Helper()
	store := f.hub.inbox.store
	err := store.db.QueryRowContext(t.Context(), store.q(`SELECT status, claimed_ms, deadline_ms FROM spawn_operations WHERE request_id=?`), id).Scan(&status, &claimedMS, &deadlineMS)
	return status, claimedMS, deadlineMS, err == nil
}

// Acceptance leaves the owed row in place whoever accepted: only the placement
// outcome ends it, and that outcome is processed by the next handler call.
func TestBoundSettlementAcceptanceKeepsTheOwedRowUntilThePlacementOutcome(t *testing.T) {
	for i, caller := range boundCallers[1:] {
		t.Run(caller.name, func(t *testing.T) {
			f, _, row, id := committedOwedStage(t, fmt.Sprintf("pw-task-7982-keep%d", i))
			f.explicitRebind = true
			f.fenceAnswer = nodeLadderClosed
			f.take()
			caller.run(t, f, false)
			stage, err := f.hub.inbox.store.spawnTask(t.Context(), id)
			if err != nil || stage.Status == "staged" {
				t.Fatalf("the caller must have accepted the stage: %+v err=%v", stage, err)
			}
			if got, found := f.owed(t); !found || got != row {
				t.Fatalf("an accepted step stays owed until the placement outcome: %+v found=%v want %+v", got, found, row)
			}
			if len(f.rebindArgs) != 0 {
				t.Fatalf("nothing is rebound before the placement outcome: %v", f.rebindArgs)
			}
			f.take()
			if result, _ := f.escalate(t, &placedAnywhere); result.Job != f.job+"-l1" {
				t.Fatalf("the placement outcome finishes the handoff: %+v", result)
			}
			if _, found := f.owed(t); found {
				t.Fatal("the placement outcome ends the owed row")
			}
		})
	}
}

// Activation is a compare-and-swap on a staged row. A row another actor already
// moved on (claimed by the placement loop) is not written again, and a row that
// was withdrawn is never reported as accepted.
func TestBoundSettlementActivationIsACompareAndSwapOnAStagedRow(t *testing.T) {
	setup := func(t *testing.T, name string, change func(f *ladderCloseFixture, id string)) (*ladderCloseFixture, string) {
		f := newLadderCloseFixture(t, "pw-task-7982-cas-"+name, true)
		f.stageBoundLiveSuccessor(t)
		stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
		if err != nil {
			t.Fatal(err)
		}
		id := stage.Request.RequestID
		f.fenceAnswer = nodeLadderClosed
		f.explicitRebind = true
		f.hub.ladderBeforeTaskCheck = func() { change(f, id) }
		f.lateClock()
		f.take()
		return f, id
	}
	t.Run("a claimed row is not written again", func(t *testing.T) {
		f, id := setup(t, "c1", func(f *ladderCloseFixture, id string) {
			store := f.hub.inbox.store
			if _, err := store.db.ExecContext(t.Context(), store.q(`UPDATE spawn_operations SET status='claimed', claimed_ms=777, deadline_ms=888 WHERE request_id=?`), id); err != nil {
				t.Fatal(err)
			}
		})
		f.hub.expireStagedLadderSteps(t.Context())
		status, claimedMS, deadlineMS, found := rawStage(t, f, id)
		if !found || status != "claimed" || claimedMS != 777 || deadlineMS != 888 {
			t.Fatalf("a row the placement loop claimed must stay as it is: status=%q claimed=%d deadline=%d found=%v", status, claimedMS, deadlineMS, found)
		}
	})
	t.Run("a withdrawn row is not accepted", func(t *testing.T) {
		f, id := setup(t, "c2", func(f *ladderCloseFixture, id string) {
			store := f.hub.inbox.store
			if _, err := store.db.ExecContext(t.Context(), store.q(`DELETE FROM spawn_operations WHERE request_id=?`), id); err != nil {
				t.Fatal(err)
			}
		})
		result, _ := f.escalate(t, &placedAnywhere)
		if result.Code != "pending" || result.Reason != "the staged step changed; retry" || result.Job != "" {
			t.Fatalf("a withdrawn stage is a retry, never an acceptance: %+v", result)
		}
		if len(f.rebindArgs) != 0 {
			t.Fatalf("nothing is rebound to a withdrawn stage: %v", f.rebindArgs)
		}
		if _, _, _, found := rawStage(t, f, id); found {
			t.Fatal("the withdrawn row must not come back")
		}
	})
}

// Unknown inventory alone never ends an owed step and never restages it: a
// request-fenced stage inside its window waits for an inventory that can say
// whether the author is still there. Nothing is sent to the owner.
func TestLadderOwedRequestFenceWithUnknownInventoryRetainsTheStage(t *testing.T) {
	f, _, row := owedFixture(t, "pw-task-7982-unk-inv")
	n := f.useRealNode(t)
	first, _ := fleet.NewRequestID()
	id := f.stageScopedStage(t, n, row, first, 0).RequestID
	f.update(func() { f.panesUnknown = true })
	f.take()
	for range 2 {
		result, _ := f.escalate(t, nil)
		if result.Code != "pending" || result.Reason != pendingPaneUnknown {
			t.Fatalf("an unreadable inventory keeps the step waiting: %+v", result)
		}
		stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
		if err != nil || stage.Status != "staged" || stagedLadderClose(stage) == nil || stagedLadderClose(stage).RequestID != id {
			t.Fatalf("the bound stage stays: %+v err=%v", stage, err)
		}
		if got, found := f.owed(t); !found || got != row {
			t.Fatalf("the owed row is untouched: %+v found=%v want %+v", got, found, row)
		}
		if got := outcomeOf(t, f); got.role != f.job+"-l1" || len(got.events) != 0 {
			t.Fatalf("the role stays with the stage and the owner hears nothing: %v", got)
		}
	}
	if n.paneCloses() != 0 {
		t.Fatalf("a fence never closes: %d", n.paneCloses())
	}
}

// A restage keeps the owed row it found: its prompt marker is not reset, so the
// owner is not asked twice for one step.
func TestBoundSettlementRestageKeepsTheOwedRowIdentity(t *testing.T) {
	f, _, row, _ := committedOwedStage(t, "pw-task-7982-restage")
	store := f.hub.inbox.store
	if _, err := store.db.ExecContext(t.Context(), store.q(`UPDATE ladder_deferred_steps SET prompt_ms=? WHERE task_id=? AND pr=?`), row.FirstMS+5, row.TaskID, row.PR); err != nil {
		t.Fatal(err)
	}
	before, _ := f.owed(t)
	f.fenceAnswer = nodeLadderRefused
	f.extraReplyOverride(t, func(op string) map[string]any {
		if op == nodeCommandLadderFence {
			return map[string]any{"result": nodeLadderCloseResult{State: nodeLadderRefused, Reason: nodePaneChanged}}
		}
		return nil
	})
	result, err := f.hub.escalateAuthor(t.Context(), f.request())
	if err != nil || result.Code != deferredCode {
		t.Fatalf("a recoverable refusal keeps the step owed: %+v err=%v", result, err)
	}
	after, found := f.owed(t)
	if !found || after.State != ladderDeferralWaiting || after.FirstMS != before.FirstMS || after.PromptMS != before.PromptMS || after.PromptMS == 0 {
		t.Fatalf("the restage must keep the row's identity and prompt marker: %+v want %+v", after, before)
	}
}

// The owed cutoff is sampled inside the release transaction. A window that
// closes between the facts and the write ends the step: the deferral is not
// written, the facts are read again and the one final notice is filed.
func TestBoundSettlementCutoffCrossedInsideTheReleaseTransactionEndsTheStep(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset time.Duration
	}{{"at the cutoff", 0}, {"after the cutoff", time.Millisecond}} {
		t.Run(tc.name, func(t *testing.T) {
			f, clock, row, id := committedOwedStage(t, fmt.Sprintf("pw-task-7982-txc%d", int(tc.offset)))
			f.fenceAnswer = nodeLadderRefused
			f.extraReplyOverride(t, func(op string) map[string]any {
				if op == nodeCommandLadderFence {
					return map[string]any{"result": nodeLadderCloseResult{State: nodeLadderRefused, Reason: nodePaneChanged}}
				}
				return nil
			})
			var crossed sync.Once
			f.hub.ladderInCommit = func() error {
				crossed.Do(func() { clock.Advance(row.deadline().Add(tc.offset).Sub(clock.Now())) })
				return nil
			}
			result, err := f.hub.escalateAuthor(t.Context(), f.request())
			if err != nil || result.Code != "pane_not_closed" {
				t.Fatalf("a window that closed inside the transaction ends the step: %+v err=%v", result, err)
			}
			if _, err := f.hub.inbox.store.spawnTask(t.Context(), id); err == nil {
				t.Fatal("the stage must be released")
			}
			got, found := f.owed(t)
			if !found || got.State == ladderDeferralWaiting || got.FinalCode != "pane_not_closed" {
				t.Fatalf("no deferral is written past the cutoff: %+v found=%v", got, found)
			}
			if out := outcomeOf(t, f); out.role != f.job || !slices.Equal(out.events, []string{"preflight:pane_not_closed"}) {
				t.Fatalf("one final notice and the author's role back: %v", out)
			}
		})
	}
}

// A role goes back to the holder only on fresh proof at the write: hk still
// shows it live and the hub has not seen it complete. The decision may have
// been made on facts that were true a moment before.
func TestBoundSettlementRestoresTheRoleOnlyOnFreshLiveProof(t *testing.T) {
	cases := []struct {
		name   string
		change func(f *ladderCloseFixture)
		role   string
	}{
		{"nothing changed", nil, "*holder"},
		{"hk no longer shows the holder live", func(f *ladderCloseFixture) { f.endHolder("quota_stop pool=claude") }, ""},
		{"the hub saw the holder complete", func(f *ladderCloseFixture) {
			f.hub.mu.Lock()
			f.hub.jobs[f.job].Completed = true
			f.hub.mu.Unlock()
		}, ""},
	}
	for i, tc := range cases {
		for j, caller := range boundCallers[:2] {
			t.Run(tc.name+"/"+caller.name, func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-rest%d%d", i, j), true)
				f.stageBoundLiveSuccessor(t)
				f.fenceAnswer = nodeLadderFenced
				f.explicitRebind = true
				// The change lands during the first pane read after the verdict:
				// after the facts, before the write.
				armed, fired := false, false
				f.hub.ladderAfterVerdict = func() { armed = true }
				inner := f.extraReply
				f.extraReply = func(op string, command map[string]json.RawMessage) map[string]any {
					if op == "agents.list" && armed && !fired && tc.change != nil {
						fired = true
						tc.change(f)
					}
					return inner(op, command)
				}
				f.lateClock()
				f.take()
				caller.run(t, f, false)
				if tc.change != nil && !fired {
					t.Fatal("the change never landed between the facts and the write")
				}
				want := tc.role
				if want == "*holder" {
					want = f.job
				}
				if got := outcomeOf(t, f); got.stage != "released" || got.role != want {
					t.Fatalf("the role must follow the proof at the write: got %v want role %q", got, want)
				}
			})
		}
	}
}

// A stage is expired strictly after its deadline: at the deadline itself a
// fence with the author present is an ordinary refusal, and one millisecond
// later it is staged_expired.
func TestBoundSettlementStageExpiresStrictlyAfterItsDeadline(t *testing.T) {
	callers := []boundCaller{boundCallers[0], boundCallers[2]}
	for i, tc := range []struct {
		name   string
		offset time.Duration
		event  string
	}{{"at the deadline", 0, "preflight:pane_not_closed"}, {"one millisecond after", time.Millisecond, "preflight:staged_expired"}} {
		for j, caller := range callers {
			t.Run(tc.name+"/"+caller.name, func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-dl%d%d", i, j), true)
				f.stageBoundLiveSuccessor(t)
				stage, err := f.hub.inbox.store.latestSpawnForJob(t.Context(), f.job+"-l1")
				if err != nil {
					t.Fatal(err)
				}
				f.fenceAnswer = nodeLadderFenced
				at := stage.Deadline.Add(tc.offset)
				f.hub.now = func() time.Time { return at }
				f.take()
				caller.run(t, f, false)
				if got := outcomeOf(t, f); got.stage != "released" || !slices.Equal(got.events, []string{tc.event}) {
					t.Fatalf("want one %s, got %v", tc.event, got)
				}
			})
		}
	}
}

// A recoverable refusal replayed for a step with no owed row is kept owed only
// by a caller that can name the step's selection (the handler holds the CLI's
// full request). The expiry sweep and the stage resume hold only the step's
// identity: a row made from it could not be replayed by the owed sweep, which
// would end the step with a misleading code. They end the step as the sweep
// always did, once, with the author's role back and no owed row.
func TestBoundSettlementRecoverableRefusalCreatesNoRowFromASparseRequest(t *testing.T) {
	for i, reason := range []string{nodePaneQuestionOpen, nodePaneChanged} {
		for j, caller := range boundCallers {
			t.Run(reason+"/"+caller.name, func(t *testing.T) {
				f := newLadderCloseFixture(t, fmt.Sprintf("pw-task-7982-rr%d%d", i, j), true)
				f.stageBoundLiveSuccessor(t)
				f.fenceAnswer = nodeLadderRefused
				f.extraReplyOverride(t, func(op string) map[string]any {
					if op == nodeCommandLadderFence {
						return map[string]any{"result": nodeLadderCloseResult{State: nodeLadderRefused, Reason: reason}}
					}
					return nil
				})
				f.lateClock()
				f.take()
				caller.run(t, f, false)
				row, found := f.owed(t)
				got := outcomeOf(t, f)
				if got.stage != "released" || got.role != f.job {
					t.Fatalf("the stage is released and the author keeps its role: %v", got)
				}
				if caller.name == "handler retry" {
					req := row.Request
					if !found || row.State != ladderDeferralWaiting || req.Profile == "" || req.Step == "" || req.FromProfile == "" || len(got.events) != 0 {
						t.Fatalf("the handler keeps the step owed with the request it was given: found=%v row=%+v events=%v", found, row, got.events)
					}
					return
				}
				if found {
					t.Fatalf("a caller that holds only the step's identity must not create an owed row: %+v", row.Request)
				}
				if !slices.Equal(got.events, []string{"preflight:pane_not_closed"}) {
					t.Fatalf("the step ends once as a refusal: %v", got)
				}
				f.hub.resumeDeferredLadderSteps(t.Context())
				if again := outcomeOf(t, f); !slices.Equal(again.events, got.events) {
					t.Fatalf("the owed sweep has nothing to replay: %v", again)
				}
			})
		}
	}
}
