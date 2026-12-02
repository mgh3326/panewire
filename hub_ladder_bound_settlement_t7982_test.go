package panewire

import (
	"fmt"
	"testing"
)

// The bound-settlement decision (hk 7982, docs/escalate-author.md §Bound
// settlement; consult-7934-ss "Contract / PR B" items 1 and 2).
//
// The product below enumerates every combination of the facts the decision
// reads and checks PROPERTIES of the result. No test here restates the
// decision's own branches: a switch copied into the test would repeat the
// same mistake as the switch under test. Each property names a rule of the
// contract and holds over every tuple it applies to.

type boundTuple struct {
	f boundFacts
	d boundDecision
}

func (t boundTuple) String() string {
	return fmt.Sprintf("verdict=%d holder=%d task=%d pane=%d owed=%d stage=%d fresh=%v -> %+v",
		t.f.Verdict, t.f.Holder, t.f.Task, t.f.Pane, t.f.Owed, t.f.Stage, t.f.Fresh, t.d)
}

// forEveryBoundTuple runs the decision over the whole product: the verdict
// kinds, the holder kinds, the task kinds, the pane kinds, the owed window
// (none, open, equality, past), the stage deadline (before, at, after),
// whether the verdict is this invocation's own reply and whether the caller
// carries only the step's identity (a sparse request).
func forEveryBoundTuple(visit func(boundTuple)) int {
	verdicts := []boundVerdictKind{verdictUnresolved, verdictClosed, verdictGone, verdictRefusedRecoverable, verdictRefusedFinal, verdictFencedRequest, verdictFencedKey}
	holders := []holderKind{holderUnreadable, holderLive, holderCompleted, holderEndedExact, holderEndedOther}
	tasks := []taskKind{taskUnreadable, taskCurrent, taskMoved, taskClosed}
	panes := []paneKind{paneNotRead, panePresent, paneAbsent, paneUnknown}
	owed := []owedKind{owedNone, owedOpen, owedEquality, owedPast}
	stages := []stageClock{stageBefore, stageAt, stageAfter}
	count := 0
	for _, v := range verdicts {
		for _, h := range holders {
			for _, task := range tasks {
				for _, p := range panes {
					for _, o := range owed {
						for _, s := range stages {
							for _, fresh := range []bool{false, true} {
								for _, sparse := range []bool{false, true} {
									f := boundFacts{Verdict: v, Holder: h, Task: task, Pane: p, Owed: o, Stage: s, Fresh: fresh, Sparse: sparse,
										TaskCode: "job_mismatch", TaskReason: "the task moved", OwedReason: "busy"}
									switch v {
									case verdictRefusedRecoverable:
										f.VerdictReason = nodePaneQuestionOpen
									case verdictRefusedFinal:
										f.VerdictReason = "close_failed"
									}
									visit(boundTuple{f: f, d: decideBoundSettlement(f)})
									count++
								}
							}
						}
					}
				}
			}
		}
	}
	return count
}

func (t boundTuple) retained() bool  { return t.d.Action == boundRetain }
func (t boundTuple) activates() bool { return t.d.Action == boundActivate }
func (t boundTuple) marks() bool     { return t.d.Action == boundMarkLost }
func (t boundTuple) releases() bool  { return t.d.Action == boundRelease }
func (t boundTuple) settledClose() bool {
	return t.f.Verdict == verdictClosed || t.f.Verdict == verdictGone
}
func (t boundTuple) nothingClosed() bool {
	switch t.f.Verdict {
	case verdictRefusedRecoverable, verdictRefusedFinal, verdictFencedRequest, verdictFencedKey:
		return true
	}
	return false
}
func (t boundTuple) taskSuperseded() bool {
	return t.f.Task == taskMoved || t.f.Task == taskClosed
}
func (t boundTuple) factsReadable() bool {
	return t.f.Holder != holderUnreadable && t.f.Task != taskUnreadable
}

// Every tuple has exactly one well-formed result, and the result is a function
// of the facts alone (a caller cannot change it by being a different caller).
func TestLadderBoundDecisionEveryTupleHasOneWellFormedResult(t *testing.T) {
	seen := map[boundAction]int{}
	events := map[boundEvent]int{}
	n := forEveryBoundTuple(func(tu boundTuple) {
		if again := decideBoundSettlement(tu.f); again != tu.d {
			t.Fatalf("the decision is not a pure function of its facts: %v vs %+v", tu, again)
		}
		seen[tu.d.Action]++
		events[tu.d.Event]++
		d := tu.d
		switch d.Action {
		case boundRetain:
			if d.Role != roleFree || d.Owed != owedLeave || d.Code != "" || d.Reason == "" {
				t.Fatalf("a retained stage changes nothing and says why: %v", tu)
			}
			if d.Event != eventNone && d.Event != eventUnresolved {
				t.Fatalf("a retained stage files only the unresolved decision: %v", tu)
			}
		case boundMarkLost, boundActivate:
			if d.Role != roleFree || d.Owed != owedLeave || d.Event != eventNone || d.Code != "" {
				t.Fatalf("mark and activate carry no disposition: %v", tu)
			}
		case boundNeedPane:
			if tu.f.Pane != paneNotRead {
				t.Fatalf("asked for a pane it already has: %v", tu)
			}
			if d.Event != eventNone || d.Owed != owedLeave {
				t.Fatalf("asking for the pane changes nothing: %v", tu)
			}
		case boundRelease:
			switch d.Event {
			case eventRefusal:
				if d.Code == "" || d.Reason == "" || d.Owed != owedEnd {
					t.Fatalf("a refusal names its code and ends the owed step: %v", tu)
				}
			case eventParentEnded:
				if d.Role != roleFree || d.Owed != owedDrop || d.Code != "" {
					t.Fatalf("an ended author gets no role back and leaves no owed row: %v", tu)
				}
			case eventNone:
				if d.Owed != owedDefer || d.Reason == "" {
					t.Fatalf("a silent release is a deferral with its reason: %v", tu)
				}
			default:
				t.Fatalf("a release files no unresolved decision: %v", tu)
			}
		default:
			t.Fatalf("unknown action: %v", tu)
		}
		if d.Owed != owedLeave && d.Action != boundRelease {
			t.Fatalf("only a release moves the owed row: %v", tu)
		}
		if d.Code == deferredExpiredCode {
			t.Fatalf("a committed row never returns %s: %v", deferredExpiredCode, tu)
		}
	})
	if want := 7 * 5 * 4 * 4 * 4 * 3 * 2 * 2; n != want {
		t.Fatalf("enumerated %d tuples, want %d", n, want)
	}
	for _, action := range []boundAction{boundRetain, boundMarkLost, boundActivate, boundRelease, boundNeedPane} {
		if seen[action] == 0 {
			t.Fatalf("no tuple reaches action %d: the product no longer covers it", action)
		}
	}
	for _, event := range []boundEvent{eventNone, eventUnresolved, eventParentEnded, eventRefusal} {
		if events[event] == 0 {
			t.Fatalf("no tuple files event %d", event)
		}
	}
}

// Unresolved close evidence retains the stage with the one decision event,
// whatever else is true; a fact the decision needs and cannot read retains it
// silently.
func TestLadderBoundDecisionRetentionProperties(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		if tu.f.Verdict == verdictUnresolved {
			if !tu.retained() || tu.d.Event != eventUnresolved {
				t.Fatalf("unresolved evidence must retain with its decision: %v", tu)
			}
			return
		}
		if !tu.factsReadable() && !(tu.retained() && tu.d.Event == eventNone) {
			t.Fatalf("an unreadable holder or task must retain silently: %v", tu)
		}
		if tu.retained() && tu.d.Event == eventUnresolved && tu.f.Verdict != verdictUnresolved {
			// The one other retention that asks the owner: a recorded close of a
			// completed author whose inventory cannot be read.
			if !(tu.f.Verdict == verdictClosed && tu.f.Holder == holderCompleted && tu.f.Pane == paneUnknown && !tu.f.Fresh) {
				t.Fatalf("an unresolved decision for settled evidence: %v", tu)
			}
		}
	})
}

// Activation needs a current task and positive history, and nothing else
// activates; a live holder is marked lost first.
func TestLadderBoundDecisionActivationProperties(t *testing.T) {
	activations := 0
	forEveryBoundTuple(func(tu boundTuple) {
		if tu.activates() {
			activations++
			switch {
			case tu.f.Task != taskCurrent:
				t.Fatalf("activation needs a current task: %v", tu)
			case !tu.settledClose():
				t.Fatalf("a refusal, a fence or an unresolved close never activates: %v", tu)
			case tu.f.Holder == holderLive || tu.f.Holder == holderEndedOther || tu.f.Holder == holderUnreadable:
				t.Fatalf("a live, independently ended or unreadable holder never activates: %v", tu)
			case tu.f.Verdict == verdictGone && tu.f.Holder != holderEndedExact:
				t.Fatalf("gone activates only after this step's own end: %v", tu)
			case tu.f.Verdict == verdictClosed && tu.f.Holder == holderCompleted && !tu.f.Fresh && tu.f.Pane != paneAbsent:
				t.Fatalf("a recorded close of a completed author activates only with its pane gone: %v", tu)
			}
		}
		if tu.marks() {
			if tu.f.Holder != holderLive || tu.f.Task != taskCurrent || !tu.settledClose() {
				t.Fatalf("mark lost needs a live holder, a current task and a positive close: %v", tu)
			}
		}
		// The positive cases the properties above allow are actually reached.
		if tu.f.Task == taskCurrent && tu.f.Holder == holderEndedExact && tu.settledClose() && !tu.activates() {
			t.Fatalf("a matching end of a positive close resumes the handoff: %v", tu)
		}
		if tu.f.Task == taskCurrent && tu.f.Holder == holderLive && tu.settledClose() && !tu.marks() {
			t.Fatalf("a live holder of a positive close is marked lost first: %v", tu)
		}
		if tu.f.Verdict == verdictGone && tu.f.Holder == holderCompleted && tu.f.Task == taskCurrent {
			if !tu.releases() || tu.d.Event != eventParentEnded {
				t.Fatalf("completed plus gone ends the step: %v", tu)
			}
		}
	})
	if activations == 0 {
		t.Fatal("no tuple activates")
	}
}

// An independent end (lost for another reason, or escalated) and a superseded
// task never activate, never mark and never place; a superseded task wins
// over every verdict.
func TestLadderBoundDecisionSupersessionAndIndependentEnd(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		if tu.f.Verdict == verdictUnresolved || !tu.factsReadable() {
			return
		}
		if tu.taskSuperseded() {
			if !tu.releases() || tu.d.Event != eventRefusal || tu.d.Code != tu.f.TaskCode || tu.d.Owed != owedEnd {
				t.Fatalf("a superseded task ends the step with the task's refusal: %v", tu)
			}
			return
		}
		if tu.f.Holder == holderEndedOther {
			if !tu.releases() || tu.d.Event != eventParentEnded || tu.d.Role != roleFree {
				t.Fatalf("an independent end releases with parent_ended and no role: %v", tu)
			}
		}
	})
}

// A K fence is final; a request fence permits another attempt only inside the
// original owed window. Equality is elapsed for the owed cutoff and not
// expired for the stage.
func TestLadderBoundDecisionFenceAndTimeProperties(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		// A caller that holds only the step's identity cannot make a row the
		// owed sweep could replay: with no row yet, it never creates one.
		if tu.f.Sparse && tu.f.Owed == owedNone && tu.d.Owed == owedDefer {
			t.Fatalf("a sparse request must not create an owed row: %v", tu)
		}
		if tu.d.Owed == owedDefer {
			if tu.f.Verdict != verdictRefusedRecoverable && tu.f.Verdict != verdictFencedRequest {
				t.Fatalf("only a recoverable refusal or a request fence keeps the step owed: %v", tu)
			}
			if tu.f.Owed.elapsed() {
				t.Fatalf("an elapsed window (equality included) never keeps the step owed: %v", tu)
			}
			if tu.f.Holder == holderEndedOther || tu.f.Holder == holderEndedExact {
				t.Fatalf("an ended author's step is not kept owed: %v", tu)
			}
		}
		if tu.f.Verdict == verdictFencedKey && tu.d.Owed == owedDefer {
			t.Fatalf("a K fence is final for that K: %v", tu)
		}
		if tu.f.Verdict == verdictFencedRequest && tu.f.Owed == owedOpen && tu.releases() && tu.factsReadable() &&
			!tu.taskSuperseded() && tu.f.Holder != holderEndedOther && tu.f.Holder != holderEndedExact &&
			tu.f.Pane != paneNotRead && !(tu.f.Pane == paneAbsent) && tu.d.Owed != owedDefer {
			t.Fatalf("a proved request fence inside the open window restages: %v", tu)
		}
		if tu.d.Code == deferReasonStageExpired || tu.d.Code == "staged_expired" {
			if tu.f.Stage != stageAfter {
				t.Fatalf("a stage is expired only strictly after its deadline: %v", tu)
			}
			if tu.f.Pane != panePresent {
				t.Fatalf("staged_expired needs the author seen present: %v", tu)
			}
		}
		if tu.d.Owed == owedDefer && tu.d.Reason == deferReasonStageExpired && tu.f.Stage != stageAfter {
			t.Fatalf("stage_expired is a deferral only after the deadline: %v", tu)
		}
	})
}

// A fence is read with the pane: confirmed absence of a completed author ends
// the step, and replacing it with an unreadable inventory never does.
func TestLadderBoundDecisionPaneProperties(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		if tu.d.Event == eventParentEnded && tu.nothingClosed() && tu.f.Holder != holderEndedOther && tu.f.Task == taskCurrent {
			// A refusal or a fence ends the author only on the inventory's
			// word that its pane is gone; a gone verdict is its own proof.
			if tu.f.Pane != paneAbsent {
				t.Fatalf("unknown inventory never proves the author ended: %v", tu)
			}
		}
		fenced := tu.f.Verdict == verdictFencedRequest || tu.f.Verdict == verdictFencedKey
		if fenced && tu.f.Holder == holderCompleted && tu.f.Task == taskCurrent && tu.f.Pane == paneAbsent {
			if !tu.releases() || tu.d.Event != eventParentEnded {
				t.Fatalf("a completed author whose pane is gone ended on its own: %v", tu)
			}
		}
		if fenced && tu.f.Holder == holderLive && tu.f.Task == taskCurrent && tu.f.Pane == paneAbsent {
			if !tu.retained() || tu.d.Event != eventNone {
				t.Fatalf("a live author's missing pane waits for its end, silently: %v", tu)
			}
		}
		if fenced && tu.f.Holder != holderEndedExact && tu.f.Holder != holderEndedOther && tu.factsReadable() &&
			!tu.taskSuperseded() && tu.f.Pane == paneNotRead && tu.d.Action != boundNeedPane {
			t.Fatalf("a fence over a present author must read the pane first: %v", tu)
		}
		// With a current eligible holder and no independent refusal, unknown
		// inventory alone neither ends nor restages an owed step: a request
		// fence inside the open window waits, silently, for a readable inventory.
		if tu.f.Verdict == verdictFencedRequest && tu.f.Owed == owedOpen && tu.f.Task == taskCurrent &&
			(tu.f.Holder == holderLive || tu.f.Holder == holderCompleted) && tu.f.Pane == paneUnknown {
			if !tu.retained() || tu.d.Event != eventNone || tu.d.Owed != owedLeave {
				t.Fatalf("unknown inventory alone must retain an owed step silently: %v", tu)
			}
		}
		// Unknown inventory with a conclusive fence settles once as
		// pane_not_closed: it neither retains forever nor reports an end.
		if tu.f.Verdict == verdictFencedKey && tu.f.Holder == holderCompleted && tu.f.Task == taskCurrent &&
			tu.f.Pane == paneUnknown && tu.f.Owed == owedNone {
			if !tu.releases() || tu.d.Code != "pane_not_closed" || tu.d.Event != eventRefusal {
				t.Fatalf("an unreadable inventory settles a proven K fence once: %v", tu)
			}
		}
	})
}

// A release gives the role back only to a live holder; every other holder
// keeps whatever the hub already did with it.
func TestLadderBoundDecisionRoleDisposition(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		if tu.d.Role == roleRestore && tu.f.Holder != holderLive {
			t.Fatalf("only a live holder gets its role back: %v", tu)
		}
		if tu.releases() && tu.f.Holder == holderLive && tu.d.Event != eventParentEnded && tu.d.Role != roleRestore {
			t.Fatalf("a release that leaves a live author in place returns its role: %v", tu)
		}
	})
}

// The wire answer is typed once, by the binding's mode: a marker binding and
// an unscoped request fence are never settled, and a fence's scope comes from
// the answer's replay bit and a fresh-ID probe, never from the answer's text.
func TestLadderBoundVerdictClassificationProduct(t *testing.T) {
	states := []string{nodeLadderClosing, nodeLadderUnknown, nodeLadderClosed, nodeLadderGone, nodeLadderRefused, nodeLadderFenced, "something-else"}
	modes := []bindingMode{bindingNone, bindingMarker, bindingKey, bindingRequest}
	scopes := []fenceScope{"", fenceScopeRequest, fenceScopeKey, fenceScopeUnproven}
	reasons := []string{"", nodePaneQuestionOpen, "pane_busy"}
	settled := func(k boundVerdictKind) bool { return k != verdictUnresolved }
	for _, answered := range []bool{false, true} {
		for _, state := range states {
			for _, mode := range modes {
				for _, scope := range scopes {
					for _, reason := range reasons {
						v := ladderVerdict{state: state, reason: reason, answered: answered}
						got := classifyBoundVerdict(v, mode, scope)
						label := fmt.Sprintf("answered=%v state=%s mode=%d scope=%q reason=%q -> kind %d", answered, state, mode, scope, reason, got.kind)
						if (!answered || mode == bindingMarker) && settled(got.kind) {
							t.Fatalf("no answer, and a marker binding, settle nothing: %s", label)
						}
						if state == nodeLadderClosing || state == nodeLadderUnknown || state == "something-else" {
							if settled(got.kind) {
								t.Fatalf("an unfinished or unknown record settles nothing: %s", label)
							}
						}
						if answered && mode != bindingMarker {
							if (state == nodeLadderClosed) != (got.kind == verdictClosed) {
								t.Fatalf("closed is closed under every settled mode: %s", label)
							}
							if (state == nodeLadderGone) != (got.kind == verdictGone) {
								t.Fatalf("gone is gone under every settled mode: %s", label)
							}
						}
						if got.kind == verdictFencedRequest && (mode != bindingRequest || scope != fenceScopeRequest) {
							t.Fatalf("a request fence is proved only by a scoped binding and a fresh tombstone: %s", label)
						}
						if got.kind == verdictFencedKey && state != nodeLadderFenced {
							t.Fatalf("only a fence is a fence: %s", label)
						}
						if answered && state == nodeLadderFenced && mode == bindingKey && got.kind != verdictFencedKey {
							t.Fatalf("a base binding's fence is K-wide: %s", label)
						}
						if answered && state == nodeLadderFenced && mode == bindingRequest && scope == fenceScopeUnproven && settled(got.kind) {
							t.Fatalf("an unreadable probe supplies no scope proof: %s", label)
						}
						if got.kind == verdictRefusedRecoverable && state != nodeLadderRefused {
							t.Fatalf("only a refusal is recoverable: %s", label)
						}
					}
				}
			}
		}
	}
}

// Re-run the entire fact product with a requester withdrawal. It must
// preserve the close interlock while the verdict is unresolved, and must
// never activate or re-owe a settled step.
func TestLadderBoundDecisionWithdrawalProduct(t *testing.T) {
	forEveryBoundTuple(func(tu boundTuple) {
		tu.f.Withdrawn = true
		tu.d = decideBoundSettlement(tu.f)
		if tu.f.Verdict == verdictUnresolved || tu.f.Holder == holderUnreadable {
			if !tu.retained() || tu.d.Owed != owedLeave {
				t.Fatalf("withdrawal must retain while the verdict or holder is unresolved: %v", tu)
			}
			return
		}
		if tu.settledClose() && tu.f.Holder == holderLive {
			if !tu.marks() {
				t.Fatalf("withdrawal must settle the live holder's recorded end: %v", tu)
			}
			return
		}
		if !tu.releases() || tu.d.Owed != owedWithdraw || tu.d.Event != eventNone {
			t.Fatalf("withdrawal must release and drop the owed step without another notice: %v", tu)
		}
		if (tu.settledClose() || tu.f.Holder != holderLive) && tu.d.Role != roleFree {
			t.Fatalf("withdrawal must free the role after a close or holder end: %v", tu)
		}
	})
}
