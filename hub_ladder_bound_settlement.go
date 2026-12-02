package panewire

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Bound settlement (hk 7982; docs/escalate-author.md §Bound settlement).
//
// A stage whose close binding is committed is settled by one function,
// settleBoundStage, whichever caller reaches it: the handler's fresh reply and
// its retries, an automatic cancellation, the expiry sweep and the bound resume
// of an expired stage. The callers differ only in what they already know (the
// reply of the close they just sent); every fact the decision needs is read
// the same way for all of them, in one order:
//
//	the verdict (the reply, or the binding's nonacting fence), then
//	the holder's hk state and end reason, then the task's binding, then the
//	owed row and the clocks, then the pane when a fence leaves it open.
//
// decideBoundSettlement is a pure function of those facts. Its result names the
// stage's disposition (retain, mark the holder lost, activate, release), the
// holder's role, the owed row's disposition and the one logical event. The
// release, the role, the owed or notice row and the cutoff sample commit in one
// transaction; the event is relayed after the commit.

// bindingMode is how a stage's close binding recovers.
type bindingMode int

const (
	// bindingNone: the stage has no binding (never settled here).
	bindingNone bindingMode = iota
	// bindingMarker: the legacy pane.close marker protocol; nothing on this
	// hub closed it, so it stays ambiguous.
	bindingMarker
	// bindingKey: a base binding, recovered through the K-wide fence.
	bindingKey
	// bindingRequest: a scoped binding, recovered through the request fence.
	bindingRequest
)

// fenceScope is what a fenced answer proved.
type fenceScope string

const (
	// fenceScopeRequest: a fresh request tombstone, so the K had no verdict.
	fenceScopeRequest fenceScope = "request"
	// fenceScopeKey: a K tombstone: the K is final.
	fenceScopeKey fenceScope = "key"
	// fenceScopeUnproven: the probe was unreadable.
	fenceScopeUnproven fenceScope = "unproven"
)

// boundVerdictKind is what the node's record says about the stage's close.
type boundVerdictKind int

const (
	// verdictUnresolved: no readable answer, closing, unknown, a marker
	// binding, or a fence whose scope is unproven. A close may have run.
	verdictUnresolved boundVerdictKind = iota
	verdictClosed
	verdictGone
	// verdictRefusedRecoverable: a question or a changed pane (hk 7483).
	verdictRefusedRecoverable
	verdictRefusedFinal
	// verdictFencedRequest: this request cannot act and the K has no verdict.
	verdictFencedRequest
	// verdictFencedKey: the K is final.
	verdictFencedKey
)

// boundVerdict is the node's answer to a bound stage, typed.
type boundVerdict struct {
	ladderVerdict
	kind boundVerdictKind
}

// classifyBoundVerdict types a node answer under the binding's mode. A fence
// proves K scope for a base binding; for a scoped binding the caller supplies
// the scope it proved.
func classifyBoundVerdict(v ladderVerdict, mode bindingMode, scope fenceScope) boundVerdict {
	kind := verdictUnresolved
	switch {
	case !v.answered || mode == bindingMarker:
	case v.state == nodeLadderClosed:
		kind = verdictClosed
	case v.state == nodeLadderGone:
		kind = verdictGone
	case v.state == nodeLadderRefused:
		kind = verdictRefusedFinal
		if _, ok := deferReasonForClose(v); ok {
			kind = verdictRefusedRecoverable
		}
	case v.state == nodeLadderFenced && (mode == bindingKey || mode == bindingNone):
		kind = verdictFencedKey
	case v.state == nodeLadderFenced && mode == bindingRequest:
		switch scope {
		case fenceScopeRequest:
			kind = verdictFencedRequest
		case fenceScopeKey:
			kind = verdictFencedKey
		}
	}
	return boundVerdict{ladderVerdict: v, kind: kind}
}

// holderKind is the predecessor as hk shows it after the verdict.
type holderKind int

const (
	// holderUnreadable: the record could not be read, or is in no state a
	// settlement can act on.
	holderUnreadable holderKind = iota
	holderLive
	holderCompleted
	// holderEndedExact: lost with this step's own end reason.
	holderEndedExact
	// holderEndedOther: lost for another reason, or escalated.
	holderEndedOther
)

// taskKind is the task's live binding.
type taskKind int

const (
	taskUnreadable taskKind = iota
	taskCurrent
	// taskMoved: another job holds the task.
	taskMoved
	taskClosed
)

// paneKind is a fresh inventory read of the predecessor's pane.
type paneKind int

const (
	// paneNotRead: the decision has not asked for it.
	paneNotRead paneKind = iota
	panePresent
	paneAbsent
	paneUnknown
)

// owedKind is the owed window against the step's original cutoff.
type owedKind int

const (
	owedNone owedKind = iota
	owedOpen
	// owedEquality: the clock is exactly at the cutoff, which is elapsed.
	owedEquality
	owedPast
)

func (o owedKind) elapsed() bool { return o == owedEquality || o == owedPast }

// stageClock is the clock against the stage's own deadline. Only strictly
// after it is expired.
type stageClock int

const (
	stageBefore stageClock = iota
	stageAt
	stageAfter
)

// namesItsSelection reports whether the request carries what the owed sweep
// replays a step with: the rung it moves to and the rung it moves from. The
// handler holds the CLI's full request; the expiry sweep and the stage resume
// hold only the step's identity.
func (r hubEscalateAuthorRequest) namesItsSelection() bool {
	return r.Profile != "" && r.Step != "" && r.FromProfile != ""
}

// boundFacts is everything one settlement decision depends on.
type boundFacts struct {
	Verdict boundVerdictKind
	// Fresh is set when the verdict is the reply to this invocation's own
	// acting close, which proves the pane closed without the inventory.
	Fresh bool
	// VerdictReason is the node's refusal reason, for the refusal text.
	VerdictReason string
	Holder        holderKind
	Task          taskKind
	// TaskCode and TaskReason are escalateAuthorTaskStop's answer when the task
	// is superseded.
	TaskCode, TaskReason string
	Pane                 paneKind
	Owed                 owedKind
	// OwedReason is the owed row's current deferral reason.
	OwedReason string
	Stage      stageClock
	// Sparse is set when the caller holds only the step's identity (the expiry
	// sweep and the stage resume), not the request that names its selection.
	// A deferral made from it could not be replayed, so with no owed row yet
	// such a caller never creates one.
	Sparse    bool
	Withdrawn bool
}

// boundAction is the stage's disposition.
type boundAction int

const (
	// boundRetain keeps the stage, its role and its owed row untouched.
	boundRetain boundAction = iota
	// boundMarkLost writes this step's end on the live holder; the facts are
	// read again afterwards.
	boundMarkLost
	// boundActivate accepts the stage, after the task is read once more.
	boundActivate
	// boundRelease releases the stage.
	boundRelease
	// boundNeedPane asks for the pane inventory the decision turns on.
	boundNeedPane
)

// boundRole is the holder's role after a release.
type boundRole int

const (
	roleFree boundRole = iota
	// roleRestore returns the role to the holder only while hk still shows it
	// live and the hub has not seen it complete, checked at the write.
	roleRestore
)

// owedAction is the owed row's disposition.
type owedAction int

const (
	// owedLeave keeps the row as it is (or there is none).
	owedLeave owedAction = iota
	// owedDefer keeps the step owed with a reason, creating the row if there is
	// none. The original window and cutoff stay.
	owedDefer
	// owedEnd ends the step unlanded with the decision's code: the row becomes
	// a notice row in the release transaction, or, with no row, the refusal is
	// filed directly.
	owedEnd
	// owedDrop deletes the row: the author ended and the step has no successor.
	owedDrop
	// owedWithdraw drops the exact owed row. Its notice is already in the outbox.
	owedWithdraw
)

// boundEvent is the one logical lane event a settlement owes.
type boundEvent int

const (
	eventNone boundEvent = iota
	// eventUnresolved is the deduplicated decision for ambiguous close evidence.
	eventUnresolved
	eventParentEnded
	// eventRefusal is a refusal with the decision's Code.
	eventRefusal
)

// boundDecision is one settlement's result.
type boundDecision struct {
	Action boundAction
	Role   boundRole
	Owed   owedAction
	Event  boundEvent
	// Code and Reason are the refusal's (eventRefusal, owedEnd), the deferral
	// reason (owedDefer) or the pending answer's text (boundRetain).
	Code, Reason string
}

const (
	pendingHolderUnreadable  = "the author's record is unreadable; retry"
	pendingTaskUnreadable    = "the task's binding is unreadable; retry"
	pendingPaneUnknown       = "the author pane state is unknown; retry"
	pendingPaneAbsentLive    = "the author pane is gone but its job is still live; retry"
	pendingPanePresentClosed = "the close ran but the author pane is still listed; retry"
)

// decideBoundSettlement is the one decision for a committed close binding
// (docs/escalate-author.md §Bound settlement). It is pure: the caller reads the
// facts, and a fact it has not read is paneNotRead, which makes the answer
// boundNeedPane rather than a guess. Rules, in order:
//
//  1. Close evidence that may hide a close (unresolved) retains the stage with
//     one decision event, whatever else is true.
//  2. A fact the decision needs and cannot read retains it, with no event.
//  3. A requester withdrawal supersedes the stage once the verdict settles.
//     A positive close verdict still settles the live holder's end first.
//  4. A task that moved or closed supersedes the stage: it is released and
//     never marks or places.
//  5. A holder that ended independently releases the stage, never activates.
//  6. closed activates (a live holder is marked lost first; a completed one
//     needs the pane gone unless the reply is this invocation's own); gone
//     activates a live holder and ends a completed one.
//  7. Nothing closed (a refusal or a fence): a fence needs the pane. A
//     completed author whose pane is gone ended on its own; a live one's end is
//     awaited. Otherwise the step stays owed only for a recoverable refusal or
//     a request fence inside the original window (with the pane seen), and
//     every other outcome ends it: pane_not_closed, or staged_expired when an
//     expired stage found the author present.
func decideBoundSettlement(f boundFacts) boundDecision {
	retain := func(event boundEvent, reason string) boundDecision {
		return boundDecision{Action: boundRetain, Event: event, Reason: reason}
	}
	if f.Verdict == verdictUnresolved {
		return retain(eventUnresolved, ladderStageKept.Reason)
	}
	switch {
	case f.Holder == holderUnreadable:
		return retain(eventNone, pendingHolderUnreadable)
	case f.Withdrawn:
		role := restoreIfLive(f.Holder)
		if (f.Verdict == verdictClosed || f.Verdict == verdictGone) && f.Holder == holderLive {
			return boundDecision{Action: boundMarkLost}
		}
		return boundDecision{Action: boundRelease, Role: role, Owed: owedWithdraw, Code: ladderWithdrawnCode, Reason: ladderWithdrawnReason}
	case f.Task == taskUnreadable:
		return retain(eventNone, pendingTaskUnreadable)
	}
	if f.Task == taskMoved || f.Task == taskClosed {
		return boundDecision{Action: boundRelease, Role: restoreIfLive(f.Holder), Owed: owedEnd, Event: eventRefusal, Code: f.TaskCode, Reason: f.TaskReason}
	}
	if f.Holder == holderEndedOther {
		return boundDecision{Action: boundRelease, Role: roleFree, Owed: owedDrop, Event: eventParentEnded}
	}
	switch f.Verdict {
	case verdictClosed:
		if f.Holder == holderLive {
			return boundDecision{Action: boundMarkLost}
		}
		// A completed author keeps its pane through later review rounds, so a
		// recorded close of it is acted on only once the inventory agrees: gone
		// activates, a pane that is still there waits, and an unreadable
		// inventory asks the owner once. This invocation's own reply needs none.
		if f.Holder == holderCompleted && !f.Fresh {
			switch f.Pane {
			case paneNotRead:
				return boundDecision{Action: boundNeedPane}
			case panePresent:
				return retain(eventNone, pendingPanePresentClosed)
			case paneUnknown:
				return retain(eventUnresolved, ladderStageKept.Reason)
			}
		}
		return boundDecision{Action: boundActivate}
	case verdictGone:
		switch f.Holder {
		case holderLive:
			return boundDecision{Action: boundMarkLost}
		case holderEndedExact:
			return boundDecision{Action: boundActivate}
		}
		return boundDecision{Action: boundRelease, Role: roleFree, Owed: owedDrop, Event: eventParentEnded}
	}
	// Nothing closed, so a settled fence or refusal never activates, even when
	// the holder already shows this step's own end: the stage is released as a
	// refusal and the ended holder gets no role back.
	if f.Holder == holderEndedExact {
		return boundDecision{Action: boundRelease, Role: roleFree, Owed: owedEnd, Event: eventRefusal, Code: "pane_not_closed", Reason: "the author pane could not be closed: " + firstNonempty(f.VerdictReason, nodeLadderFenced)}
	}
	// A fence needs the pane to tell an author that ended from one that stayed.
	// A refusal needs it only for a completed author, whose pane alone says
	// whether the author is still working or ended on its own.
	refused := f.Verdict == verdictRefusedRecoverable || f.Verdict == verdictRefusedFinal
	fenced := f.Verdict == verdictFencedRequest || f.Verdict == verdictFencedKey
	if fenced || refused && f.Holder == holderCompleted {
		switch f.Pane {
		case paneNotRead:
			return boundDecision{Action: boundNeedPane}
		case paneAbsent:
			if f.Holder == holderCompleted {
				return boundDecision{Action: boundRelease, Role: roleFree, Owed: owedDrop, Event: eventParentEnded}
			}
			// A live holder's end is not yet in hk: wait for it, never guess it.
			return retain(eventNone, pendingPaneAbsentLive)
		case paneUnknown:
			// Unknown inventory alone never restages an owed step, and it never
			// proves the author ended; a fence that is final anyway settles as a
			// refusal below.
			if f.Verdict == verdictFencedRequest && f.Owed == owedOpen {
				return retain(eventNone, pendingPaneUnknown)
			}
		}
	}
	return releaseWithAuthorPresent(f)
}

// releaseWithAuthorPresent releases a stage whose close did not run while the
// author's pane remains and the task still names it.
func releaseWithAuthorPresent(f boundFacts) boundDecision {
	role := restoreIfLive(f.Holder)
	end := func(code, reason string) boundDecision {
		return boundDecision{Action: boundRelease, Role: role, Owed: owedEnd, Event: eventRefusal, Code: code, Reason: reason}
	}
	owe := func(reason string) boundDecision {
		return boundDecision{Action: boundRelease, Role: role, Owed: owedDefer, Reason: reason}
	}
	const windowEnded = "the author pane could not be closed before the owed window ended"
	switch f.Verdict {
	case verdictRefusedRecoverable:
		if f.Owed.elapsed() {
			return end("pane_not_closed", windowEnded)
		}
		// With no row yet, a caller that holds only the step's identity ends the
		// step as the expiry always did: a row made from its sparse request
		// could not be replayed by the owed sweep.
		if f.Owed == owedNone && f.Sparse {
			break
		}
		reason, _ := deferReasonForClose(ladderVerdict{state: nodeLadderRefused, reason: f.VerdictReason})
		return owe(reason)
	case verdictRefusedFinal:
		return end("pane_not_closed", "the author pane could not be closed: "+firstNonempty(f.VerdictReason, nodeLadderRefused))
	case verdictFencedRequest:
		switch {
		case f.Owed == owedOpen && f.Stage == stageAfter:
			return owe(deferReasonStageExpired)
		case f.Owed == owedOpen:
			return owe(firstNonempty(f.OwedReason, deferReasonStageExpired))
		case f.Owed.elapsed():
			return end("pane_not_closed", windowEnded)
		}
	case verdictFencedKey:
		if f.Owed.elapsed() {
			return end("pane_not_closed", windowEnded)
		}
		if f.Owed == owedOpen {
			return end("pane_not_closed", "the close key is fenced; the stage cannot be restaged")
		}
	}
	// A step with no owed window is final at once: the staged step expired while
	// the author remained present, or its close could not run.
	if f.Stage == stageAfter && f.Pane == panePresent {
		return end("staged_expired", "the staged step expired while the author remained present")
	}
	return end("pane_not_closed", "the author pane could not be closed: "+firstNonempty(f.VerdictReason, nodeLadderFenced))
}

// restoreIfLive is the role a release returns: the holder gets it back only
// while it is live. The write re-checks that against fresh hk and the hub's
// completion flag.
func restoreIfLive(h holderKind) boundRole {
	if h == holderLive {
		return roleRestore
	}
	return roleFree
}

// boundSettlement is what a caller knows when it settles a bound stage.
type boundSettlement struct {
	app     *fleet.App
	request hubEscalateAuthorRequest
	stage   hubSpawnTask
	holder  hubSpawnTask
	roleKey string
	// owner is the lane the step's events go to.
	owner string
	// reply is the verdict of the acting close this invocation just sent. nil
	// reads the binding's fence, which sends no close.
	reply *ladderVerdict
}

// boundResult is what a settlement did. activated says the stage was accepted:
// the handler then waits for its placement.
type boundResult struct {
	result    hubEscalateAuthorResult
	activated bool
}

// maxBoundRounds bounds the facts-decide loop: each pass follows a change the
// first one could not see (the lost mark, a moved task, a closed window).
const maxBoundRounds = 6

var errBoundWindowClosed = errors.New("the owed window closed before the release committed")

// settleBoundStage settles a stage with a committed close binding. It holds
// ladderMu through its caller. Every automatic caller reaches it; none decides
// on its own.
func (h *HubServer) settleBoundStage(ctx context.Context, c boundSettlement) (boundResult, error) {
	id := c.stage.Request.LadderStep
	if id == nil || stagedLadderClose(c.stage) == nil {
		return boundResult{}, errors.New("not a bound ladder stage")
	}
	verdict, err := h.boundVerdictFor(ctx, c)
	if err != nil {
		return boundResult{}, err
	}
	if h.ladderAfterVerdict != nil {
		h.ladderAfterVerdict()
	}
	if verdict.kind == verdictUnresolved {
		// Ambiguous close evidence retains the stage whatever else is true, so
		// no other fact is read: a store that cannot answer must not hide it.
		d := decideBoundSettlement(boundFacts{Verdict: verdict.kind})
		h.escalateAuthorUnresolved(ctx, id, firstNonempty(c.owner, c.holder.Owner, c.stage.Owner))
		return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: d.Reason}}, nil
	}
	// The close RPC is over. Keep the withdrawal marker and the stage outcome
	// mutually exclusive through the writes that settle this verdict.
	h.ladderWithdrawalMu.Lock()
	defer h.ladderWithdrawalMu.Unlock()
	pane := paneNotRead
	// confirmed is set once the holder's node answered that it wrote this
	// step's end: hk may not show it yet, but a record that still reads live is
	// then that very end. Any other state read afterwards is a change to follow.
	confirmed := false
	for range maxBoundRounds {
		facts, record, deferral, err := h.readBoundFacts(ctx, c, verdict)
		if err != nil {
			return boundResult{}, err
		}
		if confirmed && facts.Holder == holderLive {
			facts.Holder = holderEndedExact
		}
		owner := firstNonempty(c.owner, escalateAuthorStr(record, "owner_lane"), c.holder.Owner, c.stage.Owner)
		facts.Pane = pane
		d := decideBoundSettlement(facts)
		if d.Action == boundNeedPane {
			probe := h.probeBoundHolder(ctx, c.holder, record)
			switch probe.state {
			case heldPanePresent:
				pane = panePresent
			case heldPaneAbsent:
				pane = paneAbsent
			default:
				pane = paneUnknown
			}
			facts.Pane = pane
			d = decideBoundSettlement(facts)
		}
		switch d.Action {
		case boundRetain:
			if d.Event == eventUnresolved {
				h.escalateAuthorUnresolved(ctx, id, owner)
			}
			return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: d.Reason}}, nil
		case boundMarkLost:
			endReason := fleet.LadderStepEndReason(id.Round, c.stage.Job)
			lost, why := h.markHolderJobLostBecause(ctx, c.app, c.holder, heldAgentName(c.holder, record), endReason)
			if !lost && facts.Withdrawn {
				return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: "the closed holder's job end could not be recorded; retry"}}, nil
			}
			if !lost {
				result, err := h.escalateAuthorRefusal(ctx, c.request, owner, "job_not_marked", why, true)
				return boundResult{result: result}, err
			}
			confirmed = why != nodeJobMarkLostCompleted && why != "hk_lost"
			if h.ladderAfterMarkLost != nil {
				h.ladderAfterMarkLost()
			}
			pane = paneNotRead
		case boundActivate:
			if h.ladderBeforeTaskCheck != nil {
				h.ladderBeforeTaskCheck()
			}
			// The task is read once more right before the accepted write: it
			// may have moved or closed since the facts were read.
			code, why := h.escalateAuthorTaskStop(ctx, c.app, c.request)
			if code == "" {
				result, err := h.activateBoundStage(ctx, c)
				if errors.Is(err, errLadderWithdrawn) {
					continue
				}
				return result, err
			}
			// A changed task is a changed fact: decide again with it.
			if code == "pending" {
				return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: pendingTaskUnreadable}}, nil
			}
			facts.Task, facts.TaskCode, facts.TaskReason = taskFromStop(code), code, why
			d = decideBoundSettlement(facts)
			fallthrough
		case boundRelease:
			result, err := h.releaseBoundStage(ctx, c, d, facts, deferral, owner)
			if errors.Is(err, errBoundWindowClosed) || errors.Is(err, errLadderWithdrawalChanged) {
				continue
			}
			return boundResult{result: result}, err
		}
	}
	return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: "the bound stage kept changing; retry"}}, nil
}

// boundVerdictFor is the verdict the settlement turns on: the reply of the
// close this invocation sent, typed under the binding, or the binding's fence.
func (h *HubServer) boundVerdictFor(ctx context.Context, c boundSettlement) (boundVerdict, error) {
	bound := stagedLadderClose(c.stage)
	if c.reply == nil || bound == nil || bound.Protocol != fleet.LadderCloseProtocolV1 {
		return h.stagedCloseVerdict(ctx, c.stage)
	}
	switch {
	case !bound.RequestOnly:
		return classifyBoundVerdict(*c.reply, bindingKey, ""), nil
	case c.reply.answered && c.reply.state == nodeLadderFenced:
		// A fenced reply to an acting close is a replayed tombstone of unknown
		// scope: the probe classifies it.
		return h.classifyScopedFence(ctx, c.stage.Request.LadderStep.Parent, *bound, *c.reply), nil
	}
	return classifyBoundVerdict(*c.reply, bindingRequest, ""), nil
}

// readBoundFacts reads the facts that follow the verdict, in one order: the
// holder, the task, then the owed row and the clocks.
func (h *HubServer) readBoundFacts(ctx context.Context, c boundSettlement, verdict boundVerdict) (boundFacts, map[string]any, *ladderDeferral, error) {
	id := c.stage.Request.LadderStep
	facts := boundFacts{Verdict: verdict.kind, VerdictReason: verdict.reason, Fresh: c.reply != nil && c.reply.state == nodeLadderClosed,
		Sparse: !c.request.namesItsSelection()}
	record, exists, err := c.app.ExistingJob(ctx, id.Parent)
	if err != nil || !exists {
		facts.Holder = holderUnreadable
	} else {
		facts.Holder = classifyBoundHolder(record, fleet.LadderStepEndReason(id.Round, c.stage.Job))
	}
	err = h.inbox.store.ladderFence(ctx, ladderStageRequest(c.request.Task, id))
	withdrawn := errors.Is(err, errLadderWithdrawn)
	if err != nil && !withdrawn {
		return facts, nil, nil, err
	}
	facts.Withdrawn = withdrawn
	if withdrawn {
		return facts, record, nil, nil
	}
	code, why := h.escalateAuthorTaskStop(ctx, c.app, c.request)
	facts.Task, facts.TaskCode, facts.TaskReason = taskFromStop(code), code, why
	deferral, found, err := h.inbox.store.ladderDeferralFor(ctx, c.request.Task, id.PR)
	if err != nil {
		return facts, nil, nil, err
	}
	now := h.now()
	var owed *ladderDeferral
	if found && deferral.State == ladderDeferralWaiting && deferral.Job == id.Parent && deferral.Round == id.Round {
		owed = &deferral
		facts.OwedReason = deferral.Reason
		switch {
		case now.Before(deferral.deadline()):
			facts.Owed = owedOpen
		case now.Equal(deferral.deadline()):
			facts.Owed = owedEquality
		default:
			facts.Owed = owedPast
		}
	}
	switch {
	case now.After(c.stage.Deadline):
		facts.Stage = stageAfter
	case now.Equal(c.stage.Deadline):
		facts.Stage = stageAt
	}
	return facts, record, owed, nil
}

// classifyBoundHolder maps hk's record of the predecessor onto the decision's
// holder fact. endReason is this step's own end.
func classifyBoundHolder(record map[string]any, endReason string) holderKind {
	state := escalateAuthorStr(record, "state")
	switch {
	case state == "claimed" || state == "spawned":
		return holderLive
	case state == "completed":
		return holderCompleted
	case state == "lost" && escalateAuthorStr(record, "end_reason") == endReason:
		return holderEndedExact
	case hkTerminalState(state):
		return holderEndedOther
	}
	return holderUnreadable
}

func taskFromStop(code string) taskKind {
	switch code {
	case "":
		return taskCurrent
	case taskClosedCode:
		return taskClosed
	case jobMismatchCode:
		return taskMoved
	}
	return taskUnreadable
}

// probeBoundHolder reads the predecessor's pane: a completed author with no
// pane id is read through the spawn holder.
func (h *HubServer) probeBoundHolder(ctx context.Context, holder hubSpawnTask, record map[string]any) heldProbe {
	if escalateAuthorStr(record, "state") == "completed" && !nodeCommandPaneIDPattern.MatchString(holder.Outcome.Pane) {
		return h.probeSpawnHolder(ctx, holder, record)
	}
	return h.probeHeldPane(ctx, spawnHolderHost(holder), holder.Outcome.Pane, heldAgentName(holder, record))
}

// activateBoundStage accepts the stage once. The owed row stays: only the
// placement outcome ends it. A stage another caller already accepted is that
// caller's activation, whose placement this one then follows.
func (h *HubServer) activateBoundStage(ctx context.Context, c boundSettlement) (boundResult, error) {
	err := h.activateStagedRow(ctx, c.request.Task, c.stage)
	if errors.Is(err, errLadderWithdrawn) {
		return boundResult{}, err
	}
	if err != nil {
		current, readErr := h.inbox.store.spawnTask(ctx, c.stage.Request.RequestID)
		switch {
		case readErr == nil && current.Status != "staged":
		case errors.Is(err, errSpawnClaimed) || errors.Is(readErr, sql.ErrNoRows):
			return boundResult{result: hubEscalateAuthorResult{Code: "pending", Reason: "the staged step changed; retry"}}, nil
		default:
			return boundResult{}, err
		}
	}
	if h.ladderAfterCommit != nil {
		if err := h.ladderAfterCommit(); err != nil {
			return boundResult{}, err
		}
	}
	select {
	case h.spawnKick <- struct{}{}:
	default:
	}
	return boundResult{activated: true}, nil
}

// releaseBoundStage commits a release decision: the stage, the role and the
// owed or notice row in one transaction, the cutoff sampled inside it. The
// event is relayed after the commit, so a stop between the two leaves a notice
// row that the next call or sweep sends again.
func (h *HubServer) releaseBoundStage(ctx context.Context, c boundSettlement, d boundDecision, f boundFacts, deferral *ladderDeferral, owner string) (hubEscalateAuthorResult, error) {
	id := c.stage.Request.LadderStep
	previousID := ""
	if d.Role == roleRestore {
		record, exists, err := c.app.ExistingJob(ctx, id.Parent)
		if err != nil || !exists {
			// An unreadable holder keeps the stage: the role is not guessed.
			return hubEscalateAuthorResult{Code: "pending", Reason: pendingHolderUnreadable}, nil
		}
		state := escalateAuthorStr(record, "state")
		if state == "claimed" || state == "spawned" {
			previousID = c.holder.Request.RequestID
		}
	}
	request := c.request
	request.Job, request.Round, request.PR = id.Parent, id.Round, id.PR
	now := h.now().UnixMilli()
	var settled ladderDeferral
	note := func(ctx context.Context, tx *sql.Tx) error {
		err := h.inbox.store.checkLadderFence(ctx, tx, request)
		withdrawn := errors.Is(err, errLadderWithdrawn)
		if err != nil && !withdrawn {
			return err
		}
		if withdrawn != f.Withdrawn {
			return errLadderWithdrawalChanged
		}
		if h.ladderInCommit != nil {
			if err := h.ladderInCommit(); err != nil {
				return err
			}
		}
		switch d.Owed {
		case owedWithdraw:
			return h.inbox.store.deleteWithdrawnLadderDeferral(ctx, tx, request)
		case owedDefer:
			next := ladderDeferral{TaskID: c.request.Task, PR: id.PR, Job: id.Parent, Round: id.Round, Request: request, State: ladderDeferralWaiting, FirstMS: now}
			if deferral != nil {
				next = *deferral
				if next.windowElapsed(h.now()) {
					return errBoundWindowClosed
				}
			}
			next.Reason, next.LastMS = d.Reason, now
			settled = next
			return h.inbox.store.putLadderDeferralTx(ctx, tx, next)
		case owedEnd:
			if deferral == nil {
				return nil
			}
			settled = *deferral
			settled.State, settled.FinalCode, settled.Reason, settled.LastMS = ladderDeferralNotice, d.Code, utf8PrefixWithin(d.Reason, ladderDeferralReasonLimit), now
			return h.inbox.store.putLadderDeferralTx(ctx, tx, settled)
		case owedDrop:
			if deferral == nil {
				return nil
			}
			// The row becomes the notice of the ended-author event, which is
			// relayed after this commit: it is dropped only once that event is
			// out (finishLadderNotice), so a stop in between loses nothing.
			settled = *deferral
			settled.State, settled.FinalCode, settled.Reason, settled.LastMS = ladderDeferralNotice, parentEndedCode, parentEndedReason, now
			return h.inbox.store.putLadderDeferralTx(ctx, tx, settled)
		}
		return nil
	}
	// The hub's completion flag is read under h.mu at the write, as the manual
	// release does: a holder that completed before the lock is freed, never
	// restored.
	h.mu.Lock()
	if job := h.jobs[c.holder.Job]; previousID != "" && job != nil && job.Completed {
		previousID = ""
	}
	if f.Withdrawn && previousID != "" {
		if err := checkLadderWithdrawalRole(c.stage, c.holder); err != nil {
			h.mu.Unlock()
			return hubEscalateAuthorResult{Code: "pending", Reason: err.Error()}, nil
		}
	}
	err := h.releaseStagedRowNoting(ctx, c.stage.Request.RequestID, previousID, c.roleKey, note)
	h.mu.Unlock()
	if err != nil {
		return hubEscalateAuthorResult{}, fmt.Errorf("cannot release staged step: %w", err)
	}
	if h.ladderAfterCommit != nil {
		if err := h.ladderAfterCommit(); err != nil {
			return hubEscalateAuthorResult{}, err
		}
	}
	return h.relayBoundOutcome(ctx, request, owner, d, settled, deferral != nil)
}

// relayBoundOutcome files the committed outcome's one logical event and builds
// the handler's answer. A flagged answer is final: the owed row was settled in
// the release transaction, so the owed-step wrapper leaves it alone.
func (h *HubServer) relayBoundOutcome(ctx context.Context, request hubEscalateAuthorRequest, owner string, d boundDecision, settled ladderDeferral, owedRow bool) (hubEscalateAuthorResult, error) {
	var result hubEscalateAuthorResult
	switch {
	case d.Owed == owedWithdraw:
		result = hubEscalateAuthorResult{Code: d.Code, Reason: d.Reason}
	case d.Owed == owedDefer:
		result = hubEscalateAuthorResult{Code: deferredCode, Reason: d.Reason, ExpiresAt: settled.deadline().Format(time.RFC3339Nano), Notified: escalateAuthorNotNotified}
	case d.Event == eventParentEnded && owedRow:
		notified, sent, err := h.finishLadderNotice(ctx, settled)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !sent {
			result = hubEscalateAuthorResult{Code: "pending", Reason: ladderNoticePendingReason, Notified: notified}
		} else {
			result = hubEscalateAuthorResult{Code: parentEndedCode, Reason: parentEndedReason, Notified: notified}
		}
	case d.Event == eventParentEnded:
		result = h.escalateAuthorParentEnded(ctx, request, owner)
	case d.Owed == owedEnd && owedRow:
		notified, sent, err := h.finishLadderNotice(ctx, settled)
		if err != nil {
			return hubEscalateAuthorResult{}, err
		}
		if !sent {
			result = hubEscalateAuthorResult{Code: "pending", Reason: ladderNoticePendingReason, Notified: notified}
		} else {
			result = hubEscalateAuthorResult{Code: d.Code, Reason: settled.Reason, Notified: notified}
		}
	case d.Event == eventRefusal:
		var err error
		if result, err = h.escalateAuthorRefusal(ctx, request, owner, d.Code, d.Reason, false); err != nil {
			return hubEscalateAuthorResult{}, err
		}
	}
	result.owedSettled = true
	return result, nil
}
