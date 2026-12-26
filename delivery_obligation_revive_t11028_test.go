package panewire

// hk 11028: a revive is given back only for a refusal recorded after its copy
// was taken. A refusal writes the fault twice, so an idle wake can ask for the
// revive between the two writes.

import (
	"testing"
	"time"
)

// t11028Requested leaves a row refused at the account choice whose revive an
// idle wake asked for between the refusal's two frames, and no copy taken.
func t11028Requested(t *testing.T) (*t6384Rig, hubRelayInjectEvent) {
	t.Helper()
	rig := newT6384Rig(t)
	d := rig.send("lane-a", "ev-11028")
	t6820Report(t, rig, d, t6820Drop{report: relayDroppedAccountPrompt})
	rig.clock.advance(time.Second)
	t6820RequestWithoutPass(rig, d.Pane, 1)
	rig.clock.advance(time.Second)
	// The drop starts a pass at once; hold it off so each test takes the copy.
	rig.hub.obligations.mu.Lock()
	defer rig.hub.obligations.mu.Unlock()
	t6820Report(t, rig, d, t6820Drop{drop: relayDroppedAccountPrompt, harness: "claude"})
	if got := t6820CountsOf(t, rig, d.EventID); got.requested == 0 || got.revived != 0 {
		t.Fatalf("counts=%+v, want a requested and untaken revive", got)
	}
	return rig, d
}

func TestReviveStaysSpentWhenTheCopyAckIsLost_t11028(t *testing.T) {
	rig, d := t11028Requested(t)
	rig.pass(time.Second)
	copy := rig.injected()
	if copy.EventID != d.EventID {
		t.Fatalf("copy=%+v, want row %d", copy, d.EventID)
	}
	rig.hub.expireRelayAck(relayPendingKey(copy.EventID, copy.JobID))
	t6820NoMoreCopies(t, rig, copy.Pane, 2)
	if got := t6820CountsOf(t, rig, d.EventID); got.revived != 1 || got.labelled != 1 {
		t.Fatalf("counts=%+v, want the one revived copy", got)
	}
}

func TestReviveReturnsForARefusalAfterTheTake_t11028(t *testing.T) {
	rig, d := t11028Requested(t)
	rig.pass(time.Second)
	copy := rig.injected()
	rig.clock.advance(time.Second)
	t6820Report(t, rig, copy, t11019Refused)
	rig.pass(time.Minute)
	t6820Idle(rig, copy.Pane, 2)
	if copy = rig.injected(); copy.EventID != d.EventID {
		t.Fatalf("copy=%+v, want row %d", copy, d.EventID)
	}
}

// A pass reads its clock before it takes the copy, so a fault can be recorded
// in between: the take is no earlier than that fault. A copy that was not
// queued was not taken, so the release puts the request's time back, which is
// what limits how long it holds back the pane's other rows.
func TestReviveTakeTimeAndRelease_t11028(t *testing.T) {
	rig, d := t11028Requested(t)
	store := rig.hub.inbox.store
	record := rig.row(d.EventID)
	o, err := store.retryObligationForKey(t.Context(), relayEventDedupeKey(record.Kind, relayEventFromRecord(record)))
	if err != nil {
		t.Fatal(err)
	}
	if o.lastFaultAt <= o.reviveRequested {
		t.Fatalf("obligation=%+v, want the second fault after the request", o)
	}
	passRead := time.UnixMilli(o.reviveRequested)
	next := passRead.Add(obligationReviveBackoff)
	if spent, err := store.spendObligationRevive(t.Context(), o, passRead, next); err != nil || !spent {
		t.Fatalf("spent=%v err=%v", spent, err)
	}
	if got := t6820CountsOf(t, rig, d.EventID); got.requested != o.lastFaultAt {
		t.Fatalf("counts=%+v, want the take at the fault's time %d", got, o.lastFaultAt)
	}
	if err := store.releaseObligationRevive(t.Context(), o, next, next); err != nil {
		t.Fatal(err)
	}
	if got := t6820CountsOf(t, rig, d.EventID); got.revived != 0 || got.requested != o.reviveRequested {
		t.Fatalf("counts=%+v, want the request's time %d back", got, o.reviveRequested)
	}
}
