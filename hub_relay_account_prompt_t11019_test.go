package panewire

// hk 11019 on the hub: a row refused at Claude's account choice gets no budget
// copy, one copy at a later idle wake, and one notice per pane until a delivery
// to that pane is accepted.

import (
	"strings"
	"testing"
	"time"
)

var t11019Refused = t6820Drop{report: relayDroppedAccountPrompt, drop: relayDroppedAccountPrompt, harness: "claude"}

const t11019Action = "The pane waits at Claude's account choice and nothing was typed. A person must choose the account in the pane; the message follows by itself after that."

// idleCopies reports pane idle, runs passes, and returns the copies queued.
func (rig *t6821Rig) idleCopies(pane string, sequence uint64) []hubRelayInjectEvent {
	rig.t.Helper()
	rig.copies = nil
	rig.hub.redeliverWorkingExpiredOnIdle("host-a", t6820Wake(pane, sequence))
	rig.pass(0)
	rig.pass(time.Minute)
	return rig.copies
}

// noCopies passes past every backoff with no idle wake and fails on any copy.
func (rig *t6821Rig) noCopies() {
	rig.t.Helper()
	rig.copies = nil
	for _, wait := range []time.Duration{time.Minute, 5 * time.Minute, 15 * time.Minute, obligationParkRecheck} {
		rig.pass(wait)
	}
	if len(rig.copies) != 0 {
		rig.t.Fatalf("copies without an idle wake: %+v", rig.copies)
	}
}

func (rig *t6821Rig) counts(id int64) (c t6820Counts) {
	rig.t.Helper()
	if err := rig.hub.inbox.store.db.QueryRowContext(rig.t.Context(), `SELECT labelled,revived,revive_requested FROM delivery_obligations WHERE relay_id=?`, id).Scan(&c.labelled, &c.revived, &c.requested); err != nil {
		rig.t.Fatal(err)
	}
	return c
}

func (rig *t6821Rig) durable(id int64) handoffkeepRelayEvent {
	rig.t.Helper()
	rig.fake.mu.Lock()
	defer rig.fake.mu.Unlock()
	for _, row := range rig.fake.rows {
		if row.ID == id {
			return *row
		}
	}
	rig.t.Fatalf("no durable row %d", id)
	return handoffkeepRelayEvent{}
}

func TestAccountPromptRowIsKeptForAnIdleWake_t11019(t *testing.T) {
	rig := t6821Live(t)
	first := rig.send(t3431Worker)
	rig.report(first, t11019Refused)
	if got := rig.row(first.EventID); got.Fault != relayDroppedAccountPrompt {
		t.Fatalf("row=%+v, want fault %s", got, relayDroppedAccountPrompt)
	}
	rig.noCopies()
	if got := rig.row(first.EventID); got.State == obligationOwed || got.State == obligationConfirmed || got.State == obligationSettled {
		t.Fatalf("row=%+v, want open with no budget copy owed", got)
	}

	copies := rig.idleCopies(first.Pane, 1)
	if len(copies) != 1 || copies[0].EventID != first.EventID {
		t.Fatalf("copies=%+v, want one of row %d", copies, first.EventID)
	}
	if want := relayAccountChoiceLabel(rig.durable(first.EventID)); !strings.HasPrefix(copies[0].Text, want) {
		t.Fatalf("copy=%q, want the prefix %q", copies[0].Text, want)
	}

	// Refused again for the same reason: the revive comes back, and the row is
	// still owed a copy at a later idle wake.
	rig.report(copies[0], t11019Refused)
	if got := rig.counts(first.EventID); got != (t6820Counts{}) {
		t.Fatalf("counts=%+v, want the revive and its label returned", got)
	}
	rig.noCopies()
	copies = rig.idleCopies(first.Pane, 2)
	if len(copies) != 1 || copies[0].EventID != first.EventID {
		t.Fatalf("copies=%+v, want one of row %d at the later wake", copies, first.EventID)
	}
	rig.delivered(copies[0])
	rig.pass(obligationParkRecheck)
	if got := rig.row(first.EventID); got.State != obligationConfirmed {
		t.Fatalf("row=%+v, want confirmed", got)
	}
}

// The budget copy of an earlier safe fault that meets the account choice is
// held for an idle wake too.
func TestAccountPromptStopsTheBudget_t11019(t *testing.T) {
	rig := t6821Live(t)
	d := rig.send(t3431Worker)
	rig.report(d, t6820ReadFailed)
	d = rig.copyOf(d, 0)
	rig.report(d, t11019Refused)
	rig.noCopies()
	if copies := rig.idleCopies(d.Pane, 1); len(copies) != 1 || copies[0].EventID != d.EventID {
		t.Fatalf("copies=%+v, want one of row %d", copies, d.EventID)
	}
}

func TestAccountPromptIsToldOncePerPane_t11019(t *testing.T) {
	rig := t6821Live(t)
	first := rig.send(t3431Worker)
	rig.report(first, t11019Refused)
	notice := rig.one(0)
	want := "was not confirmed on host-a pane w1:pW: " + relayDroppedAccountPrompt + ". " + t11019Action + " Reported once."
	if !strings.HasSuffix(notice, want) {
		t.Fatalf("notice=%q, want it to end %q", notice, want)
	}
	if strings.Contains(notice, "may already contain") {
		t.Fatalf("notice=%q, must not say the pane may hold the message", notice)
	}

	// A second refusal on the pane, and one long after the incident has gone
	// quiet, add no notice.
	second := rig.send(t3431Worker)
	rig.report(second, t11019Refused)
	rig.none(0)
	rig.none(31 * time.Minute)
	rig.none(2 * time.Hour)
	later := rig.send(t3431Worker)
	rig.report(later, t11019Refused)
	rig.none(0)

	// Another pane on the same host is told of itself.
	other := rig.send(t6821Second)
	rig.report(other, t11019Refused)
	if got := rig.one(0); !strings.Contains(got, "pane w1:pS") {
		t.Fatalf("notice=%q, want the second pane", got)
	}

	// A delivery to the first pane releases its notice, and only its.
	delivered := rig.send(t3431Worker)
	rig.delivered(delivered)
	rig.none(0)
	stillTold := rig.send(t6821Second)
	rig.report(stillTold, t11019Refused)
	rig.none(0)
	again := rig.send(t3431Worker)
	rig.report(again, t11019Refused)
	if got := rig.one(0); !strings.Contains(got, "event "+t6821Num(again.EventID)+" ") || !strings.Contains(got, t11019Action) {
		t.Fatalf("notice=%q, want row %d told again after the delivery", got, again.EventID)
	}
}

// Two refusals before the pass make one notice that counts the other.
func TestAccountPromptFoldsOnePane_t11019(t *testing.T) {
	rig := t6821Live(t)
	for range 2 {
		d := rig.send(t3431Worker)
		rig.report(d, t11019Refused)
		rig.clock.advance(time.Second)
	}
	got := rig.one(0)
	if !strings.Contains(got, " (+1 more unconfirmed for this pane since ") {
		t.Fatalf("notice=%q, want the second row counted for the pane", got)
	}
	rig.none(31 * time.Minute)
}

// A hub built before this reason knows neither the report nor the drop: the
// default case makes the row unproven, which is treated as maybe typed.
func TestUnknownReasonIsUnproven_t11019(t *testing.T) {
	const unknown = "pane_reason_of_a_newer_node"
	if got := obligationFaultFor(unknown); got != obligationFaultUnproven {
		t.Fatalf("fault=%q, want %q", got, obligationFaultUnproven)
	}
	if got := classifyObligationFault(obligationFaultFor(unknown)); got != obligationMaybeTyped {
		t.Fatalf("class=%v, want maybe typed", got)
	}
	rig := t6821Live(t)
	d := rig.send(t3431Worker)
	rig.report(d, t6820Drop{report: unknown, drop: unknown, harness: "claude"})
	if got := rig.row(d.EventID); got.Fault != obligationFaultUnproven {
		t.Fatalf("row=%+v, want fault %s", got, obligationFaultUnproven)
	}
}

// A hub with no inbox store tells the pane once too, and re-delivers the row
// once at the pane's idle wake.
func TestAccountPromptOnAHubWithNoStore_t11019(t *testing.T) {
	rig := t3431Start(t, t3431LiveJobWithTask())
	rig.task(t3431Task, "in_progress", "started")
	rig.job(t3431Job, false, false)
	refuse := func() int64 {
		dropped := rig.relayRow()
		dropped.Reason, dropped.Harness = relayDroppedAccountPrompt, "claude"
		t650Send(t, rig.hub, "host-a", rig.dest, "relay.unconfirmed", relayAckPayload{JobID: dropped.JobID, Pane: dropped.Pane, OriginalEventID: dropped.OriginalEventID, Reason: relayDroppedAccountPrompt})
		t650Send(t, rig.hub, "host-a", rig.dest, "relay.dropped", dropped)
		return dropped.OriginalEventID
	}
	first := refuse()
	got := rig.notices()
	if len(got) != 1 || !strings.Contains(got[0].Text, t11019Action) {
		t.Fatalf("notices=%+v, want one naming the account choice", got)
	}
	refuse()
	if got := rig.notices(); len(got) != 0 {
		t.Fatalf("notices=%+v, want none for the same pane", got)
	}

	rig.hub.redeliverWorkingExpiredOnIdle("host-a", t6820Wake("w1:pW", 1))
	var copies []hubRelayInjectEvent
	for _, directive := range t3426Injected(rig.dest) {
		if directive.Lane == t3431Worker {
			copies = append(copies, directive)
		}
	}
	if len(copies) != 1 || copies[0].EventID != first || !strings.HasPrefix(copies[0].Text, "[held while this pane waited at Claude's account choice - first sent ") {
		t.Fatalf("copies=%+v, want one labelled copy of row %d", copies, first)
	}

	t650Send(t, rig.hub, "host-a", rig.dest, "relay.delivered", relayAckPayload{JobID: copies[0].JobID, Pane: copies[0].Pane, OriginalEventID: copies[0].EventID})
	refuse()
	if got := rig.notices(); len(got) != 1 {
		t.Fatalf("notices=%+v, want one again after a delivery to the pane", got)
	}
}
