package panewire

// hk 11940: a message refused at agy's plan-limit dialog was not typed. The
// node says so, and the hub treats it as it treats Claude's account choice.
// Fake herdr only.

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const (
	t11940Action     = "The pane waits at agy's plan-limit dialog and nothing was typed. A person must close the dialog in the pane with Esc; the message follows by itself after that. It is not sent if that takes more than 24 hours: re-send it then. Later refusals on this pane are not reported until a message to it is delivered."
	t11940OnceAction = "This hub tries once: re-send it if the dialog is not closed within 24 hours or the message does not arrive."
	t11940Label      = "[held while this pane waited at agy's plan-limit dialog - first sent "
)

var t11940Refused = t6820Drop{report: relayDroppedAgyQuotaDialog, drop: relayDroppedAgyQuotaDialog, harness: "agy"}

// t11940Pane is a shell herdr for one agy pane that shows screen. A file named
// "next" becomes the screen at the first prompt.
func t11940Pane(t *testing.T, screen string) *t3384Pane {
	t.Helper()
	dir := t.TempDir()
	pane := &t3384Pane{dir: dir}
	pane.setStatus(t, "working")
	t11940Show(t, pane, screen)
	installFakeHerdr(t, dir, `#!/bin/sh
d='`+dir+`'
echo "$1 $2" >> "$d/calls"
case "$1 $2" in
"agent get")
  printf '{"result":{"agent":{"agent":"agy","agent_status":"%s","name":"`+t3276Worker+`","pane_id":"w1:pW"}}}\n' "$(cat "$d/status")" ;;
"agent read"|"pane read") cat "$d/screen" ;;
"agent prompt") printf '%s\n' "$4" >> "$d/typed"
  if [ -f "$d/next" ]; then mv "$d/next" "$d/screen"; fi ;;
esac
`)
	return pane
}

func t11940Show(t *testing.T, pane *t3384Pane, screen string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(pane.dir, "screen"), []byte(screen), 0o600); err != nil {
		t.Fatal(err)
	}
}

// A held row released onto the dialog is not typed, is reported under its own
// reason, and is sent once at a later idle wake after the dialog is closed. A
// wake while it is still open types nothing. The node and a hub with an inbox
// store run together.
func TestHeldRowRefusedAtAgyDialogIsSentAtALaterWake_t11940(t *testing.T) {
	clock := &t3602Clock{now: time.Date(2026, 11, 25, 9, 0, 0, 0, time.UTC)}
	rig := t3276StartOn(t, func(lanes string, client *handoffkeepRelayClient) *HubServer {
		hub, err := NewHubServer(HubServerConfig{
			Tokens:             map[string]string{"operator": "op", "host-a": "node"},
			ReportRelayPath:    r20LanesFile(t, lanes),
			DeliveryPolicyPath: "default",
			InboxStorePath:     freshLaneInboxFile(t),
			handoffkeep:        client,
			Now:                clock.Now,
			Logger:             slog.New(slog.NewTextHandler(io.Discard, nil)),
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = hub.Close() })
		return hub
	})
	pass := func(wait time.Duration) {
		clock.advance(wait)
		rig.hub.obligations.mu.Lock()
		defer rig.hub.obligations.mu.Unlock()
		rig.hub.reconcileObligations(t.Context())
	}
	// queued sorts what the hub queued into the worker's copies and the design
	// lane's notices.
	var notices []string
	queued := func() (copies []hubRelayInjectEvent) {
		for _, directive := range t3426Injected(rig.dest) {
			if directive.Lane == t3276Design {
				notices = append(notices, directive.Text)
				continue
			}
			copies = append(copies, directive)
		}
		return copies
	}
	wake := func(sequence uint64) []hubRelayInjectEvent {
		rig.hub.redeliverWorkingExpiredOnIdle("host-a", t6820Wake("w1:pW", sequence))
		pass(0)
		pass(time.Minute)
		return queued()
	}
	refused := func(row int64) {
		t.Helper()
		kinds, payloads := rig.drainEvents()
		for _, kind := range []string{"relay.unconfirmed", "relay.dropped"} {
			if got := payloads[kind].Reason; got != "pane_agy_quota_dialog" {
				t.Fatalf("events=%v, %s reason=%q, want pane_agy_quota_dialog", kinds, kind, got)
			}
		}
		if _, typed := rig.node.paneTyping.read("w1:pW"); !typed.IsZero() {
			t.Fatalf("row %d: the pane was recorded as typed at %v", row, typed)
		}
		if rows := t3384HeldRows(t, rig); len(rows) != 0 {
			t.Fatalf("held rows=%+v, want none", rows)
		}
	}

	pane := t11940Pane(t, t11936Screen(t))
	held := t3384Hold(t, rig, "idle")[0]
	pane.setStatus(t, "done")
	rig.node.relayBusyManager().release(t.Context(), "w1:pW", false)
	pane.untouched(t)
	refused(held.EventID)

	pass(0)
	queued()
	if len(notices) != 1 || !strings.Contains(notices[0], relayDroppedAgyQuotaDialog+". "+t11940Action) {
		t.Fatalf("notices=%q, want one naming the dialog", notices)
	}

	// Still open at the next wake: the copy passes the same check.
	copies := wake(1)
	if len(copies) != 1 || copies[0].EventID != held.EventID || !strings.HasPrefix(copies[0].Text, t11940Label) {
		t.Fatalf("copies=%+v, want one labelled copy of row %d", copies, held.EventID)
	}
	rig.node.relayBusyManager().offer(t.Context(), t3276Message(copies[0]))
	pane.untouched(t)
	refused(held.EventID)

	// Closed at a later wake: the row is typed, once.
	t11940Show(t, pane, t11936Closed(t))
	copies = wake(2)
	if len(copies) != 1 || copies[0].EventID != held.EventID {
		t.Fatalf("copies=%+v, want one of row %d at the later wake", copies, held.EventID)
	}
	rig.node.relayBusyManager().offer(t.Context(), t3276Message(copies[0]))
	if got := pane.typed(t); len(got) != 1 || !strings.Contains(got[0], "[worker] progress a") {
		t.Fatalf("typed=%q, want the row once", got)
	}
	if got := wake(3); len(got) != 0 {
		t.Fatalf("copies=%+v after the row was typed, want none", got)
	}
	if len(notices) != 1 {
		t.Fatalf("notices=%q, want the pane told once", notices)
	}
}

// The first send opens the dialog and the one immediate retry meets it: the
// text may be in the pane, and the row keeps that doubt.
func TestAgyDialogAfterAnEarlierSendKeepsTheDoubt_t11940(t *testing.T) {
	rig := t3276Start(t)
	pane := t11940Pane(t, t11936Closed(t))
	if err := os.WriteFile(filepath.Join(pane.dir, "next"), []byte(t11936Screen(t)), 0o600); err != nil {
		t.Fatal(err)
	}
	rig.node.relayBusyManager().offer(t.Context(), t3276Message(rig.send("ev-11940", "findings", "[worker] fix it")))

	if got := pane.typed(t); len(got) != 1 {
		t.Fatalf("typed=%q, want the one send before the dialog", got)
	}
	kinds, payloads := rig.drainEvents()
	if got := payloads["relay.dropped"].Reason; got != relayDroppedCheckPane {
		t.Fatalf("events=%v, relay.dropped reason=%q, want %s", kinds, got, relayDroppedCheckPane)
	}
	if got := payloads["relay.unconfirmed"].Reason; got != "maybe_in_pane after_send:agy_quota_dialog" {
		t.Fatalf("relay.unconfirmed reason=%q", got)
	}
	if _, typed := rig.node.paneTyping.read("w1:pW"); typed.IsZero() {
		t.Fatal("the pane was not recorded as typed")
	}
}

// The row is untyped only if the first attempt provably sent nothing either.
func TestAgyDialogAfterAnEarlierAttempt_t11940(t *testing.T) {
	for _, c := range []struct {
		name   string
		first  relayInjectResult
		reason string
		typed  bool
	}{
		{"a Return for an earlier paste", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "presend:after_return:unproven:read_failed"}, relayDroppedCheckPane, true},
		{"an unproven send", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "unproven:no_adapter"}, relayDroppedCheckPane, true},
		{"an unreadable presend", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "presend:unproven:read_failed"}, relayDroppedAgyQuotaDialog, false},
		{"a rejected send", relayInjectResult{Outcome: relayInjectRetryable, Evidence: "prompt_failed"}, relayDroppedAgyQuotaDialog, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			rig := t3276Start(t)
			t11940Pane(t, "")
			attempts := []relayInjectResult{c.first, {Outcome: relayInjectMaybeInPane, Evidence: relayAgyQuotaDialogEvidence}}
			rig.node.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
				result := attempts[0]
				attempts = attempts[1:]
				result.Harness = "agy"
				return result
			}
			rig.node.relayBusyManager().offer(t.Context(), t3276Message(rig.send("ev-11940", "findings", "[worker] fix it")))

			if len(attempts) != 0 {
				t.Fatalf("%d attempts left, want the send and its one retry", len(attempts))
			}
			kinds, payloads := rig.drainEvents()
			if got := payloads["relay.dropped"].Reason; got != c.reason {
				t.Fatalf("events=%v, relay.dropped reason=%q, want %s", kinds, got, c.reason)
			}
			if got := payloads["relay.unconfirmed"].Reason; (got == relayDroppedAgyQuotaDialog) == c.typed {
				t.Fatalf("relay.unconfirmed reason=%q, typed=%v", got, c.typed)
			}
			if _, typed := rig.node.paneTyping.read("w1:pW"); typed.IsZero() == c.typed {
				t.Fatalf("recorded as typed at %v, want typed=%v", typed, c.typed)
			}
		})
	}
}

// The design lane is told once per pane until a delivery to it is accepted.
func TestAgyDialogIsToldOncePerPane_t11940(t *testing.T) {
	rig := t6821Live(t)
	first := rig.send(t3431Worker)
	rig.report(first, t11940Refused)
	if notice := rig.one(0); !strings.Contains(notice, t11940Action) {
		t.Fatalf("notice=%q", notice)
	}
	second := rig.send(t3431Worker)
	rig.report(second, t11940Refused)
	rig.none(0)
	rig.none(31 * time.Minute)
	delivered := rig.send(t3431Worker)
	rig.delivered(delivered)
	rig.none(0)
	again := rig.send(t3431Worker)
	rig.report(again, t11940Refused)
	if notice := rig.one(0); !strings.Contains(notice, "event "+t6821Num(again.EventID)+" ") {
		t.Fatalf("notice=%q, want row %d told again after the delivery", notice, again.EventID)
	}
}

// A job.* report refused at the dialog is revived at the pane it is typed into,
// and a copy refused again gets the revive back.
func TestAgyDialogJobRowIsKeptForAnIdleWake_t11940(t *testing.T) {
	for _, c := range []struct{ kind, lane string }{
		{"job.completed", "lane-a"},
		{"job.escalate", "worker-a"},
	} {
		t.Run(c.kind, func(t *testing.T) {
			rig := newT6384Rig(t)
			rig.hub.relayJobEventFrom("host-a", c.kind, hubJobEventPayload{JobID: "job-11940", Epoch: 1, OwnerLane: c.lane, ReportLastLine: "DONE", Question: "which way?", ReportPath: "r.md", EventID: "ev-11940"})
			d := rig.injected()
			t6820Report(t, rig, d, t11940Refused)
			rig.pass(0)
			rig.pass(15 * time.Minute)
			if got := t3426Injected(rig.agent); len(got) != 0 {
				t.Fatalf("a copy was queued without an idle wake: %+v", got)
			}
			for sequence := range uint64(2) {
				t6820Idle(rig, "w1:p1", sequence+1)
				copy := rig.injected()
				if copy.EventID != d.EventID || copy.Text != d.Text {
					t.Fatalf("copy=%+v, want row %d as first sent", copy, d.EventID)
				}
				rig.clock.advance(time.Second)
				t6820Report(t, rig, copy, t11940Refused)
				rig.pass(time.Minute)
			}
		})
	}
}

// A hub with no inbox store tells the pane once and replays the row once.
func TestAgyDialogOnAHubWithNoStore_t11940(t *testing.T) {
	rig := t3431Start(t, t3431LiveJobWithTask())
	rig.task(t3431Task, "in_progress", "started")
	rig.job(t3431Job, false, false)
	refuse := func() int64 {
		dropped := rig.relayRow()
		dropped.Reason, dropped.Harness = relayDroppedAgyQuotaDialog, "agy"
		t650Send(t, rig.hub, "host-a", rig.dest, "relay.unconfirmed", relayAckPayload{JobID: dropped.JobID, Pane: dropped.Pane, OriginalEventID: dropped.OriginalEventID, Reason: relayDroppedAgyQuotaDialog})
		t650Send(t, rig.hub, "host-a", rig.dest, "relay.dropped", dropped)
		return dropped.OriginalEventID
	}
	first := refuse()
	if got := rig.notices(); len(got) != 1 || !strings.Contains(got[0].Text, t11940OnceAction) {
		t.Fatalf("notices=%+v, want one naming the dialog", got)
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
	if len(copies) != 1 || copies[0].EventID != first || !strings.HasPrefix(copies[0].Text, t11940Label) {
		t.Fatalf("copies=%+v, want one labelled copy of row %d", copies, first)
	}
}

// A resume refused at the dialog hands over under the reason that says so.
func TestQuotaResumeHandoverNamesAgyDialog_t11940(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.send = func(context.Context, string, string, string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: relayAgyQuotaDialogEvidence}
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "handover" || reason != "agy_quota_dialog" {
		t.Fatalf("decision=%s reason=%s, want a hand-over for agy_quota_dialog", decision, reason)
	}
}
