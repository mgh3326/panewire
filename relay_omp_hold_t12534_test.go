package panewire

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// hk 12534: a held omp row is typed when its wait runs out only if the fresh
// read shows an idle or done pane, no open dialog and an empty composer. The
// table's rows are tested here, each on the recorded omp screens of
// testdata/relay_omp (omp 19.9.1). The arrival and "now" rows are tested too.

// t12534Event is one node event: its kind and its raw payload.
type t12534Event struct{ kind, payload string }

// t12534Drain returns the node events since the last call, without releases.
func t12534Drain(rig *t3276Rig) []t12534Event {
	var events []t12534Event
	for {
		select {
		case event := <-rig.events:
			if event.Kind != "relay.released" {
				events = append(events, t12534Event{event.Kind, string(event.Payload)})
			}
		default:
			return events
		}
	}
}

// t12534Has reports whether events holds kind with a payload that names reason.
func t12534Has(events []t12534Event, kind, reason string) bool {
	return slices.ContainsFunc(events, func(event t12534Event) bool {
		return event.kind == kind && strings.Contains(event.payload, reason)
	})
}

// t12534Offer sends a worker message with policy (a directive when policy is
// "", else the given deliver policy) and offers it to the working pane.
func t12534Offer(t *testing.T, rig *t3276Rig, policy string) (hubOutboundMessage, string) {
	t.Helper()
	message, nonce := t12408Send(rig, "ev-12534")
	if policy != "" {
		message.DeliverPolicy = policy
	}
	return message, nonce
}

// t12534Arrive offers message to pane, which its first screen holds, and fails
// unless the row is held with nothing typed.
func t12534Arrive(t *testing.T, rig *t3276Rig, message hubOutboundMessage, pane t12408Fake) {
	t.Helper()
	rig.node.relayBusyManager().offer(t.Context(), message)
	if events := t12534Drain(rig); !t12534Has(events, "relay.held", "") {
		t.Fatalf("arrival events = %v, want the row held", events)
	}
	if typed := pane.typed(); len(typed) != 0 {
		t.Fatalf("typed on arrival = %q, want nothing", typed)
	}
}

// TestOmpHoldAtTheEndOfMaxWait_12534 is one case per row of the table for a
// held omp row whose wait ran out: each case sets the pane as the table's row
// reads it and expires the hold.
func TestOmpHoldAtTheEndOfMaxWait_12534(t *testing.T) {
	type tableRow struct {
		policy string
		// arrival is the screen the row is held on when it arrives.
		arrival func(*testing.T) *t12408Screen
		// status and before are the pane when the wait runs out.
		status string
		before func(*testing.T) *t12408Screen
		// stage, when set, is the fake's stage when the wait runs out: the
		// screen of a missing stage cannot be read.
		stage string
		// typed is whether the row is typed at that expiry.
		typed bool
	}
	workingEmpty := t12408Before("working-empty")
	draft := t12408Before("steer-typed-unsent")
	unreadable := func(*testing.T) *t12408Screen { return nil }
	garbage := func(*testing.T) *t12408Screen {
		return &t12408Screen{visible: "no composer row on this screen\n", unwrapped: "no composer row on this screen\n"}
	}
	for name, row := range map[string]tableRow{
		"idle and empty is typed": {
			policy: "idle", arrival: workingEmpty, status: "idle", before: t12408Before("idle-empty"), typed: true,
		},
		"running turn takes a directive by the steer rule": {
			policy: "", arrival: draft, status: "working", before: workingEmpty, typed: true,
		},
		"open dialog on a blocked pane is held": {
			policy: "idle", arrival: workingEmpty, status: "blocked", before: t12408Before("approval-open"),
		},
		"open dialog on an idle pane is held": {
			policy: "idle", arrival: workingEmpty, status: "idle", before: t12408Before("approval-open"),
		},
		"herdr says blocked is held": {
			policy: "idle", arrival: workingEmpty, status: "blocked", before: workingEmpty,
		},
		"read fails is held": {
			policy: "idle", arrival: workingEmpty, status: "idle", before: unreadable, stage: "missing",
		},
		"composer that cannot be located is held": {
			policy: "idle", arrival: workingEmpty, status: "idle", before: garbage,
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12534Offer(t, rig, row.policy)
			pane := t12408Install(t, rig, "working")
			pane.screen("before", t12408Capture(t, "working-empty"))
			if row.arrival != nil {
				if screen := row.arrival(t); screen != nil {
					pane.screen("before", *screen)
				}
			}
			pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
			t12534Arrive(t, rig, message, pane)

			pane.status(row.status)
			if row.stage != "" {
				pane.write("stage", row.stage)
			} else if screen := row.before(t); screen != nil {
				pane.screen("before", *screen)
			}
			rig.node.relayBusyManager().release(t.Context(), t12408Pane, true)

			events := t12534Drain(rig)
			if row.typed {
				if typed := pane.typed(); len(typed) != 1 || !strings.Contains(typed[0], nonce) {
					t.Fatalf("typed = %q, want the row typed once", typed)
				}
				if !t12534Has(events, "relay.delivered", "") {
					t.Fatalf("events = %v, want relay.delivered", events)
				}
				return
			}
			if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
				t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
			}
			if _, stored := t12408Stored(rig, message); !stored {
				t.Fatal("the held row is gone, want it kept for a later wait")
			}
			if len(events) != 0 {
				t.Fatalf("events = %v, want none: the row is held again", events)
			}
		})
	}
}

// Acceptance 3: the wait runs out with an approval dialog open, the dialog then
// closes, and the row is typed exactly once.
func TestOmpHoldTypedOnceAfterTheDialogCloses_12534(t *testing.T) {
	rig := t3276Start(t)
	message, nonce := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
	manager := rig.node.relayBusyManager()
	t12534Arrive(t, rig, message, pane)

	pane.status("blocked")
	pane.screen("before", t12408Capture(t, "approval-open"))
	manager.release(t.Context(), t12408Pane, true)
	if typed := pane.typed(); len(typed) != 0 {
		t.Fatalf("typed under an open dialog = %q, want nothing", typed)
	}
	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the row is gone under an open dialog, want it held")
	}

	pane.status("idle")
	pane.screen("before", t12408Capture(t, "idle-empty"))
	manager.release(t.Context(), t12408Pane, true)
	if typed := pane.typed(); len(typed) != 1 || !strings.Contains(typed[0], nonce) {
		t.Fatalf("typed = %q, want the row typed once after the dialog closed", typed)
	}
	manager.release(t.Context(), t12408Pane, true)
	if typed := pane.typed(); len(typed) != 1 {
		t.Fatalf("typed = %q after a second wake, want still the one prompt", typed)
	}
	if _, stored := t12408Stored(rig, message); stored {
		t.Fatal("the delivered row is still held")
	}
}

// Acceptance 4: a row held past relay.cmd_hold_max is dropped as a working
// expiry, never as possibly typed, so the hub's revive applies to it.
func TestOmpHoldDroppedAtTheCeilingIsNeverMaybeTyped_12534(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	manager := rig.node.relayBusyManager()
	t12534Arrive(t, rig, message, pane)

	pane.status("blocked")
	pane.screen("before", t12408Capture(t, "approval-open"))
	rig.node.relayControl.cmdHoldMax = time.Nanosecond
	manager.release(t.Context(), t12408Pane, true)

	events := t12534Drain(rig)
	if len(pane.typed()) != 0 {
		t.Fatalf("typed = %q, want nothing", pane.typed())
	}
	if !t12534Has(events, "relay.unconfirmed", relayDroppedWorkingExpired) {
		t.Fatalf("events = %v, want relay.unconfirmed with %s", events, relayDroppedWorkingExpired)
	}
	if t12534Has(events, "relay.unconfirmed", "maybe_in_pane") {
		t.Fatalf("events = %v, a dropped row reads as possibly typed", events)
	}
	if _, stored := t12408Stored(rig, message); stored {
		t.Fatal("the dropped row is still held")
	}
}

// Acceptance 2, first half: an arrival whose agent get fails and whose read
// before the send fails too is held, and nothing is typed or counted.
func TestOmpArrivalWithBothReadsFailingIsHeld_12534(t *testing.T) {
	for name, policy := range map[string]string{"directive": "", "idle": "idle"} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			message, nonce := t12534Offer(t, rig, policy)
			pane := t12408Install(t, rig, "idle")
			pane.getsFail(0, 1000, "exit 1")
			pane.write("stage", "missing")
			manager := rig.node.relayBusyManager()

			manager.offer(t.Context(), message)
			if events := t12534Drain(rig); !t12534Has(events, "relay.held", "") {
				t.Fatalf("events = %v, want the row held", events)
			}
			if typed := pane.typed(); len(typed) != 0 {
				t.Fatalf("typed = %q, want nothing", typed)
			}
			if row, stored := t12408Stored(rig, message); !stored || row.Attempts != 0 {
				t.Fatalf("row stored=%v attempts=%d, want it held with no attempt used", stored, row.Attempts)
			}

			// A later read shows an idle pane: the held row is typed once.
			pane.getsFail(0, 0, "")
			pane.write("stage", "before")
			pane.screen("before", t12408Capture(t, "idle-empty"))
			pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
			manager.release(t.Context(), t12408Pane, false)
			if typed := pane.typed(); len(typed) != 1 || !strings.Contains(typed[0], nonce) {
				t.Fatalf("typed = %q, want the held row once", typed)
			}
			if events := t12534Drain(rig); !t12534Has(events, "relay.delivered", "") {
				t.Fatalf("events = %v, want relay.delivered", events)
			}
		})
	}
}

// Acceptance 2, second half: a "now" send on an open dialog types nothing and
// tells the sender why.
func TestOmpNowSendOnAnOpenDialogIsRefused_12534(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12534Offer(t, rig, "now")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "approval-open"))
	pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", ""))

	rig.node.relayBusyManager().offer(t.Context(), message)

	if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
		t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
	}
	events := t12534Drain(rig)
	if !t12534Has(events, "relay.dropped", relayDroppedOmpDialog) {
		t.Fatalf("events = %v, want relay.dropped with %s", events, relayDroppedOmpDialog)
	}
	if !t12534Has(events, "relay.unconfirmed", relayDroppedOmpDialog) {
		t.Fatalf("events = %v, want relay.unconfirmed with %s", events, relayDroppedOmpDialog)
	}
}

// A row held on a pane that reads idle, and that the screen then refuses (its
// read fails), is waited on for a status event and looked at again at the
// recheck, not at once: a wait for idle would end at the idle the pane is
// already in, and the row would be looked at in a loop.
func TestOmpScreenHeldIdlePaneWaitsForWorking_12534(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	manager := rig.node.relayBusyManager()
	t12534Arrive(t, rig, message, pane)

	pane.status("idle")
	pane.write("stage", "missing")
	manager.release(t.Context(), t12408Pane, true)
	if events := t12534Drain(rig); t12534Has(events, "relay.dropped", "") {
		t.Fatalf("events = %v, want the row held, not dropped", events)
	}
	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the held row is gone")
	}
	eventually(t, 5*time.Second, "the screen-held wait", func() bool {
		rig.waitMu.Lock()
		defer rig.waitMu.Unlock()
		return len(rig.waits) >= 2 && strings.Contains(rig.waits[len(rig.waits)-1], "--until working")
	})
	rig.waitMu.Lock()
	wait := rig.waits[len(rig.waits)-1]
	rig.waitMu.Unlock()
	if strings.Contains(wait, "--until idle") {
		t.Fatalf("wait = %q, want a wait for working only", wait)
	}
}

// Review (hk 12534): a row with no durable identity is never held on a screen.
// Nothing would mark it delivered, so a later release would type it again.
func TestOmpRowWithoutIdentityIsNeverHeld_12534(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12408Send(rig, "ev-12534-anonymous")
	message.EventID = 0
	message.Lane = ""
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "approval-open"))
	pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", ""))

	rig.node.relayBusyManager().offer(t.Context(), message)

	if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
		t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
	}
	if events := t12534Drain(rig); t12534Has(events, "relay.held", "") {
		t.Fatalf("events = %v, want no hold for a row without identity", events)
	}
	if rows, err := rig.node.relayStore().RelayHeldAll(t.Context()); err != nil || len(rows) != 0 {
		t.Fatalf("held rows = %v (err %v), want none stored", rows, err)
	}
}

// Review (hk 12534): a recheck that ends a screen hold is no expiry. The
// pane's first recheck times out while the screen is already clean, so the row
// is typed under its own nonce with no expiry label.
func TestOmpScreenRecheckWithTheScreenClearedIsNotAnExpiry_12534(t *testing.T) {
	rig := t3276Start(t)
	message, nonce := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	manager := rig.node.relayBusyManager()
	t12534Arrive(t, rig, message, pane)

	// The pane is idle and unreadable: the row is held by the screen.
	pane.status("idle")
	pane.write("stage", "missing")
	manager.release(t.Context(), t12408Pane, true)
	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the row is gone, want it held by the screen")
	}

	// The screen clears. The recheck's first wait times out; the later wait
	// blocks until the bounded context ends, so the loop cannot spin.
	pane.write("stage", "before")
	pane.screen("before", t12408Capture(t, "idle-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
	// The wait release armed above reads rig.node.relayCommand when it starts:
	// end it and wait for it to return before the override is written (hk 12591).
	rig.endPaneWaits(t)
	base := rig.node.relayCommand
	var timedOut atomic.Bool
	rig.node.relayCommand = func(ctx context.Context, args ...string) ([]byte, error) {
		if len(args) >= 2 && args[1] == "wait" && timedOut.CompareAndSwap(false, true) {
			return []byte(`{"error":{"code":"timeout"}}`), errors.New("timeout")
		}
		return base(ctx, args...)
	}
	waitCtx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	manager.waitForPane(waitCtx, t12408Pane, time.Minute, false)

	typed := pane.typed()
	if len(typed) != 1 || !strings.Contains(typed[0], nonce) {
		t.Fatalf("typed = %q, want the row typed once; events %v", typed, t12534Drain(rig))
	}
	if strings.Contains(typed[0], "대기 만료") {
		t.Fatalf("typed = %q, want no expiry label on a recheck", typed)
	}
}

// Review (hk 12534): a held row whose own wait has run out, and that a status
// event releases with its read failing, is held again: it is not dropped as a
// pane that cannot be read.
func TestOmpReadFailPastTheRowsWaitIsHeldNotDropped_12534(t *testing.T) {
	rig := t3276Start(t)
	message, _ := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	manager := rig.node.relayBusyManager()
	t12534Arrive(t, rig, message, pane)

	// The row was held an hour ago for a minute: its own wait ran out.
	store := rig.node.relayStore()
	row, _ := t12408Stored(rig, message)
	if _, err := store.DeleteRelayHeld(t.Context(), row.EventID); err != nil {
		t.Fatal(err)
	}
	row.HeldSince, row.MaxWait = time.Now().Add(-time.Hour), time.Minute
	if _, err := store.InsertRelayHeld(t.Context(), row); err != nil {
		t.Fatal(err)
	}

	pane.status("idle")
	pane.write("stage", "missing")
	manager.release(t.Context(), t12408Pane, false)

	if events := t12534Drain(rig); t12534Has(events, "relay.dropped", "") {
		t.Fatalf("events = %v, want the row held, not dropped", events)
	}
	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the row is gone, want it held")
	}
	if typed := pane.typed(); len(typed) != 0 {
		t.Fatalf("typed = %q, want nothing", typed)
	}
}
