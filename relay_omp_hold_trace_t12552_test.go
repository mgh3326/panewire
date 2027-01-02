package panewire

import (
	"context"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// hk 12552: a refused row without an identity leaves one warning, and the
// recheck of a screen hold never judges a row that a release is typing.

// t12552Warnings collects the node's warnings, without the one every row with
// no identity gets on arrival.
func t12552Warnings(rig *t3276Rig) func() []string {
	var mu sync.Mutex
	var warnings []string
	rig.node.warn = func(line string) {
		mu.Lock()
		defer mu.Unlock()
		if !strings.HasPrefix(line, "relay dedupe unknown identity") {
			warnings = append(warnings, line)
		}
	}
	return func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(warnings)
	}
}

// Acceptance 1 and 2: each refusal of a row without an identity types and
// stores nothing and logs one warning; the same refusal of a row with one is
// held and logs none.
func TestOmpRefusalWarnsOnlyWithoutAnIdentity_12552(t *testing.T) {
	garbage := t12408Screen{visible: "no composer row on this screen\n", unwrapped: "no composer row on this screen\n"}
	for name, refusal := range map[string]struct {
		policy, status string
		screen         func(*testing.T) t12408Screen
		unreadable     bool
		evidence       string
	}{
		"open dialog": {
			status: "working", evidence: "presend:working_hold:dialog_open",
			screen: func(t *testing.T) t12408Screen { return t12408Capture(t, "approval-open") },
		},
		"open dialog on an idle pane": {
			policy: "idle", status: "idle", evidence: "presend:working_hold:dialog_open",
			screen: func(t *testing.T) t12408Screen { return t12408Capture(t, "approval-open") },
		},
		"composer not found": {
			policy: "idle", status: "idle", evidence: "presend:working_hold:composer_unlocated",
			screen: func(*testing.T) t12408Screen { return garbage },
		},
		"blocked": {
			status: "blocked", evidence: "presend:working_hold:blocked",
			screen: func(t *testing.T) t12408Screen { return t12408Capture(t, "working-empty") },
		},
		"both reads fail": {
			status: "idle", evidence: "presend:unproven:read_failed", unreadable: true,
		},
	} {
		for _, lost := range []string{"event id", "lane", ""} {
			label := name + ", no " + lost
			if lost == "" {
				label = name + ", with an identity"
			}
			t.Run(label, func(t *testing.T) {
				rig := t3276Start(t)
				message, _ := t12534Offer(t, rig, refusal.policy)
				switch lost {
				case "event id":
					message.EventID = 0
				case "lane":
					message.Lane = ""
				}
				warnings := t12552Warnings(rig)
				pane := t12408Install(t, rig, refusal.status)
				if refusal.unreadable {
					pane.getsFail(0, 1000, "exit 1")
					pane.write("stage", "missing")
				} else {
					pane.screen("before", refusal.screen(t))
				}

				rig.node.relayBusyManager().offer(t.Context(), message)

				if typed := pane.typed(); len(typed) != 0 || pane.returns() != 0 {
					t.Fatalf("typed = %q returns = %d, want nothing", typed, pane.returns())
				}
				rows, err := rig.node.relayStore().RelayHeldAll(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				got := warnings()
				if lost == "" {
					if len(rows) != 1 || len(got) != 0 {
						t.Fatalf("held rows = %d warnings = %q, want the row held and no warning", len(rows), got)
					}
					return
				}
				if len(rows) != 0 {
					t.Fatalf("held rows = %v, want none stored", rows)
				}
				if len(got) != 1 {
					t.Fatalf("warnings = %q, want exactly one", got)
				}
				for _, want := range []string{"pane=" + t12408Pane, "job=" + message.JobID, "evidence=" + refusal.evidence} {
					if !strings.Contains(got[0], want) {
						t.Errorf("warning = %q, want it to name %q", got[0], want)
					}
				}
				if strings.Contains(got[0], message.Text) || strings.Contains(got[0], "findings for the worker") {
					t.Errorf("warning = %q, want no text of the row", got[0])
				}
			})
		}
	}
}

// t12552ScreenHeld returns a rig whose one row an idle pane's unreadable screen
// refused, and the pane, whose screen is clear again.
func t12552ScreenHeld(t *testing.T) (*t3276Rig, hubOutboundMessage, t12408Fake) {
	t.Helper()
	rig := t3276Start(t)
	message, nonce := t12534Offer(t, rig, "idle")
	pane := t12408Install(t, rig, "working")
	pane.screen("before", t12408Capture(t, "working-empty"))
	t12534Arrive(t, rig, message, pane)
	pane.status("idle")
	pane.write("stage", "missing")
	rig.node.relayBusyManager().release(t.Context(), t12408Pane, true)
	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the row is gone, want it held by the screen")
	}
	pane.write("stage", "before")
	pane.screen("before", t12408Capture(t, "idle-empty"))
	pane.screen("after1", t12408Capture(t, "steer-one-taken", "[r12408a1]", nonce))
	t12534Drain(rig)
	return rig, message, pane
}

// Acceptance 3: the recheck runs while a release types a row that is past
// relay.cmd_hold_max. The row is not reported or deleted, and is typed once.
func TestOmpScreenRecheckSkipsARowInFlight_12552(t *testing.T) {
	rig, message, pane := t12552ScreenHeld(t)
	manager := rig.node.relayBusyManager()
	rig.node.relayControl.cmdHoldMax = time.Nanosecond
	typing, proceed := make(chan struct{}), make(chan struct{})
	rig.node.relayInjectVerdict = func(ctx context.Context, pane, text string, members []string) relayInjectResult {
		close(typing)
		<-proceed
		return defaultHubRelayInjectVerdict(ctx, pane, text, members)
	}
	released := make(chan struct{})
	go func() {
		defer close(released)
		manager.release(t.Context(), t12408Pane, false)
	}()
	select {
	case <-typing:
	case <-released:
		t.Fatalf("the release typed nothing; events %v", t12534Drain(rig))
	}

	manager.screenRecheck(t.Context(), t12408Pane)
	_, stored := t12408Stored(rig, message)
	events := t12534Drain(rig)
	close(proceed)
	<-released

	if !stored || len(events) != 0 {
		t.Fatalf("after the recheck stored = %v events = %v, want the row in flight untouched", stored, events)
	}
	if events := t12534Drain(rig); !t12534Has(events, "relay.delivered", "") || t12534Has(events, "relay.unconfirmed", "") {
		t.Fatalf("events = %v, want relay.delivered and no relay.unconfirmed", events)
	}
	manager.release(t.Context(), t12408Pane, false)
	if typed := pane.typed(); len(typed) != 1 {
		t.Fatalf("typed = %q, want the row exactly once", typed)
	}
}

// A release that wakes while the recheck is dropping a row does not type it:
// the hub is being told that nothing was typed.
func TestOmpReleaseSkipsARowTheRecheckDrops_12552(t *testing.T) {
	rig, message, pane := t12552ScreenHeld(t)
	manager := rig.node.relayBusyManager()
	rig.node.relayControl.cmdHoldMax = time.Nanosecond
	var kinds []string
	rig.node.setRelayEmitter(func(event hubClientEvent) {
		kinds = append(kinds, event.Kind)
		if event.Kind == "relay.unconfirmed" {
			manager.release(t.Context(), t12408Pane, false)
		}
	})

	manager.screenRecheck(t.Context(), t12408Pane)

	if typed := pane.typed(); len(typed) != 0 {
		t.Fatalf("typed = %q, want nothing", typed)
	}
	if want := []string{"relay.unconfirmed", "relay.dropped"}; !slices.Equal(kinds, want) {
		t.Fatalf("events = %v, want %v", kinds, want)
	}
	if _, stored := t12408Stored(rig, message); stored {
		t.Fatal("the dropped row is still held")
	}
}

// A wake that cancels the recheck's wait and finds its rows marked leaves them
// to the recheck, which waits for them again.
func TestOmpCanceledRecheckArmsItsRowsAgain_12552(t *testing.T) {
	rig, message, _ := t12552ScreenHeld(t)
	manager := rig.node.relayBusyManager()
	waits := func() int {
		rig.waitMu.Lock()
		defer rig.waitMu.Unlock()
		return len(rig.waits)
	}
	eventually(t, 5*time.Second, "the screen-held wait", func() bool { return waits() >= 2 })
	manager.stopWait(t12408Pane)
	before := waits()
	canceled, cancel := context.WithCancel(t.Context())
	var woke atomic.Bool
	rig.node.now = func() time.Time {
		if woke.CompareAndSwap(false, true) {
			cancel()
			manager.release(t.Context(), t12408Pane, false)
		}
		return time.Now()
	}

	manager.screenRecheck(canceled, t12408Pane)

	if _, stored := t12408Stored(rig, message); !stored {
		t.Fatal("the row is gone, want it held")
	}
	eventually(t, 5*time.Second, "a new wait for the held row", func() bool { return waits() > before })
}
