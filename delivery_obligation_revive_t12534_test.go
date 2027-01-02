package panewire

// hk 12534 (review round 1, outside-diff finding od-6f9a634e80): pane_omp_dialog
// is a dialog refusal with nothing typed, as pane_account_prompt and
// pane_agy_quota_dialog are. Every fault table that names those two must name
// it too, or a refused "now" row is classed as an unproven fault and never
// revived.

import (
	"slices"
	"testing"
	"time"
)

func TestOmpDialogRefusalIsClassedAsAWorkingExpiryFault_12534(t *testing.T) {
	if got := classifyObligationFault(relayDroppedOmpDialog); got != obligationWorkingExpired {
		t.Fatalf("classifyObligationFault(%s) = %v, want obligationWorkingExpired", relayDroppedOmpDialog, got)
	}
	if got := obligationFaultFor(relayDroppedOmpDialog); got != relayDroppedOmpDialog {
		t.Fatalf("obligationFaultFor(%s) = %s, want the reason itself", relayDroppedOmpDialog, got)
	}
	if got := obligationFaultFor(relayDroppedAccountPrompt); got != relayDroppedAccountPrompt {
		t.Fatalf("obligationFaultFor(%s) = %s, want the reason itself", relayDroppedAccountPrompt, got)
	}
	_, args := obligationFaultReplaces(obligationFaultUnproven)
	if !slices.Contains(args, any(relayDroppedOmpDialog)) {
		t.Fatalf("obligationFaultReplaces args = %v, want %s among the faults a newer fault replaces", args, relayDroppedOmpDialog)
	}
}

// An omp "now" row refused at an open dialog is revived at the next idle wake,
// as an account-prompt refusal is (hk 11028 pattern).
func TestReviveReturnsForAnOmpDialogRefusal_12534(t *testing.T) {
	rig := newT6384Rig(t)
	d := rig.send("lane-a", "ev-12534")
	t6820Report(t, rig, d, t6820Drop{report: relayDroppedOmpDialog})
	rig.clock.advance(time.Second)
	t6820RequestWithoutPass(rig, d.Pane, 1)
	rig.clock.advance(time.Second)
	rig.hub.obligations.mu.Lock()
	t6820Report(t, rig, d, t6820Drop{drop: relayDroppedOmpDialog, harness: "omp"})
	if got := t6820CountsOf(t, rig, d.EventID); got.requested == 0 || got.revived != 0 {
		rig.hub.obligations.mu.Unlock()
		t.Fatalf("counts=%+v, want a requested and untaken revive", got)
	}
	rig.hub.obligations.mu.Unlock()

	rig.pass(time.Second)
	copy := rig.injected()
	if copy.EventID != d.EventID {
		t.Fatalf("copy=%+v, want row %d", copy, d.EventID)
	}
	rig.clock.advance(time.Second)
	t6820Report(t, rig, copy, t6820Drop{report: relayDroppedOmpDialog})
	rig.pass(time.Minute)
	t6820Idle(rig, copy.Pane, 2)
	if copy = rig.injected(); copy.EventID != d.EventID {
		t.Fatalf("copy=%+v, want row %d after the refusal", copy, d.EventID)
	}
}
