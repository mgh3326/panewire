package fleet

import (
	"os"
	"strings"
	"testing"
)

// A silent close herdr never answered and that did not land is withdrawn when
// the job's own agent is still in the pane, also where the ownership proof
// refuses that row (hk 11750, docs/pane-sweep.md "Silent jobs").

// unansweredClose warns, then issues the close at 48 hours; herdr gives no
// answer and the pane stays.
func (r *silentRig) unansweredClose() {
	r.t.Helper()
	at := r.warn()
	base := r.runner.Do
	sent := 0
	r.runner.Do = func(c Command) Result {
		if c.Name == "herdr" && strings.HasPrefix(strings.Join(c.Args, " "), "pane close ") {
			sent++
			return Result{Code: 1, Err: "no answer"}
		}
		return base(c)
	}
	r.run(at, 48*hour)
	r.runner.Do = base
	if sent != 1 || r.reaped("j") != nil {
		r.t.Fatalf("closes %d, reaped %v; %q %s", sent, r.reaped("j"), r.info, r.warnings())
	}
	r.wantHeld()
}

// continuedSilent is a job whose silent close goes to a copied conversation:
// herdr's row carries another session id than the receipt.
func continuedSilent(t *testing.T) *silentRig {
	t.Helper()
	r := newSilent(t, map[string]any{"harness_session": map[string]any{"kind": "claude", "id": "sess-j"}})
	r.sessions[r.pane], r.seq[r.pane] = `{"value":"copy"}`, 5
	return r
}

func unrecordedSilent(t *testing.T) *silentRig {
	t.Helper()
	return newSilent(t, map[string]any{"harness_session": nil})
}

// Acceptance 1 and 2.
func TestSilentPaneForgetsACloseThatLeftTheJobsOwnAgent_hk11750(t *testing.T) {
	for _, tc := range []struct {
		name   string
		job    func(*testing.T) *silentRig
		status string
	}{
		{"a continued conversation, idle", continuedSilent, "idle"},
		{"no recorded session, working", unrecordedSilent, "working"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.job(t)
			r.unansweredClose()
			// A prompt restarts the time, so the next pass issues no new close.
			r.delivered = r.now
			r.status[r.pane] = tc.status
			if seq, ok := r.seq[r.pane]; ok {
				r.seq[r.pane] = seq + 1
			}
			r.passAt(r.now.Add(hour))
			if intents := r.ledgerEvents(paneSweepEndIntentKind); len(intents) != 2 || !payloadBool(intents[1].Payload, "cancelled") {
				t.Fatalf("intents = %+v, want the close withdrawn; %q", intents, r.info)
			}
			if held, err := os.ReadDir(silentWorktreeHoldDir(r.a, r.cwd)); err != nil || len(held) != 0 {
				t.Fatalf("worktree hold = %v, %v", held, err)
			}
			// Someone closes the pane by hand.
			r.shut[r.pane] = true
			r.passAt(r.now.Add(hour))
			r.wantNotSilent()
		})
	}
}

// Acceptance 3: a row that is not the job's own agent keeps the intent and the
// hold.
func TestSilentPaneKeepsTheCloseForAnotherAgent_hk11750(t *testing.T) {
	otherTab := func(r *silentRig) {
		base := r.runner.Do
		r.runner.Do = func(c Command) Result {
			res := base(c)
			if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
				res.Out = strings.ReplaceAll(res.Out, "t-"+r.pane, "moved")
			}
			return res
		}
	}
	otherName := func(r *silentRig) { r.names[r.pane] = "someone" }
	for _, tc := range []struct {
		name string
		job  func(*testing.T) *silentRig
		take func(*silentRig)
	}{
		{"another name in a new conversation", continuedSilent, otherName},
		{"another tab in a new conversation", continuedSilent, otherTab},
		{"no conversation id", continuedSilent, func(r *silentRig) { r.sessions[r.pane] = "" }},
		{"another name, no recorded session", unrecordedSilent, func(r *silentRig) { otherName(r); r.status[r.pane] = "working" }},
		{"another tab, no recorded session", unrecordedSilent, func(r *silentRig) { otherTab(r); r.status[r.pane] = "working" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := tc.job(t)
			r.unansweredClose()
			r.delivered = r.now
			tc.take(r)
			r.passAt(r.now.Add(hour))
			if intents := r.ledgerEvents(paneSweepEndIntentKind); len(intents) != 1 {
				t.Fatalf("intent withdrawn: %+v", intents)
			}
			r.wantHeld()
			// The unanswered close is the only one.
			if got := r.closed(); len(got) != 1 {
				t.Fatalf("closed %v", got)
			}
		})
	}
}
