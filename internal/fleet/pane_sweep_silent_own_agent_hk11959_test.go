package fleet

import (
	"os"
	"strings"
	"testing"
)

// On the silent withdrawal path the row's status and sequence do not count: a
// continued conversation with the job's name, the same non-empty tab and a
// non-empty conversation id withdraws the close in any status (hk 11959).

func TestSilentPaneForgetsACloseOnContinuedRowInAnyStatus_hk11959(t *testing.T) {
	for _, tc := range []struct {
		status string
		seq    bool
	}{
		{"working", true},
		{"blocked", true},
		{"unknown", true},
		{"idle", true},
		{"done", false},
	} {
		t.Run(tc.status, func(t *testing.T) {
			r := continuedSilent(t)
			r.unansweredClose()
			// A prompt restarts the time, so the next pass issues no new close.
			r.delivered = r.now
			r.status[r.pane] = tc.status
			if !tc.seq {
				delete(r.seq, r.pane)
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

func rewriteAgentTab(r *silentRig, tab string) {
	base := r.runner.Do
	r.runner.Do = func(c Command) Result {
		res := base(c)
		if c.Name == "herdr" && strings.Join(c.Args, " ") == "agent list" {
			res.Out = strings.ReplaceAll(res.Out, "t-"+r.pane, tab)
		}
		return res
	}
}

// A continued row that differs in name, tab or conversation id, or whose
// recorded tab is empty, keeps the intent and the hold.
func TestSilentPaneKeepsTheCloseForARowThatIsNotTheJobsOwnAgent_hk11959(t *testing.T) {
	for _, tc := range []struct {
		name string
		job  func(*testing.T) *silentRig
		take func(*silentRig)
	}{
		{"another name", continuedSilent, func(r *silentRig) { r.names[r.pane] = "someone" }},
		{"another tab", continuedSilent, func(r *silentRig) { rewriteAgentTab(r, "moved") }},
		{"empty tab on the row", continuedSilent, func(r *silentRig) { rewriteAgentTab(r, "") }},
		{"empty tab on the job and row", func(t *testing.T) *silentRig {
			r := newSilent(t, map[string]any{
				"tab_id":          "",
				"harness_session": map[string]any{"kind": "claude", "id": "sess-j"},
			})
			r.sessions[r.pane], r.seq[r.pane] = `{"value":"sess-j"}`, 5
			return r
		}, func(r *silentRig) {
			r.sessions[r.pane] = `{"value":"copy"}`
			rewriteAgentTab(r, "")
		}},
		{"empty conversation id", continuedSilent, func(r *silentRig) { r.sessions[r.pane] = "" }},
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
			if got := r.closed(); len(got) != 1 {
				t.Fatalf("closed %v", got)
			}
		})
	}
}
