package panewire

// hk 11019: nothing is typed or pressed in a claude pane that shows Claude's
// account choice or the notice of it. Fake herdr only.

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// t11019Screen is one of the two screens the detector's tests use.
func t11019Screen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("internal", "claudeaccount", "testdata", name+".screen"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// t11019NoticeHolding is the notice screen with text in its composer.
func t11019NoticeHolding(t *testing.T, text string) string {
	t.Helper()
	rows := strings.Split(t11019Screen(t, "notice"), "\n")
	for i, row := range rows {
		if strings.HasPrefix(row, "❯") {
			rows[i] = "❯ " + text
			return strings.Join(rows, "\n")
		}
	}
	t.Fatal("the notice screen has no composer row")
	return ""
}

func t11019Typed(calls []string) int {
	return task683Count(calls, "prompt") + task683Count(calls, "send-text") + task683Count(calls, "send-keys")
}

func TestAccountPromptTakesNoRelay_t11019(t *testing.T) {
	text := task687Text(1101901, task626Text)
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			screen := t11019Screen(t, name)
			_, calls := task683FakeHerdr(t, "claude", []string{screen}, []string{screen})
			result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", text, nil)
			// The evidence is spelled out: it is what a hub reads.
			if got := calls(); t11019Typed(got) != 0 {
				t.Fatalf("herdr calls = %q, want nothing typed or pressed", got)
			}
			if result.Outcome != relayInjectMaybeInPane || result.Evidence != "presend:account_prompt" {
				t.Fatalf("result=%+v, want presend:account_prompt", result)
			}
			if relayRetriesOnce(result) {
				t.Fatal("an immediate retry would run against the prompt")
			}
		})
	}
}

// The prompt appears after the text went out: the one return is withheld, and
// nothing retries.
func TestAccountPromptWithholdsTheReturn_t11019(t *testing.T) {
	text := task687Text(1101902, task626Text)
	for _, c := range []struct{ name, after, evidence string }{
		{"notice over our text", t11019NoticeHolding(t, text), "return_withheld:account_prompt"},
		{"dialog", t11019Screen(t, "dialog"), "account_prompt"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, calls := task683FakeHerdr(t, "claude",
				[]string{task626ClaudeEmpty, c.after},
				[]string{task626TranscriptOnly, task626TranscriptOnly})
			result := defaultHubRelayInjectVerdict(context.Background(), "w1:p1", text, nil)
			if result.Outcome != relayInjectMaybeInPane || result.Evidence != c.evidence {
				t.Fatalf("result=%+v, want %s", result, c.evidence)
			}
			got := calls()
			if task683Count(got, "prompt") != 1 || task683Count(got, "send-keys") != 0 {
				t.Fatalf("herdr calls = %q, want the one prompt and no return", got)
			}
			if relayRetriesOnce(result) {
				t.Fatal("an immediate retry would run against the prompt")
			}
		})
	}
}

// t11019Pane is a shell herdr for one claude pane that shows screen.
func t11019Pane(t *testing.T, screen string) *t3384Pane {
	t.Helper()
	dir := t.TempDir()
	pane := &t3384Pane{dir: dir}
	pane.setStatus(t, "working")
	if err := os.WriteFile(filepath.Join(dir, "screen"), []byte(screen), 0o600); err != nil {
		t.Fatal(err)
	}
	installFakeHerdr(t, dir, `#!/bin/sh
d='`+dir+`'
echo "$1 $2" >> "$d/calls"
case "$1 $2" in
"agent get")
  printf '{"result":{"agent":{"agent":"claude","agent_status":"%s","name":"`+t3276Worker+`","pane_id":"w1:pW"}}}\n' "$(cat "$d/status")" ;;
"agent read"|"pane read") cat "$d/screen" ;;
"agent prompt") printf '%s\n' "$4" >> "$d/typed" ;;
esac
`)
	return pane
}

func (pane *t3384Pane) untouched(t *testing.T) {
	t.Helper()
	for _, pair := range []string{"agent prompt", "agent send-keys", "pane send-text", "pane send-keys"} {
		if got := pane.calls(t, pair); got != 0 {
			t.Fatalf("%s ran %d times against the account choice", pair, got)
		}
	}
}

// A row held while the pane worked is released onto the account choice: it is
// not typed, and is reported and dropped as pane_account_prompt.
func TestHeldReleaseOntoAccountPrompt_t11019(t *testing.T) {
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			rig := t3276Start(t)
			pane := t11019Pane(t, t11019Screen(t, name))
			t3384Hold(t, rig, "idle")
			pane.setStatus(t, "done")
			rig.node.relayBusyManager().release(t.Context(), "w1:pW", false)

			pane.untouched(t)
			kinds, payloads := rig.drainEvents()
			for _, kind := range []string{"relay.unconfirmed", "relay.dropped"} {
				if got := payloads[kind].Reason; got != relayDroppedAccountPrompt {
					t.Fatalf("events=%v, %s reason=%q, want %s", kinds, kind, got, relayDroppedAccountPrompt)
				}
			}
			if got := t3276Count(kinds, "relay.uncertain_batch"); got != 0 {
				t.Fatalf("events=%v, want no uncertain batch for text that was not typed", kinds)
			}
			if rows := t3384HeldRows(t, rig); len(rows) != 0 {
				t.Fatalf("held rows=%+v, want none", rows)
			}
			if _, typed := rig.node.paneTyping.read("w1:pW"); !typed.IsZero() {
				t.Fatalf("the pane was recorded as typed at %v", typed)
			}
		})
	}
}

func TestQuotaResumeOntoAccountPrompt_t11019(t *testing.T) {
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			pane := t11019Pane(t, t11019Screen(t, name))
			q := newPaneTokenManager(t, true)
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			result := q.send(ctx, "w1:pW", "claude", "continue")
			if result.Evidence != relayAccountPromptEvidence {
				t.Fatalf("result=%+v, want %s", result, relayAccountPromptEvidence)
			}
			pane.untouched(t)
		})
	}
}

// The resume that was refused hands over under the reason that says so.
func TestQuotaResumeHandoverNamesAccountPrompt_t11019(t *testing.T) {
	rig := newRoleStopRig(t, "implementer", time.Hour, roleStopTask)
	rig.q.send = func(context.Context, string, string, string) relayInjectResult {
		return relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: relayAccountPromptEvidence}
	}
	rig.run()
	if decision, reason := rig.decision(t); decision != "handover" || reason != "account_prompt" {
		t.Fatalf("decision=%s reason=%s, want a hand-over for account_prompt", decision, reason)
	}
}

// The one immediate retry meets the account choice: the row is untyped only if
// the first attempt provably sent nothing either.
func TestAccountPromptAfterAnEarlierAttempt_t11019(t *testing.T) {
	for _, c := range []struct {
		name   string
		first  relayInjectResult
		reason string
		typed  bool
	}{
		{"a Return for an earlier paste", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "presend:after_return:unproven:read_failed"}, relayDroppedCheckPane, true},
		{"an unproven send", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "unproven:composer_empty"}, relayDroppedCheckPane, true},
		{"an unreadable presend", relayInjectResult{Outcome: relayInjectMaybeInPane, Evidence: "presend:unproven:read_failed"}, relayDroppedAccountPrompt, false},
		{"a rejected send", relayInjectResult{Outcome: relayInjectRetryable, Evidence: "prompt_failed"}, relayDroppedAccountPrompt, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			rig := t3276Start(t)
			t11019Pane(t, "")
			attempts := []relayInjectResult{c.first, {Outcome: relayInjectMaybeInPane, Evidence: relayAccountPromptEvidence}}
			rig.node.relayInjectVerdict = func(context.Context, string, string, []string) relayInjectResult {
				result := attempts[0]
				attempts = attempts[1:]
				result.Harness = "claude"
				return result
			}
			rig.node.relayBusyManager().offer(t.Context(), t3276Message(rig.send("ev-11019", "findings", "[worker] fix it")))

			if len(attempts) != 0 {
				t.Fatalf("%d attempts left, want the send and its one retry", len(attempts))
			}
			kinds, payloads := rig.drainEvents()
			if got := payloads["relay.dropped"].Reason; got != c.reason {
				t.Fatalf("events=%v, relay.dropped reason=%q, want %s", kinds, got, c.reason)
			}
			if got := payloads["relay.unconfirmed"].Reason; (got == relayDroppedAccountPrompt) == c.typed {
				t.Fatalf("relay.unconfirmed reason=%q, typed=%v", got, c.typed)
			}
			if _, typed := rig.node.paneTyping.read("w1:pW"); typed.IsZero() == c.typed {
				t.Fatalf("recorded as typed at %v, want typed=%v", typed, c.typed)
			}
		})
	}
}
