package panewire_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	panewire "github.com/mgh3326/panewire"
)

// hk 12408: `panewire prompt --directive` follows the relay's rule for an omp
// pane in a turn.

// t12408Order is the text omp listed and then took in the multi captures.
const t12408Order = "Order from the design session: answer the open question first.\nSecond line of the order with the detail.\n\n- a list row\nLast line of the order, please report back when done."

func t12408Visible(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("testdata", "relay_omp", "19.9.1-"+name+"-visible.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// t12408Prompt sends t12408Order as a directive to an omp pane in status that
// shows before until the text is typed and after from then on.
func t12408Prompt(t *testing.T, status, before, after string) (int, *herdrFixture, panewire.Delivery) {
	t.Helper()
	fixture := newHerdrFixture(t, promptFixtureSchema(false))
	t.Cleanup(fixture.Close)
	fixture.On("agent.list", func() any {
		return map[string]any{"agents": []any{map[string]any{"agent": "orch", "name": "orch", "label": "orch", "harness": "omp", "pane_id": "p1", "workspace_id": "w1", "cwd": "/work", "revision": 10, "agent_status": status}}}
	})
	fixture.On("agent.read", func() any {
		if fixture.Requests("agent.prompt") == 0 {
			return map[string]any{"text": before, "revision": 10}
		}
		return map[string]any{"text": after, "revision": 11}
	})
	fixture.On("agent.prompt", func() any { return map[string]any{"accepted": true} })
	fixture.On("agent.send_keys", func() any { return map[string]any{"type": "ok"} })
	d, db := startPromptDaemon(t, fixture)
	t.Cleanup(func() { _ = d.Stop() })
	path := filepath.Join(t.TempDir(), "prompt.md")
	if err := os.WriteFile(path, []byte("expect: name=orch cwd=/work\n\n"+t12408Order), 0o600); err != nil {
		t.Fatal(err)
	}
	code := panewire.RunCLI([]string{"prompt", "--from", "sender", "--to", "orch", "--file", path, "--directive", "--timeout", "2s"}, panewire.CLIConfig{SocketPath: dSocket(d)})
	delivery, _, err := db.LatestDelivery(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return code, fixture, delivery
}

func TestPromptDirectiveProvenInRunningOmpTurn_t12408(t *testing.T) {
	for capture, rule := range map[string]string{
		"steer-multi-listed": "steering_list",
		"steer-multi-taken":  "marker_echo",
	} {
		t.Run(capture, func(t *testing.T) {
			code, fixture, delivery := t12408Prompt(t, "working", t12408Visible(t, "working-empty"), t12408Visible(t, capture))
			if code != 0 || fixture.Requests("agent.prompt") != 1 || t11019Typed(fixture) != 1 {
				t.Fatalf("exit=%d typing calls=%d, want one proven send", code, t11019Typed(fixture))
			}
			if !strings.Contains(delivery.SubmissionEvidence, rule) {
				t.Fatalf("evidence = %q, want %s", delivery.SubmissionEvidence, rule)
			}
		})
	}
}

func TestPromptDirectiveRefusesOmpScreenItCannotProve_t12408(t *testing.T) {
	for name, pane := range map[string]struct{ status, screen string }{
		"draft":           {"working", "steer-typed-unsent"},
		"ask dialog":      {"working", "ask-open"},
		"approval dialog": {"working", "approval-open"},
		"no running turn": {"working", "idle-empty"},
		"blocked":         {"blocked", "working-empty"},
	} {
		t.Run(name, func(t *testing.T) {
			screen := t12408Visible(t, pane.screen)
			code, fixture, delivery := t12408Prompt(t, pane.status, screen, screen)
			if code != panewire.ExitDeliveryFailure || t11019Typed(fixture) != 0 {
				t.Fatalf("exit=%d typing calls=%d, want a refusal with nothing typed", code, t11019Typed(fixture))
			}
			if delivery.HerdrAcceptance != "" {
				t.Fatalf("acceptance = %q, want a preflight refusal a retry may repeat", delivery.HerdrAcceptance)
			}
		})
	}
}

// A send that is not proven is reported so, with no return pressed: neither a
// line listed before the send, nor another message's, nor the composer is proof.
func TestPromptDirectiveUnprovenInRunningOmpTurn_t12408(t *testing.T) {
	working := t12408Visible(t, "working-empty")
	first, _, _ := strings.Cut(t12408Order, "\n")
	for name, screens := range map[string]struct{ before, after string }{
		"listed before the send": {t12408Visible(t, "steer-multi-listed"), t12408Visible(t, "steer-multi-listed")},
		"another message listed": {working, t12408Visible(t, "steer-one-listed")},
		"only in the composer":   {working, strings.Replace(working, "\n╰─", "\n╰─ "+first, 1)},
	} {
		t.Run(name, func(t *testing.T) {
			code, fixture, delivery := t12408Prompt(t, "working", screens.before, screens.after)
			if code != panewire.ExitDeliveryFailure || fixture.Requests("agent.prompt") != 1 || t11019Typed(fixture) != 1 {
				t.Fatalf("exit=%d typing calls=%d, want one unproven send and no return", code, t11019Typed(fixture))
			}
			if delivery.SubmissionResult == "marker_observed" {
				t.Fatalf("delivery = %+v, want no proof", delivery)
			}
		})
	}
}
