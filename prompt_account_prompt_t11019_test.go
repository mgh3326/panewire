package panewire_test

import (
	"io"
	"os"
	"strings"
	"testing"

	panewire "github.com/mgh3326/panewire"
)

// hk 11019: `panewire prompt` types nothing and presses nothing in a claude
// pane that shows Claude's account choice or the notice of it.

func t11019Screen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("internal/claudeaccount/testdata/" + name + ".screen")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func t11019Typed(f *herdrFixture) int {
	return f.Requests("agent.prompt") + f.Requests("agent.send_keys") + f.Requests("pane.send_text") + f.Requests("pane.send_keys")
}

func TestPromptRefusesAccountPrompt_t11019(t *testing.T) {
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			screen := t11019Screen(t, name)
			fixture := newHerdrFixture(t, promptFixtureSchema(false))
			defer fixture.Close()
			task646Pane{before: screen, pending: screen, afterReturn: screen}.install(fixture)
			fixture.On("pane.read", func() any { return map[string]any{"text": screen, "revision": 10} })
			d, db := startPromptDaemon(t, fixture)
			defer d.Stop()

			reader, writer, err := os.Pipe()
			if err != nil {
				t.Fatal(err)
			}
			previous := os.Stderr
			os.Stderr = writer
			code := panewire.RunCLI([]string{"prompt", "--from", "sender", "--to", "orch", "--file", task646PromptFile(t), "--timeout", "3s"}, panewire.CLIConfig{SocketPath: dSocket(d)})
			os.Stderr = previous
			_ = writer.Close()
			output, err := io.ReadAll(reader)
			if err != nil {
				t.Fatal(err)
			}

			if code != panewire.ExitDeliveryFailure {
				t.Fatalf("exit=%d, want %d; stderr=%q", code, panewire.ExitDeliveryFailure, output)
			}
			if got := t11019Typed(fixture); got != 0 {
				t.Fatalf("%d typing calls against the account choice", got)
			}
			line := strings.TrimSuffix(string(output), "\n")
			if strings.Contains(line, "\n") || !strings.Contains(line, "account_prompt") || !strings.Contains(line, "nothing was sent") {
				t.Fatalf("stderr=%q, want one line naming the account choice", output)
			}
			delivery, _, err := db.LatestDelivery(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if delivery.HerdrAcceptance != "" {
				t.Fatalf("delivery=%+v, want no acceptance recorded", delivery)
			}
		})
	}
}

// The prompt appears between the text and the return: no return.
func TestPromptWithholdsReturnAtAccountPrompt_t11019(t *testing.T) {
	notice := t11019Screen(t, "notice")
	fixture := newHerdrFixture(t, promptFixtureSchema(false))
	defer fixture.Close()
	held := task646Screen("❯ R2-MARKER line one of the brief\n  line two of the brief")
	task646Pane{before: task646Screen("❯"), pending: held, afterReturn: task646AfterReturn()}.install(fixture)
	fixture.On("pane.read", func() any {
		if fixture.Requests("agent.prompt") == 0 {
			return map[string]any{"text": task646Screen("❯"), "revision": 10}
		}
		return map[string]any{"text": notice, "revision": 11}
	})
	d, _ := startPromptDaemon(t, fixture)
	defer d.Stop()
	code := panewire.RunCLI([]string{"prompt", "--from", "sender", "--to", "orch", "--file", task646PromptFile(t), "--timeout", "3s"}, panewire.CLIConfig{SocketPath: dSocket(d)})
	if code == panewire.ExitOK {
		t.Fatalf("exit=%d, want the delivery unconfirmed", code)
	}
	if prompts, keys := fixture.Requests("agent.prompt"), fixture.Requests("agent.send_keys"); prompts != 1 || keys != 0 {
		t.Fatalf("agent.prompt=%d agent.send_keys=%d, want the one prompt and no return", prompts, keys)
	}
}
