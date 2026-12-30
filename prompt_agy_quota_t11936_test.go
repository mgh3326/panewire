package panewire_test

import (
	"io"
	"os"
	"strings"
	"testing"

	panewire "github.com/mgh3326/panewire"
)

// hk 11936: `panewire prompt` types nothing and presses nothing in an agy pane
// that waits at the plan-limit dialog.
func TestPromptRefusesAgyQuotaDialog_t11936(t *testing.T) {
	data, err := os.ReadFile("internal/quotastop/testdata/agy_limit_dialog_login_retry.txt")
	if err != nil {
		t.Fatal(err)
	}
	screen := string(data)
	fixture := newHerdrFixture(t, promptFixtureSchema(false))
	defer fixture.Close()
	task646Pane{before: screen, pending: screen, afterReturn: screen}.install(fixture)
	fixture.On("agent.list", func() any {
		return map[string]any{"agents": []any{map[string]any{"agent": "orch", "name": "orch", "label": "orch", "harness": "agy", "pane_id": "p1", "workspace_id": "w1", "cwd": "/work", "revision": 10, "agent_status": "idle"}}}
	})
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
		t.Fatalf("%d typing calls against the dialog", got)
	}
	line := strings.TrimSuffix(string(output), "\n")
	if strings.Contains(line, "\n") || !strings.Contains(line, "agy_quota_dialog") || !strings.Contains(line, "nothing was sent") {
		t.Fatalf("stderr=%q, want one line naming the dialog", output)
	}
	delivery, _, err := db.LatestDelivery(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if delivery.HerdrAcceptance != "" {
		t.Fatalf("delivery=%+v, want no acceptance recorded", delivery)
	}
}
