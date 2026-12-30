package panewire

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

func TestStallClaudeBackgroundShells(t *testing.T) {
	for _, tc := range []struct {
		name, fixture, harness string
		wantReason             string
		elapsed                time.Duration
		wantStall              bool
	}{
		{name: "done footer", fixture: "claude_background_shells_done.txt", harness: "claude", elapsed: 31 * time.Minute},
		{name: "manage footer", fixture: "claude_background_shells_manage.txt", harness: "claude", elapsed: 31 * time.Minute},
		{name: "single done footer", fixture: "claude_background_shells_single_done.txt", harness: "claude", elapsed: 31 * time.Minute},
		{name: "single manage footer", fixture: "claude_background_shells_single_manage.txt", harness: "claude", elapsed: 31 * time.Minute},
		{name: "manage with agents", fixture: "claude_background_shells_agents.txt", harness: "claude", elapsed: 31 * time.Minute},
		{name: "manage with agents past bound", fixture: "claude_background_shells_agents.txt", harness: "claude", elapsed: 6*time.Hour + time.Minute, wantStall: true, wantReason: "1 background shells still running for more than 6h"},
		{name: "six hour bound", fixture: "claude_background_shells_done.txt", harness: "claude", elapsed: 6*time.Hour + time.Minute, wantStall: true, wantReason: "2 background shells still running for more than 6h"},
		{name: "ordinary output", fixture: "claude_background_shells_output.txt", harness: "claude", elapsed: 31 * time.Minute, wantStall: true},
		{name: "numeric footer text", fixture: "claude_background_shells_numeric.txt", harness: "claude", elapsed: 31 * time.Minute, wantStall: true},
		{name: "codex footer", fixture: "claude_background_shells_done.txt", harness: "codex", elapsed: 31 * time.Minute, wantStall: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newRoleStopRig(t, "implementer", time.Hour, `{"tasks":[{"priority":1,"expected":"4h","refs":{"job_id":"job-active"}}]}`)
			stallSafetyWatcherJournal(t, rig)
			m, err := newStallSafetyManager(rig.q, rig.manager, 30*time.Minute)
			if err != nil {
				t.Fatal(err)
			}
			m.busy = func(context.Context, HubActiveJob, HerdrAgentState) (bool, error) { return false, nil }
			var logOutput bytes.Buffer
			m.logger = slog.New(slog.NewTextHandler(&logOutput, nil))
			screenBytes, err := os.ReadFile("testdata/" + tc.fixture)
			if err != nil {
				t.Fatal(err)
			}
			screen := string(screenBytes)
			m.read = func(context.Context, string) (string, error) { return screen, nil }
			m.explain = func(context.Context, string) (string, error) { return `{"agent":"codex"}`, nil }
			m.record = func(context.Context, string, string, string) error { return nil }
			var detectedScreen string
			m.detect = func(ctx context.Context, _ string, _ HerdrAgentState, screen, _ string, _ time.Time) (quotastop.Stop, bool) {
				detectedScreen = screen
				if _, ok := ctx.Deadline(); !ok {
					t.Error("stall quota detection lost its bounded context")
				}
				return quotastop.Stop{}, false
			}
			rig.q.hk.note = func(context.Context, string, string, string) error { return nil }
			rig.observe("idle", 1, rig.now)
			agent := HerdrAgentState{PaneID: "workspace:pane-1", WorkspaceID: "workspace", Label: "worker-synthetic", Status: "idle", Harness: tc.harness}
			for _, at := range []time.Time{rig.now, rig.now.Add(tc.elapsed)} {
				if err := m.scan(context.Background(), []HerdrAgentState{agent}, at); err != nil {
					t.Fatal(err)
				}
			}
			gotStall := len(rig.owner) > 0
			if gotStall != tc.wantStall {
				t.Fatalf("stall events=%v, wantStall=%v", rig.owner, tc.wantStall)
			}
			if !tc.wantStall && !strings.Contains(logOutput.String(), `reason=background_shells`) {
				t.Fatalf("kept scan did not record background_shells: %s", logOutput.String())
			}
			if tc.wantStall && tc.elapsed > stallBackgroundShellLimit {
				if strings.Contains(detectedScreen, "[stall reason:") {
					t.Fatalf("synthetic stall evidence reached quota classification: %q", detectedScreen)
				}
				if !strings.Contains(rig.owner[0].Text, tc.wantReason) {
					t.Fatalf("stall reason does not name shells: %q", rig.owner[0].Text)
				}
			}
		})
	}
}

func TestClaudeRunningShellsMarkers(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
		wantCount    int
		wantFound    bool
	}{
		{name: "singular done footer", screen: "✻ Baked for 34s · done 2:17 AM · 1 shell still running\n❯", wantCount: 1, wantFound: true},
		{name: "singular manage footer", screen: "⏵⏵ bypass permissions on · PR #1048 · 1 shell · ↓ to manage", wantCount: 1, wantFound: true},
		{name: "background agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 1 shell · ← 2 agents · ↓ to manage", wantCount: 1, wantFound: true},
		{name: "single agent", screen: "  ⏵⏵ bypass permissions on · PR #10 · 1 shell · ← 1 agent · ↓ to manage", wantCount: 1, wantFound: true},
		{name: "multiple shells with agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 2 shells · ← 2 agents · ↓ to manage", wantCount: 2, wantFound: true},
		{name: "interrupt after agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 1 shell · ← 2 agents · esc to interrupt · ↓ to manage"},
		{name: "zero shells with agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 0 shells · ← 2 agents · ↓ to manage"},
		{name: "zero agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 1 shell · ← 0 agents · ↓ to manage"},
		{name: "free text before agents", screen: "  ⏵⏵ bypass permissions on · PR #10 · 1 shell · some text · ← 2 agents · ↓ to manage"},
		{name: "agents without shells", screen: "  ⏵⏵ bypass permissions on · PR #10 · ← 2 agents · ↓ to manage"},
		{name: "plural done footer", screen: "✻ Churned for 2m 9s · done 1:25 PM · 2 shells still running\n❯", wantCount: 2, wantFound: true},
		{name: "plural manage footer", screen: "⏵⏵ bypass permissions on · PR #1003 · 2 shells · ↓ to manage\n❯", wantCount: 2, wantFound: true},
		{name: "zero shells manage footer", screen: "⏵⏵ bypass permissions on · PR #1003 · 0 shells · ↓ to manage\n❯"},
		{name: "zero shells done footer", screen: "✻ Done · 0 shells still running\n❯"},
		{name: "singular without manage hint", screen: "✻ Done · 1 shell\n❯"},
		{name: "singular interrupt footer", screen: "⏵⏵ bypass permissions on · PR #1048 · 1 shell · esc to interrupt · ↓ to manage\n❯"},
		{name: "singular marker above bottom rows", screen: "✻ Baked · 1 shell still running\none\ntwo\nthree\n❯"},
		{name: "singular prose without separator", screen: "1 shell still running\n❯"},
		{name: "singular word without marker tail", screen: "I saw · 1 shells in the log\n❯"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			count, found := claudeRunningShells(tc.screen)
			if count != tc.wantCount || found != tc.wantFound {
				t.Fatalf("claudeRunningShells() = (%d, %v), want (%d, %v)", count, found, tc.wantCount, tc.wantFound)
			}
		})
	}
}
