package panewire

import (
	"strings"
	"testing"
)

const codexRule = "───────────────────────────────────────────────────────────────────────────────────────────────────────────────────────"

const codexM1BScreen = "  >_ OpenAI Codex (v0.177.4)\n" +
	"     ~/work/factortrail.fthk8883-chart-direct\n" +
	"  permissions: YOLO mode\n" +
	codexRule + "\n" +
	"› Ask Codex to do anything\n" +
	codexRule + "\n" +
	"  GPT-6.2-Sol medium · ~/work/factortrail.fthk8883-chart-direct\n" +
	"  ← for agents · ? for shortcuts                                                             ⚠ 3 warnings · f2 to view"

const codexDesktopScreen = "  >_ OpenAI Codex (v0.177.4)\n" +
	"     ~/work/factortrail.fthk8883-chart-direct\n" +
	"  permissions: YOLO mode\n" +
	"› Ask Codex to do anything\n" +
	"  GPT-6.2-Sol medium · ~/work/factortrail.fthk8883-chart-direct\n" +
	"  ← for agents · ? for shortcuts                                                             ⚠ 3 warnings · f2 to view"

func TestCodexPromptComposerEndsAtRule(t *testing.T) {
	lines := strings.Split(codexM1BScreen, "\n")
	top, end, ok := promptComposer("codex", lines)
	if !ok || strings.Join(lines[top:end], "\n") != "› Ask Codex to do anything" {
		t.Fatalf("promptComposer = (%d, %d, %v), text %q", top, end, ok, strings.Join(lines[top:end], "\n"))
	}
}

func TestCodexRuleComposerState(t *testing.T) {
	queue := "• Queued follow-up inputs\n  ↳ queued message\n" + codexRule + "\n" + codexM1BScreen[strings.Index(codexM1BScreen, "› Ask"):]
	typed := strings.Replace(codexM1BScreen, "› Ask Codex to do anything", "› hello", 1)
	for _, tc := range []struct {
		name, screen, want string
	}{
		{"m1b empty", codexM1BScreen, nodeComposerEmpty},
		{"typed", typed, nodeComposerHasText},
		{"queued", queue, nodeComposerHasText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeCodexComposerState(tc.screen); got != tc.want {
				t.Fatalf("nodeCodexComposerState = %q, want %q", got, tc.want)
			}
		})
	}
}
