package panewire

import (
	"slices"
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

// codexIndentedRuleBrief is a brief whose own rule row is drawn as an indented
// continuation row inside the composer. Only a column-0 rule ends the composer.
const codexIndentedRuleBrief = "first line\n────────────────\nremaining instructions"

const codexIndentedRuleComposer = "› first line\n  ────────────────\n  remaining instructions"

func codexBriefComposerScreen(divider bool) string {
	base := codexDesktopScreen
	if divider {
		base = codexM1BScreen
	}
	return strings.Replace(base, "› Ask Codex to do anything", codexIndentedRuleComposer, 1)
}

func TestCodexPromptComposerIndentedRule(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
		divider      bool
	}{
		{"dividers", codexBriefComposerScreen(true), true},
		{"no dividers", codexBriefComposerScreen(false), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lines := strings.Split(tc.screen, "\n")
			top, end, ok := promptComposer("codex", lines)
			if !ok || lines[top] != "› first line" {
				t.Fatalf("promptComposer = (%d, %d, %v), top row %q", top, end, ok, lines[top])
			}
			remaining := slices.Index(lines, "  remaining instructions")
			if remaining < 0 || remaining >= end {
				t.Fatalf("promptComposer end %d stops before the remaining instructions row %d: %q", end, remaining, lines[top:end])
			}
			if body := strings.Join(lines[top:end], "\n"); !strings.Contains(compactWhitespace(body), compactWhitespace(codexIndentedRuleBrief)) {
				t.Fatalf("promptComposer composer lost the brief: %q", body)
			}
			if tc.divider && (end == len(lines) || !strings.HasPrefix(lines[end], "─")) {
				t.Fatalf("promptComposer end %d is not the column-0 bottom rule: %q", end, lines[end])
			}
		})
	}
}

func TestCodexComposerStateIndentedRule(t *testing.T) {
	for _, tc := range []struct {
		name, screen string
	}{
		{"dividers", codexBriefComposerScreen(true)},
		{"no dividers", codexBriefComposerScreen(false)},
		{"draft starting with an indented rule", "› Ask Codex to do anything\n  ────────────────\n  remaining instructions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeCodexComposerState(tc.screen); got != nodeComposerHasText {
				t.Fatalf("nodeCodexComposerState = %q, want %q", got, nodeComposerHasText)
			}
		})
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
