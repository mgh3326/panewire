package quotastop

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

// hk 8475: the rows Claude draws below its continue footer are its status area
// (the statusline hook, the permission-mode row), not output. The five screens
// are the raw captures from the 2026-12-04 19:20-19:45Z stalls, verbatim under
// testdata (hk doc evidence/2026-12-05/pw-claude-usage-status-area).

var claudeStatusAreaFixtures = []string{
	"claude_usage_status_entry_ab.txt",
	"claude_usage_status_outcome_classes.txt",
	"claude_usage_status_board_approval.txt",
	"claude_usage_status_strategy_approve.txt",
	"claude_usage_status_signal_queue.txt",
}

// claudeStatusAreaFooter is the boxed footer with the permission-mode row after
// it: the usage row, its continue row, and Claude's own chrome below.
const claudeStatusAreaFooter = "  ⚠ Usage limit reached · limit resets 7:20am\n" +
	"    Continuing automatically at 7:20am · Esc to cancel · /usage-credits to continue now\n" +
	"  ⏵⏵ bypass permissions on (shift+tab to cycle)\n"

func claudeStatusAreaFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", name))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// The five verbatim screens are a claude stop with AutoContinue, reset at 7:20am
// Asia/Seoul (22:20Z) under now = 2026-12-04T19:20Z.
func TestClassifyClaudeStatusAreaVerbatimScreens(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	want := time.Date(2026, 12, 4, 22, 20, 0, 0, time.UTC)
	for _, name := range claudeStatusAreaFixtures {
		t.Run(name, func(t *testing.T) {
			got, ok := ClassifyAgent(claudeStatusAreaFixture(t, name), "claude", now, local)
			if !ok || got.Pool != "claude" || !got.Reset.Equal(want) || !got.AutoContinue || got.Choice {
				t.Fatalf("ClassifyAgent = (%+v, %v), want a claude AutoContinue stop reset %v", got, ok, want)
			}
		})
	}
}

// Output between the usage row and the prompt box still ends the stop. The
// footer that follows the box does not make that output chrome.
func TestClassifyClaudeStatusAreaOutputAboveBoxIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	const usageRow = "● Usage limit reached · set to continue automatically at 7:20am\n"
	const answer = "I completed the review.\n"
	for name, screen := range map[string]string{
		"answer above the box":                   usageRow + answer + claudeUsagePrompt,
		"answer above the box, then the footer":  usageRow + answer + claudeUsagePrompt + claudeStatusAreaFooter,
		"answer below the box, above the footer": usageRow + claudeUsagePrompt + answer + claudeStatusAreaFooter,
	} {
		if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
			t.Fatalf("%s: ClassifyAgent = %+v, want no stop", name, got)
		}
	}
}

// Without the continue footer under a boxed usage row, the rows below the box
// are output as before: a usage row above an ordinary prompt is still the stop,
// and a statusline below a boxed footer with no continue row is not chrome.
func TestClassifyClaudeStatusAreaWithoutContinueRowIsUnchanged(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	const statusline = "  [Opus 5.5] │ repo git:(main) │ job\n  Context ███████░░░ 74% │ Usage ⚠ Limit reached (resets in 3h 28m)\n"
	const footerNoContinue = "  ⚠ Usage limit reached · limit resets 7:20am\n"
	if got, ok := ClassifyAgent("● Usage limit reached · limit resets 7:20am · clau.de/wrap-up\n"+claudeUsagePrompt, "claude", now, local); !ok || got.AutoContinue {
		t.Fatalf("usage row above an ordinary prompt: ClassifyAgent = (%+v, %v), want a stop without AutoContinue", got, ok)
	}
	for name, screen := range map[string]string{
		"statusline under the usage row":         "● Usage limit reached · set to continue automatically at 7:20am\n" + claudeUsagePrompt + statusline,
		"statusline under a footer, no continue": footerNoContinue + claudeUsagePrompt + statusline,
	} {
		if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
			t.Fatalf("%s: ClassifyAgent = %+v, want no stop", name, got)
		}
	}
}

// A prompt-marked row below the status area is a user turn, not chrome: the
// stop ends, as a user turn after any other status row does.
func TestClassifyClaudeStatusAreaUserTurnBelowIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	screen := claudeStatusAreaFixture(t, "claude_usage_status_entry_ab.txt") + "❯ fix the build\n"
	if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
		t.Fatalf("user turn below the status area: ClassifyAgent = %+v, want no stop", got)
	}
}
