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
// footer variants of that shape are not covered here: a live footer is the
// current state and resets the block, as it did before the status-area rule.
func TestClassifyClaudeStatusAreaOutputAboveBoxIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	const usageRow = "● Usage limit reached · set to continue automatically at 7:20am\n"
	const answer = "I completed the review.\n"
	for name, screen := range map[string]string{
		"answer above the box": usageRow + answer + claudeUsagePrompt,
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

// hk 8475 review: a usage screen quoted in the transcript (an answer that shows
// one) is not Claude's live status area. The live composer drawn below it ends
// the stop, so a finished pane whose answer quotes a usage screen is no stop.
func TestClassifyClaudeStatusAreaQuotedScreenIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	screen := "I hit this screen earlier:\n" + claudeUsagePrompt + claudeStatusAreaFooter +
		"The pane has moved on.\n" + claudeUsagePrompt + "  [Opus 5.5] │ repo git:(main)\n"
	if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
		t.Fatalf("quoted usage screen then the live composer: ClassifyAgent = %+v, want no stop", got)
	}
}

// hk 8475 review: a transcript usage row, then output, then the composer and the
// live footer: the footer is the current state, so the stop stands as it did
// before the status-area rule.
func TestClassifyClaudeStatusAreaMonitorRowBeforeFooterIsStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	screen := "● Usage limit reached · set to continue automatically at 7:20am\n" +
		"● Monitor \"acceptance\" stream ended\n" +
		"  ⎿  You've hit your 5-hour limit · resets 7:20am (Asia/Seoul)\n" +
		claudeUsagePrompt + claudeStatusAreaFooter
	got, ok := ClassifyAgent(screen, "claude", now, local)
	if !ok || got.Pool != "claude" || !got.AutoContinue {
		t.Fatalf("ClassifyAgent = (%+v, %v), want a claude AutoContinue stop", got, ok)
	}
}

// hk 8475 review: a statusline row below the continue row is chrome, not part of
// the stop, so a reset written there does not replace the footer's 7:20am.
func TestClassifyClaudeStatusAreaStatuslineResetIsIgnored(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	want := time.Date(2026, 12, 4, 22, 20, 0, 0, time.UTC)
	screen := claudeUsagePrompt + claudeStatusAreaFooter + "  weekly resets in 4 hours\n  Usage resets Dec 8, 3pm\n"
	got, ok := ClassifyAgent(screen, "claude", now, local)
	if !ok || !got.Reset.Equal(want) {
		t.Fatalf("ClassifyAgent = (%+v, %v), want reset %v from the footer", got, ok, want)
	}
}

// hk 8475 review (round 2): an older boxed footer stays on screen, then a later
// stop draws the composer above a new boxed usage footer and its continue row.
// The new footer is a new stop with its own reset, not chrome of the old one.
func TestClassifyClaudeStatusAreaNewStopAfterOldFooter(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	want := time.Date(2026, 12, 5, 0, 0, 0, 0, time.UTC) // 9:00am KST on 2026-12-05
	const newFooter = "  ⚠ Usage limit reached · limit resets 9:00am\n" +
		"    Continuing automatically at 9:00am · Esc to cancel · /usage-credits to continue now\n"
	screen := claudeUsagePrompt + claudeStatusAreaFooter + claudeUsagePrompt + newFooter
	got, ok := ClassifyAgent(screen, "claude", now, local)
	if !ok || !got.Reset.Equal(want) || !got.AutoContinue {
		t.Fatalf("ClassifyAgent = (%+v, %v), want the 9:00am AutoContinue stop reset %v", got, ok, want)
	}
}

// hk 8475 review (round 2): a statusline row that starts with a prompt glyph is
// the statusline's own first row under the continue footer, not typed input. It
// is chrome, so the stop stands as it did at base (where a single such row
// after the footer was no later output).
func TestClassifyClaudeStatusAreaPromptGlyphStatuslineRowIsChrome(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	want := time.Date(2026, 12, 4, 22, 20, 0, 0, time.UTC)
	const footer = "  ⚠ Usage limit reached · limit resets 7:20am\n" +
		"    Continuing automatically at 7:20am · Esc to cancel · /usage-credits to continue now\n"
	got, ok := ClassifyAgent(claudeUsagePrompt+footer+"  ❯ main · ctx 74%\n", "claude", now, local)
	if !ok || !got.Reset.Equal(want) || !got.AutoContinue {
		t.Fatalf("ClassifyAgent = (%+v, %v), want the 7:20am AutoContinue stop", got, ok)
	}
}

// hk 8475 review (round 3): the statusline is indented under the continue footer.
// Output that is flush-left after it (the transcript, a typed turn, a composer)
// is not the statusline, so the stop ends even with no composer after it: the
// pane has resumed.
func TestClassifyClaudeStatusAreaOutputUnderFooterIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	const footer = "  ⚠ Usage limit reached · limit resets 7:20am\n" +
		"    Continuing automatically at 7:20am · Esc to cancel · /usage-credits to continue now\n"
	for name, screen := range map[string]string{
		"output, no composer":       claudeUsagePrompt + footer + "⏺ Resumed, fixing the test now.\n",
		"typed turn then output":    claudeUsagePrompt + footer + "❯ continue\n⏺ Resumed, fixing the test now.\n",
		"composer after the footer": claudeUsagePrompt + footer + claudeUsagePrompt,
	} {
		if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
			t.Fatalf("%s: ClassifyAgent = %+v, want no stop", name, got)
		}
	}
}

// hk 8475 review (round 3): an indented prompt-led statusline row after another
// hook row is the statusline's, not typed input, so the stop stands.
func TestClassifyClaudeStatusAreaIndentedGlyphHookRowIsChrome(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	want := time.Date(2026, 12, 4, 22, 20, 0, 0, time.UTC)
	const footer = "  ⚠ Usage limit reached · limit resets 7:20am\n" +
		"    Continuing automatically at 7:20am · Esc to cancel · /usage-credits to continue now\n"
	got, ok := ClassifyAgent(claudeUsagePrompt+footer+"  [Opus 5.5] │ repo git:(main)\n  ❯ main · ctx 74%\n", "claude", now, local)
	if !ok || !got.Reset.Equal(want) || !got.AutoContinue {
		t.Fatalf("ClassifyAgent = (%+v, %v), want the 7:20am AutoContinue stop", got, ok)
	}
}

// hk 8475 review (round 4): a flush-left typed turn under the continue footer
// ends the status area, and the rows after it are a user turn's: a quoted limit
// row there is not a new stop (base read it as output).
func TestClassifyClaudeStatusAreaQuotedLimitAfterTypedTurnIsNoStop(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 4, 19, 20, 0, 0, time.UTC)
	const footer = "  ⚠ Usage limit reached · limit resets 7:20am\n" +
		"    Continuing automatically at 7:20am · Esc to cancel · /usage-credits to continue now\n"
	screen := claudeUsagePrompt + footer + "❯ explain this error:\n  Usage limit reached · limit resets 9:00am\n"
	if got, ok := ClassifyAgent(screen, "claude", now, local); ok {
		t.Fatalf("quoted limit after a typed turn: ClassifyAgent = %+v, want no stop", got)
	}
}

// The second evidence doc (evidence/2026-12-05/pw-claude-usage-status-area-2)
// adds three verbatim screens: a "Usage limit reached again" transcript row
// (⏺), a right-aligned "✔ Update installed" row above the composer, and Claude's
// feedback survey between the usage rows and the box. Each is a claude stop with
// AutoContinue reset 12:20pm Asia/Seoul (03:20Z), and the survey is not a choice.
func TestClassifyClaudeStatusAreaSecondEvidenceScreens(t *testing.T) {
	local := time.FixedZone("Asia/Seoul", 9*3600)
	now := time.Date(2026, 12, 5, 2, 0, 0, 0, time.UTC)
	want := time.Date(2026, 12, 5, 3, 20, 0, 0, time.UTC)
	for _, name := range []string{
		"claude_usage_status_again_board_approval.txt",
		"claude_usage_status_again_entry_ab.txt",
		"claude_usage_status_survey_outcome_classes.txt",
	} {
		t.Run(name, func(t *testing.T) {
			got, ok := ClassifyAgent(claudeStatusAreaFixture(t, name), "claude", now, local)
			if !ok || got.Pool != "claude" || !got.Reset.Equal(want) || !got.AutoContinue || got.Choice {
				t.Fatalf("ClassifyAgent = (%+v, %v), want a claude AutoContinue stop reset %v, not a choice", got, ok, want)
			}
		})
	}
}
