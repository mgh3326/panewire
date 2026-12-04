package quotastop

import (
	"testing"
	"time"
)

// hk 8445: Claude Code renders a usage limit as a transcript row and a footer
// above the prompt, and continues by itself at the reset. The rows below are
// the verbatim screen captured on 2026-12-04 (pane w8:p19).

const claudeUsageScreen = "● Usage limit reached · set to continue automatically at 9:10pm\n" +
	"✻ Crunched for 1m 30s · done 6:26 PM\n" +
	"  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n" +
	"    Continuing automatically at 9:10pm · Esc to cancel · /usage-credits to continue now\n"

// claudeUsagePrompt is the composer drawn under the footer.
const claudeUsagePrompt = "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"

func TestClassifyClaudeUsageLimitVerbatimScreen(t *testing.T) {
	// 2026-12-04 at 18:26 host-local: the reset 21:10 is later the same day.
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)
	want := time.Date(2026, 12, 4, 21, 10, 0, 0, local)
	for name, screen := range map[string]string{
		"transcript and footer":     claudeUsageScreen,
		"footer above the composer": "  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n    Continuing automatically at 9:10pm · Esc to cancel · /usage-credits to continue now\n" + claudeUsagePrompt,
		"transcript row alone":      "● Usage limit reached · set to continue automatically at 9:10pm\n" + claudeUsagePrompt,
		"footer without the chrome": "⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up",
		"footer with composer":      claudeUsageScreen + claudeUsagePrompt,
	} {
		got, ok := ClassifyAgent(screen, "claude", now, local)
		if !ok {
			t.Fatalf("%s: not a quota stop", name)
		}
		if got.Pool != "claude" {
			t.Fatalf("%s: pool = %q, want claude", name, got.Pool)
		}
		if !got.Reset.Equal(want.UTC()) {
			t.Fatalf("%s: reset = %v, want %v", name, got.Reset, want.UTC())
		}
		if got.Choice {
			t.Fatalf("%s: the \"/usage-credits\" hint made a usage stop a choice dialog", name)
		}
	}
}

// The continue row is what makes a pane self-continuing: the resume path must
// not type under it (AutoContinue). A footer without that row is still a stop,
// but nothing says Claude will continue, so the flag is clear.
func TestClassifyClaudeUsageLimitAutoContinueFlag(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)
	got, ok := Classify(claudeUsageScreen+claudeUsagePrompt, now, local)
	if !ok || !got.AutoContinue {
		t.Fatalf("verbatim screen: Classify = (%+v, %v), want AutoContinue", got, ok)
	}
	got, ok = Classify("  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n"+claudeUsagePrompt, now, local)
	if !ok || got.AutoContinue {
		t.Fatalf("footer without the continue row: Classify = (%+v, %v), want a stop with AutoContinue clear", got, ok)
	}
}

// A reset time already past today is tomorrow's, as the other clock parsers do.
func TestClassifyClaudeUsageLimitResetRollsToTomorrow(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 22, 0, 0, 0, local)
	got, ok := Classify(claudeUsageScreen, now, local)
	want := time.Date(2026, 12, 5, 21, 10, 0, 0, local).UTC()
	if !ok || !got.Reset.Equal(want) {
		t.Fatalf("Classify after 21:10 = (%+v, %v), want reset %v", got, ok, want)
	}
}

// The old Claude forms still classify as before.
func TestClassifyClaudeHitYourLimitStillMatches(t *testing.T) {
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, time.UTC)
	for _, screen := range []string{
		"You've hit your limit · resets Nov 1, 2am\n" + claudeUsagePrompt,
		"You've hit your session limit · resets 9pm (UTC)\n",
		"You've hit your weekly limit · resets Nov 1, 2am\n",
	} {
		got, ok := Classify(screen, now, time.UTC)
		if !ok || got.Pool != "claude" {
			t.Fatalf("Classify(%q) = (%+v, %v), want a claude stop", screen, got, ok)
		}
	}
}

// The usage phrase is matched only as a rendered row. In prose, mid-row, in a
// closed code block, or under an answer that follows it, it is not a stop.
func TestClassifyClaudeUsageLimitRejectsProseCodeAndOutput(t *testing.T) {
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, time.UTC)
	for name, screen := range map[string]string{
		"prose mid-row":            "The pane showed Usage limit reached · limit resets 9:10pm yesterday.\n" + claudeUsagePrompt,
		"code block around footer": "Here is the snippet:\n```\n  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n```\n" + claudeUsagePrompt,
		"answer after footer":      claudeUsageScreen + "I completed the review.\n" + claudeUsagePrompt,
		"phrase with no dot":       "Usage limit reached: limit resets 9:10pm\n" + claudeUsagePrompt,
	} {
		if got, ok := Classify(screen, now, time.UTC); ok {
			t.Fatalf("%s: Classify = %+v, want no stop", name, got)
		}
	}
}

// The footer's option menu is still a dialog: a choice makes the stop a choice,
// so no wait is decided for it.
func TestClassifyClaudeUsageLimitOptionMenuIsChoice(t *testing.T) {
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, time.UTC)
	screen := "  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n  Choose an option:\n  1. Wait until reset\n"
	got, ok := Classify(screen, now, time.UTC)
	if !ok || !got.Choice {
		t.Fatalf("option menu: Classify = (%+v, %v), want a choice stop", got, ok)
	}
}

// Claude writes an on-the-hour reset without minutes ("resets 9pm"), as the
// other fixtures in this package do. The continue row and the transcript row
// must both read it (mergewake, hk 8445).
func TestClassifyClaudeUsageLimitOnTheHourReset(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)
	want := time.Date(2026, 12, 4, 21, 0, 0, 0, local).UTC()
	footer := "  ⚠ Usage limit reached · limit resets 9pm · clau.de/wrap-up\n    Continuing automatically at 9pm · Esc to cancel · /usage-credits to continue now\n" + claudeUsagePrompt
	for name, screen := range map[string]string{
		"footer and continue row": footer,
		"transcript row alone":    "● Usage limit reached · set to continue automatically at 9pm\n" + claudeUsagePrompt,
	} {
		got, ok := ClassifyAgent(screen, "claude", now, local)
		if !ok || got.Pool != "claude" || !got.Reset.Equal(want) {
			t.Fatalf("%s: ClassifyAgent = (%+v, %v), want claude stop reset %v", name, got, ok, want)
		}
		if name == "footer and continue row" && !got.AutoContinue {
			t.Fatalf("%s: AutoContinue not set", name)
		}
	}
}

// mergewake (hk 8445, od-ab9cae1587): the transcript row alone, followed by
// Claude's turn-summary row, is the usage stop. The summary is chrome; output
// after it is not. The transcript row's own "set to continue automatically"
// marks AutoContinue, so a resume is still never typed into it.
func TestClassifyClaudeUsageLimitTranscriptRowWithTurnSummary(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)
	want := time.Date(2026, 12, 4, 21, 10, 0, 0, local).UTC()
	const transcript = "● Usage limit reached · set to continue automatically at 9:10pm\n✻ Crunched for 1m 30s · done 6:26 PM\n"

	got, ok := ClassifyAgent(transcript+claudeUsagePrompt, "claude", now, local)
	if !ok || got.Pool != "claude" || !got.Reset.Equal(want) || !got.AutoContinue {
		t.Fatalf("transcript and summary: ClassifyAgent = (%+v, %v), want a claude AutoContinue stop reset %v", got, ok, want)
	}
	if _, ok := ClassifyAgent(transcript+"I completed the review.\n"+claudeUsagePrompt, "claude", now, local); ok {
		t.Fatal("output after the turn summary was read as the usage stop")
	}
}

// mergewake (hk 8445): a reset written with its zone in parentheses ("resets
// 9pm (UTC)", the form the package fixtures use) is a UTC instant, not host
// time. On a UTC+9 host 9pm UTC is 21:00 UTC, not 21:00 local.
func TestClassifyClaudeUsageLimitParenthesisedZone(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)
	want := time.Date(2026, 12, 4, 21, 0, 0, 0, time.UTC)
	screen := "  ⚠ Usage limit reached · limit resets 9pm (UTC) · clau.de/wrap-up\n" + claudeUsagePrompt
	got, ok := ClassifyAgent(screen, "claude", now, local)
	if !ok || !got.Reset.Equal(want) {
		t.Fatalf("resets 9pm (UTC) on a UTC+9 host: ClassifyAgent = (%+v, %v), want reset %v", got, ok, want)
	}
}
