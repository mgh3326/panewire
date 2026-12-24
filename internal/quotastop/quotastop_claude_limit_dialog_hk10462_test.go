package quotastop

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 10462: Claude Code 2.1.358 draws a limit as the limit row, a limit-reset
// offer and a dialog under a "▔" rule. The fixtures are four captures of
// 2026-12-24, verbatim from the limit row down; the transcript above it is
// neutral filler of the same shape.
var claudeLimitDialogFixtures = []string{
	"after_tool_row",
	"under_user_turn",
	"after_reply",
	"comma_reset",
}

var (
	claudeLimitDialogNow   = time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	claudeLimitDialogReset = time.Date(2026, 12, 26, 17, 0, 0, 0, time.UTC)
)

const (
	// The corner is "⎿", a space and a no-break space, as captured.
	claudeDialogLimit = "  ⎿ \u00a0You've hit your weekly limit · resets Dec 27 at 2am (Asia/Seoul)\n"
	claudeDialogOffer = "     You have a limit reset to use by Dec 24: clau.de/reset\n"
	claudeDialogRule  = "▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔▔\n"
	claudeDialogAsk   = "  What do you want to do?\n\n"
	claudeDialogOne   = "  ❯ 1. Stop and wait for limit to reset\n"
	claudeDialogTwo   = "    2. Wait here, then continue automatically at Dec 27 at 2am\n"
	claudeDialogThree = "    3. Switch to usage credits\n"
	claudeDialogFour  = "    4. Upgrade your plan\n"
	claudeDialogClose = "\n  enter to confirm · esc to cancel\n"

	claudeDialogOptions = claudeDialogOne + claudeDialogTwo + claudeDialogThree + claudeDialogFour
	claudeDialogBody    = claudeDialogRule + claudeDialogAsk + claudeDialogOptions + claudeDialogClose
	claudeDialogScreen  = "⏺ Running the checks.\n" + claudeDialogLimit + claudeDialogOffer + claudeDialogBody
	claudeDialogPrompt  = "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"
)

func claudeLimitDialogFixture(t *testing.T, name string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "claude_limit_dialog_"+name+".txt"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestClassifyClaudeLimitDialogCaptures(t *testing.T) {
	for _, name := range claudeLimitDialogFixtures {
		t.Run(name, func(t *testing.T) {
			got, ok := ClassifyAgent(claudeLimitDialogFixture(t, name), "claude", claudeLimitDialogNow, time.UTC)
			if !ok {
				t.Fatal("not a quota stop")
			}
			if got.Pool != "claude" || !got.Choice || got.AutoContinue {
				t.Fatalf("stop = %+v, want pool claude, Choice, no AutoContinue", got)
			}
			if !got.Reset.Equal(claudeLimitDialogReset) {
				t.Fatalf("reset = %v, want %v", got.Reset, claudeLimitDialogReset)
			}
		})
	}
}

// The dialog can be dismissed: the limit row and the offer row then sit above
// the composer, and the stop has no dialog to choose in.
func TestClassifyClaudeLimitDialogDismissed(t *testing.T) {
	captured := claudeLimitDialogFixture(t, "after_tool_row")
	above, _, found := strings.Cut(captured, "▔")
	if !found {
		t.Fatal("fixture has no dialog rule")
	}
	for name, screen := range map[string]string{
		"captured rows then composer": above + claudeDialogPrompt,
		"limit row alone":             claudeDialogLimit + claudeDialogPrompt,
		"offer row then composer":     claudeDialogLimit + claudeDialogOffer + claudeDialogPrompt,
		"offer row ends the screen":   claudeDialogLimit + claudeDialogOffer,
	} {
		got, ok := ClassifyAgent(screen, "claude", claudeLimitDialogNow, time.UTC)
		if !ok {
			t.Fatalf("%s: not a quota stop", name)
		}
		if got.Pool != "claude" || got.Choice || got.AutoContinue || !got.Reset.Equal(claudeLimitDialogReset) {
			t.Fatalf("%s: stop = %+v, want pool claude, no Choice, reset %v", name, got, claudeLimitDialogReset)
		}
	}
}

func TestClassifyClaudeLimitDialogShapes(t *testing.T) {
	for name, screen := range map[string]string{
		"as captured": claudeDialogScreen,
		"no offer row": claudeDialogLimit + claudeDialogBody +
			"\n\n",
		"blank rows between the parts": claudeDialogLimit + claudeDialogOffer + "\n" + claudeDialogRule + "\n" + claudeDialogAsk +
			claudeDialogOne + "\n" + claudeDialogTwo + claudeDialogClose,
		"other option wording": claudeDialogLimit + claudeDialogRule + claudeDialogAsk +
			"    1. Sit tight\n  ❯ 2. Something new\n" + claudeDialogClose,
	} {
		got, ok := ClassifyAgent(screen, "claude", claudeLimitDialogNow, time.UTC)
		if !ok {
			t.Fatalf("%s: not a quota stop", name)
		}
		if got.Pool != "claude" || !got.Choice || got.AutoContinue || !got.Reset.Equal(claudeLimitDialogReset) {
			t.Fatalf("%s: stop = %+v, want a claude choice with reset %v", name, got, claudeLimitDialogReset)
		}
	}
}

func TestClassifyClaudeLimitDialogFailsClosed(t *testing.T) {
	head := claudeDialogLimit + claudeDialogOffer
	open := head + claudeDialogRule + claudeDialogAsk
	const output = "⏺ Carrying on with the next step.\n"
	for name, screen := range map[string]string{
		"no rule":     head + claudeDialogAsk + claudeDialogOptions + claudeDialogClose,
		"no question": head + claudeDialogRule + claudeDialogOptions + claudeDialogClose,
		"another row as question": head + claudeDialogRule + "  Do you want to proceed?\n" +
			claudeDialogOptions + claudeDialogClose,
		"no options":         open + claudeDialogClose,
		"no second option":   open + claudeDialogOne + claudeDialogThree + claudeDialogFour + claudeDialogClose,
		"no first option":    open + claudeDialogTwo + claudeDialogThree + claudeDialogClose,
		"no selected option": open + strings.Replace(claudeDialogOptions, "❯", " ", 1) + claudeDialogClose,
		"two selected options": open + claudeDialogOne + "  ❯ 2. Wait here\n" +
			claudeDialogClose,
		"no closing row":           open + claudeDialogOptions,
		"options out of order":     open + claudeDialogOne + claudeDialogThree + claudeDialogTwo + claudeDialogClose,
		"question before the rule": head + claudeDialogAsk + claudeDialogRule + claudeDialogOptions + claudeDialogClose,
		"closing before options":   open + claudeDialogClose + claudeDialogOptions,
		"rule that is not ▔ only":  head + "▔▔▔ done ▔▔▔\n" + claudeDialogAsk + claudeDialogOptions + claudeDialogClose,
		"indented rule":            head + "  " + claudeDialogBody,
		"output under the limit":   claudeDialogLimit + output + claudeDialogBody,
		"output under the offer":   head + output + claudeDialogBody,
		"output under the rule":    head + claudeDialogRule + output + claudeDialogAsk + claudeDialogOptions + claudeDialogClose,
		"output between options":   open + claudeDialogOne + output + claudeDialogTwo + claudeDialogClose,
		"offer not directly under": claudeDialogLimit + "\n" + claudeDialogOffer + claudeDialogBody,
		"offer row twice":          head + claudeDialogOffer + claudeDialogBody,
		"output after the closing": claudeDialogScreen + output,
		"composer after closing":   claudeDialogScreen + claudeDialogPrompt,
		"rule after the closing":   claudeDialogScreen + "────────────────────\n",
		"user turn after closing":  claudeDialogScreen + "\n❯ continue\n",
		"limit quoted in that turn": claudeDialogScreen + "\n❯ the screen said:\n" +
			claudeDialogLimit + claudeDialogPrompt,
		"dialog quoted in an answer": "⏺ The pane showed this:\n" + claudeDialogLimit + claudeDialogOffer + claudeDialogBody +
			"\n⏺ So the job is stopped.\n" + claudeDialogPrompt,
		"dialog quoted under a turn": "❯ what does this mean?\n  It showed:\n" + claudeDialogLimit + claudeDialogOffer + claudeDialogBody +
			"\n⏺ It is a limit dialog.\n" + claudeDialogPrompt,
		"partial dialog under a turn": "❯ go on\n" + claudeDialogLimit + claudeDialogOffer + claudeDialogRule + claudeDialogAsk + claudeDialogOptions,
		"dialog without a limit row":  "⏺ Running the checks.\n" + claudeDialogBody,
	} {
		if got, ok := ClassifyAgent(screen, "claude", claudeLimitDialogNow, time.UTC); ok {
			t.Fatalf("%s: classified as a stop: %+v", name, got)
		}
	}
}

// A limit row after the dialog's closing row starts a new status, as any new
// limit row does.
func TestClassifyClaudeLimitDialogThenNewLimitRow(t *testing.T) {
	screen := claudeDialogScreen + "⏺ Carrying on.\n  ⎿  You've hit your session limit · resets Dec 24 at 9pm (Asia/Seoul)\n" + claudeDialogPrompt
	got, ok := ClassifyAgent(screen, "claude", claudeLimitDialogNow, time.UTC)
	want := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	if !ok || got.Choice || !got.Reset.Equal(want) {
		t.Fatalf("stop = %+v ok=%v, want the new row's reset %v and no Choice", got, ok, want)
	}
}

// The reset is the limit row's own. The offer row's date and a date in an
// option are never read, also when the limit row carries no readable reset.
func TestClassifyClaudeLimitDialogResetFromLimitRowOnly(t *testing.T) {
	option := claudeDialogOne + "    2. Your limit resets Jan 3 at 5am (Asia/Seoul)\n"
	dialog := claudeDialogRule + claudeDialogAsk + option + claudeDialogClose
	const bare = "  ⎿ \u00a0You've hit your weekly limit\n"
	for name, tc := range map[string]struct {
		screen string
		reset  time.Time
	}{
		"reset on the limit row":     {claudeDialogLimit + claudeDialogOffer + dialog, claudeLimitDialogReset},
		"no reset, with the dialog":  {bare + claudeDialogOffer + dialog, time.Time{}},
		"no reset, dialog dismissed": {bare + claudeDialogOffer + claudeDialogPrompt, time.Time{}},
	} {
		got, ok := ClassifyAgent(tc.screen, "claude", claudeLimitDialogNow, time.UTC)
		if !ok || got.Pool != "claude" {
			t.Fatalf("%s: stop = %+v ok=%v, want a claude stop", name, got, ok)
		}
		if !got.Reset.Equal(tc.reset) {
			t.Fatalf("%s: reset = %v, want %v", name, got.Reset, tc.reset)
		}
	}
}
