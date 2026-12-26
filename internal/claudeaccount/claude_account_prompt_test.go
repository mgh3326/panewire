package claudeaccount

import (
	"os"
	"strings"
	"testing"
)

// The fixtures are the two screens read from real panes, with every address,
// name and line of task text replaced; rows and glyphs are kept (hk 11019).
func screen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

const composer = "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n  ⏵⏵ bypass permissions on (shift+tab to cycle)\n"

func TestPromptShown(t *testing.T) {
	dialog, notice := screen(t, "dialog.screen"), screen(t, "notice.screen")
	// The rows of the dialog from its rule down, as a transcript would hold
	// them.
	rows := strings.Split(strings.TrimRight(dialog[strings.Index(dialog, "▔▔▔"):], "\n"), "\n")
	quoted := "⏺ The screen was:\n\n  " + strings.Join(rows, "\n  ") + "\n\n"
	noticeRow := "∷ This session belongs to another account, so nothing was sent. Send a message to choose which account to use."

	cases := []struct {
		name, screen string
		want         bool
	}{
		{"dialog", dialog, true},
		{"notice", notice, true},
		{"dialog with trailing spaces and CR", strings.ReplaceAll(dialog, "\n", "  \r\n"), true},
		{"dialog with other option wording", strings.ReplaceAll(dialog, "Exit Claude Code", "Leave"), true},
		{"dialog with another option selected", strings.ReplaceAll(strings.ReplaceAll(dialog, "❯ Exit", "  Exit"), "    Change", "  ❯ Change"), true},
		{"notice wrapped in a narrow pane", "⏺ done\n\n∷ This session belongs to another\n  account, so nothing was sent. Send a\n  message to choose.\n\n" + composer, true},
		{"notice above a titled divider", noticeRow + "\n\n\n─────────── a title ─\n❯ \n", true},

		{"dialog quoted in the transcript", quoted + composer, false},
		{"dialog quoted last on the screen", quoted, false},
		{"dialog rows at the left edge above a composer", strings.Join(rows, "\n") + "\n\n" + composer, false},
		{"dialog without its footer", strings.ReplaceAll(dialog, footer, "esc to close"), false},
		{"dialog without an option row", strings.ReplaceAll(dialog, "❯ Exit", "  Exit"), false},
		{"dialog rows out of order", "  " + title + "\n▔▔▔▔▔▔▔▔\n  ❯ Exit\n  " + footer + "\n", false},
		{"footer and title without a rule", "  " + title + "\n  ❯ Exit\n  " + footer + "\n", false},
		{"notice quoted in the transcript", "⏺ The row was:\n\n  " + noticeRow + "\n\n" + composer, false},
		{"notice with output below it", noticeRow + "\n\n⏺ Sent after the choice.\n\n" + composer, false},
		{"notice in a composer draft", "⏺ done\n\n────────────────\n❯ " + noticeRow + "\n────────────────\n", false},
		{"notice in a later draft line", "⏺ done\n\n────────────────\n❯ this is quoted:\n  " + noticeRow + "\n────────────────\n", false},
		{"notice in a tool result", "⏺ Bash(cat notes)\n  ⎿  " + noticeRow + "\n\n" + composer, false},
		{"notice as the last row", "⏺ done\n\n" + noticeRow + "\n", false},
		{"another ∷ row", "∷ Compacted\n\n" + composer, false},
		{"words only", "⏺ " + title + ", it said. " + footer + "\n\n" + composer, false},

		{"idle", "⏺ Done.\n\n✻ Worked for 3s\n\n" + composer, false},
		{"working", "⏺ Reading.\n\n✻ Cooking… (12s · esc to interrupt)\n\n" + composer, false},
		{"queued", "✻ Cooking… (esc to interrupt)\n\n  ❯ follow up\n\n" + composer + "  Press up to edit queued messages\n", false},
		{"empty", "", false},
		{"blank", "\n\n\n", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			if got := PromptShown(c.screen); got != c.want {
				t.Fatalf("PromptShown = %v, want %v\n%s", got, c.want, c.screen)
			}
		})
	}
}
