package quotastop

import (
	"strings"
	"testing"
	"time"
)

// bareBannerCredit is omp's banner for a final error it never retried.
const bareBannerCredit = "✘ " + bannerCredit

// paneTitleRow is bannerFooter's title row, the one directly above the status
// line.
var paneTitleRow, _, _ = strings.Cut(bannerFooter, "\n")

// ompPaneScreen is the pinned banner in a pane cols cells wide, with title as
// the row directly above the status line.
func ompPaneScreen(cols int, title string) string {
	screen := ompBannerScreen("✘ Retry failed after 1 attempts: 400 You have insufficient",
		"credits to make this request. Please purchase more credits to",
		"continue using the service. (type=invalid_request_error",
		"param=BAD_REQUEST)", bannerRequest)
	screen = strings.ReplaceAll(screen, bannerRule, strings.Repeat("─", cols))
	return strings.Replace(screen, paneTitleRow, title, 1)
}

// hk 11985 rule 1: the block omp's "Dismissed" row closes is read with or
// without the retry prefix.
func TestOMPBannerBareMessage(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		reset         time.Time
	}{
		{"credit", bannerCredit, time.Time{}},
		{"window limit", strings.TrimPrefix(commandcodeLimitRow, "Error: "), commandcodeLimitReset},
	} {
		for form, head := range map[string]string{"bare": "✘ ", "retried": bannerPrefix} {
			t.Run(tc.name+" "+form, func(t *testing.T) {
				assertBanner(t, ompBannerScreen(head+tc.message, bannerRequest), true, tc.reset)
				assertBanner(t, ompBannerScreen(head+tc.message), true, tc.reset)
			})
			words := strings.Fields(head + tc.message)
			for split := 2; split < len(words); split++ {
				t.Run(tc.name+" "+form+" before "+words[split], func(t *testing.T) {
					assertBanner(t, ompBannerScreen(strings.Join(words[:split], " "), strings.Join(words[split:], " ")), true, tc.reset)
				})
			}
		}
	}
}

// hk 11985 rules 1 and 4 on the captured screen: the same refusal never
// retried, and its title lengthened to end at the rule with an indent of 4.
func TestOMPBannerBareMessageScreen(t *testing.T) {
	bare := strings.Replace(readBannerFixture(t), "Retry failed after 1 attempts: ", "", 1)
	assertBanner(t, bare, true, time.Time{})
	long := strings.Repeat(" ", 4) + "📨 BRIEF: " + strings.Repeat("x", 105) // ends at column 119
	assertBanner(t, strings.Replace(bare, strings.Repeat(" ", 87)+"📨 BRIEF: Read the example brief", long, 1), true, time.Time{})
}

// hk 11985 rule 2: without the "Dismissed" row a bare "✘ " line is no banner.
func TestOMPBannerBareMessageUnclosed(t *testing.T) {
	unclosed := strings.Replace(ompBannerScreen(bareBannerCredit, bannerRequest), " "+bannerDismiss+"\n", "", 1)
	for _, tc := range []struct{ name, screen string }{
		{"between the rules", unclosed},
		{"bare row", bareBannerCredit + "\n"},
		{"bare row and path", bareBannerCredit + "\n" + bannerRequest + "\n"},
		{"over the status line", " " + bareBannerCredit + "\n\n" + bannerFooter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertBanner(t, tc.screen, false, time.Time{})
		})
	}
}

// hk 11985 rule 3: a bare message that is no known credit or window-limit text
// is no stop.
func TestOMPBannerBareOtherMessage(t *testing.T) {
	for _, message := range []string{
		"500 " + strings.TrimPrefix(bannerCredit, "400 "),
		strings.TrimPrefix(bannerCredit, "400 "),
		"400 The request is too long for this model. (type=invalid_request_error param=BAD_REQUEST)",
		"500 reached free model rate limit",
	} {
		t.Run(message, func(t *testing.T) {
			assertBanner(t, ompBannerScreen("✘ "+message, bannerRequest), false, time.Time{})
		})
	}
}

// hk 11985 rule 4: a row directly above the status line that ends at the
// banner rule's column is the title, however little it is indented. Columns
// are display cells: the emoji and Hangul take two, a combining mark none.
func TestOMPBannerTitleEndsAtTheRule(t *testing.T) {
	long := "📨 BRIEF: " + strings.Repeat("x", 63) // 73 cells
	for _, tc := range []struct{ name, title string }{
		{"73 cells in 80 columns", strings.Repeat(" ", 7) + long},
		{"no indent", "📨 BRIEF: " + strings.Repeat("x", 70)},
		{"wide characters", strings.Repeat(" ", 6) + "📨 " + strings.Repeat("예시", 17) + " ok"},
		{"combining marks", strings.Repeat(" ", 5) + strings.Repeat("e\u0301", 75)},
		{"readout on the same row", " ⚡ 42.1 tok/s" + strings.Repeat(" ", 20) + "📨 BRIEF: " + strings.Repeat("x", 36)},
		{"trailing blanks", strings.Repeat(" ", 7) + long + "   "},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertBanner(t, ompPaneScreen(80, tc.title), true, time.Time{})
		})
	}
}

// hk 11985 rule 5: a row at the title's place that does not end at the rule's
// column and is indented by less than 8 is ordinary output.
func TestOMPBannerTitleRowShortOfTheRule(t *testing.T) {
	long := "📨 BRIEF: " + strings.Repeat("x", 63) // 73 cells
	for _, tc := range []struct{ name, title string }{
		{"one cell short", strings.Repeat(" ", 6) + long},
		{"one cell past", strings.Repeat(" ", 7) + long + "x"},
		{"80 runes but 82 cells", strings.Repeat(" ", 7) + "📨📨" + strings.Repeat("x", 71)},
		{"ordinary output", " I will retry with a smaller prompt."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertBanner(t, ompPaneScreen(80, tc.title), false, time.Time{})
		})
	}
}

// hk 11985 rule 6: any other output below the banner cancels the stop, a row
// that happens to end at the rule's column included.
func TestOMPBannerOutputBelowStillCancels(t *testing.T) {
	full := " " + strings.Repeat("word ", 15) + "done" // 80 cells
	title := strings.Repeat(" ", 7) + "📨 BRIEF: " + strings.Repeat("x", 63)
	for _, tc := range []struct{ name, screen string }{
		{"full row above the title", ompPaneScreen(80, full+"\n"+title)},
		{"full row, then a blank row, above the title", ompPaneScreen(80, full+"\n\n"+title)},
		{"full row after the status line", ompPaneScreen(80, title) + full + "\n"},
		{"full row with no status line under it", strings.Replace(ompPaneScreen(80, full), " π > ", " > ", 1)},
		{"user turn above the title", ompPaneScreen(80, "❯ please continue\n"+title)},
		{"full row below a retried row that nothing closes", strings.Repeat("─", 80) + "\n " + bannerPrefix + bannerCredit + "\n\n" + full + "\n" + strings.SplitN(bannerFooter, "\n", 2)[1]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertBanner(t, tc.screen, false, time.Time{})
		})
	}
}
