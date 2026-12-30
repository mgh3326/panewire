package quotastop

import (
	"os"
	"strings"
	"testing"
	"time"
)

const (
	bannerPrefix  = "✘ Retry failed after 1 attempts: "
	bannerCredit  = "400 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=invalid_request_error param=BAD_REQUEST)"
	bannerRequest = "raw-http-request=/home/user/.omp/logs/request.json"
	bannerDismiss = "Dismissed when you send your next message."
	bannerFooter  = "                                                        📨 BRIEF: Read the example brief\n" +
		" π > ◒ DeepSeek V4.1 Flash > 🌳 …example/project-checkout > ⑂ detached > $0.20 ▶─⇲┄┄┄┄┄┄38%───┃──────1M─\n" +
		"╰─\n"
)

var bannerRule = strings.Repeat("─", 119)

// ompBannerScreen draws omp's pinned error banner around the given message
// rows, as omp indents them, over the label row and the editor's status line.
func ompBannerScreen(rows ...string) string {
	return "earlier output\n" + bannerRule + "\n " + strings.Join(rows, "\n   ") + "\n " + bannerDismiss + "\n" + bannerRule + "\n\n" + bannerFooter
}

// assertBanner checks both readers against one screen. A zero reset with
// stop true is a credit rejection; a set reset is a window limit.
func assertBanner(t *testing.T, screen string, stop bool, reset time.Time) {
	t.Helper()
	now := time.Date(2026, 11, 18, 4, 56, 0, 0, time.UTC)
	got, ok := ClassifyAgent(screen, "omp", now, time.UTC)
	credit := stop && reset.IsZero()
	switch {
	case ok != stop:
		t.Fatalf("ClassifyAgent = (%+v, %t), want stop=%t\n%s", got, ok, stop, screen)
	case stop && (got.Pool != "commandcode" || !got.Reset.Equal(reset)):
		t.Fatalf("ClassifyAgent = %+v, want commandcode resetting %v\n%s", got, reset, screen)
	case credit && !got.CreditExhaustedAt.Equal(now), !credit && !got.CreditExhaustedAt.IsZero():
		t.Fatalf("ClassifyAgent = %+v, want CreditExhaustedAt set only for a credit rejection\n%s", got, screen)
	}
	if pool, ok := CreditExhausted(screen); ok != credit || ok && pool != "commandcode" {
		t.Fatalf("CreditExhausted = (%q, %t), want commandcode credit=%t\n%s", pool, ok, credit, screen)
	}
}

func readBannerFixture(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile("../../testdata/quota-stop/omp-commandcode-credit-banner-2026-12-30.txt")
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// hk 11975: the live screen of omp's pinned error banner is a Command Code
// credit stop.
func TestCommandcodeCreditBannerScreen(t *testing.T) {
	assertBanner(t, readBannerFixture(t), true, time.Time{})
}

// The banner wraps at the pane width: every word boundary of the refusal,
// its retry prefix included, and of the rows under it is recognised, for the
// credit rejection and for the window limit. The window-limit banner is
// inferred from the credit one; no live screen of it exists.
func TestCommandcodeBannerWrapsAtEveryWord(t *testing.T) {
	for _, tc := range []struct {
		name, message string
		reset         time.Time
	}{
		{"credit", bannerCredit, time.Time{}},
		{"window limit", strings.TrimPrefix(commandcodeLimitRow, "Error: "), commandcodeLimitReset},
	} {
		words := strings.Fields(bannerPrefix + tc.message)
		for split := 1; split < len(words); split++ {
			head, rest := strings.Join(words[:split], " "), strings.Join(words[split:], " ")
			t.Run(tc.name+" before "+words[split], func(t *testing.T) {
				assertBanner(t, ompBannerScreen(head, rest, bannerRequest), true, tc.reset)
				assertBanner(t, ompBannerScreen(head, rest), true, tc.reset)
			})
		}
		t.Run(tc.name+" one word a row", func(t *testing.T) {
			rows := append(append([]string{words[0] + " " + words[1]}, words[2:]...), bannerRequest)
			assertBanner(t, ompBannerScreen(rows...), true, tc.reset)
		})
		t.Run(tc.name+" wrapped path and closing row", func(t *testing.T) {
			screen := ompBannerScreen(bannerPrefix+tc.message, "raw-http-request=/home/user/.omp/logs/", "request.json")
			assertBanner(t, strings.Replace(screen, "send your next", "send your\n next", 1), true, tc.reset)
		})
		t.Run(tc.name+" without the closing row", func(t *testing.T) {
			assertBanner(t, bannerPrefix+tc.message+"\n"+bannerRequest+"\n", true, tc.reset)
		})
	}
}

// A narrow pane cuts the banner off after four rows and says how many it hid.
func TestCommandcodeBannerCutOff(t *testing.T) {
	const hint = "… +2 more lines (ctrl+o to expand)"
	t.Run("credit", func(t *testing.T) {
		assertBanner(t, ompBannerScreen(bannerPrefix+"400 You have insufficient", "credits to make this request. Please", "purchase more credits to continue", "using the service.", hint), true, time.Time{})
	})
	t.Run("window limit", func(t *testing.T) {
		assertBanner(t, ompBannerScreen(bannerPrefix+"429 You've reached your", "5-hour usage limit for your plan.", "Your limit resets at", "2026-11-18T08:31:56.856Z. Please wait", hint), true, commandcodeLimitReset)
	})
}

// The session title is free text: what it says names no pool.
func TestCommandcodeBannerIgnoresTheTitle(t *testing.T) {
	for _, title := range []string{"Fix reached free model rate limit", "credit balance is too low", "Retry in 5 hours"} {
		t.Run(title, func(t *testing.T) {
			assertBanner(t, strings.Replace(readBannerFixture(t), "📨 BRIEF: Read the example brief", title, 1), true, time.Time{})
		})
	}
}

func TestCommandcodeBannerNotAStop(t *testing.T) {
	fixture := readBannerFixture(t)
	closing := strings.LastIndex(fixture, "───\n") + len("───\n")
	below := func(row string) string { return fixture[:closing] + row + "\n" + fixture[closing:] }
	row := bannerPrefix + bannerCredit
	rows := strings.Split(fixture, "\n")
	for i := range rows {
		if strings.Contains(rows[i], "📨") {
			rows[i] = " I will retry with a smaller prompt."
		}
	}
	onTitleRow := strings.Join(rows, "\n")
	for _, tc := range []struct{ name, screen string }{
		{"ordinary output below the banner", below(" I will retry with a smaller prompt.")},
		{"ordinary output at the end", fixture + " I will retry with a smaller prompt.\n"},
		{"ordinary output directly above the status line", onTitleRow},
		{"user turn below the banner", below("❯ please continue")},
		{"user turn under a bare row", row + "\n❯ please continue\n"},
		{"quoted inside an answer", " The pane showed \"" + row + "\" and stopped.\n\n" + bannerFooter},
		{"quoted on its own rows inside an answer", " The pane showed:\n " + row + "\n " + bannerDismiss + "\n Credits are back now.\n\n" + bannerFooter},
		{"quoted inside a tool output box", "╭─── cat screen.txt ───╮\n│ " + row + " │\n│ " + bannerDismiss + " │\n╰──────────────────────╯\n\n" + bannerFooter},
		{"another error", ompBannerScreen(bannerPrefix+"500 "+strings.TrimPrefix(bannerCredit, "400 "), bannerRequest)},
		{"another error that names a limit", ompBannerScreen(bannerPrefix+"500 reached free model rate limit", bannerRequest)},
		{"no status number", ompBannerScreen(bannerPrefix+strings.TrimPrefix(bannerCredit, "400 "), bannerRequest)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assertBanner(t, tc.screen, false, time.Time{})
		})
	}
}
