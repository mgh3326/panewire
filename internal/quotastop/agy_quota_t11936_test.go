package quotastop

import (
	"os"
	"strings"
	"testing"
	"time"
)

var (
	t11936Zone    = time.FixedZone("local", 9*60*60)
	t11936Now     = time.Date(2026, 12, 30, 12, 38, 0, 0, t11936Zone)
	t11936Reset   = time.Date(2027, 1, 6, 12, 7, 0, 0, t11936Zone).UTC()
	t11936Screens = []string{"agy_limit_dialog_leftover_edits", "agy_limit_dialog_login_retry"}
)

const (
	t11936Warning  = "⚠ You've reached your Antigravity Starter Quota limit. Resets Jan 6 at 12:07 PM.\n"
	t11936Advert   = "Google AI Plus users receive the minimum base limits on Antigravity. You can upgrade to Google AI Pro or above to\nreceive higher rate limits.\nUpgrade your plan:\nhttps://antigravity.google/g1-upgrade?utm_campaign=argon_cli_limit\nError ID: 00000000-0000-0000-0000-000000000000-1\n"
	t11936Rule     = "────────────────────────────────────────\n"
	t11936Composer = "\n" + t11936Rule + ">\n" + t11936Rule + "? for shortcuts                Gemini Helium · high\n"
)

func t11936Screen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("testdata/" + name + ".txt")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// t11936Closed is a captured screen with the dialog's rows cut, from its head
// row (or the footer row above it) through the "Keyboard:" row.
func t11936Closed(t *testing.T, screen, from string) string {
	t.Helper()
	start := strings.Index(screen, "\n"+from)
	key := strings.Index(screen, "\nKeyboard:")
	if start < 0 || key < start {
		t.Fatalf("no dialog from %q", from)
	}
	return screen[:start] + screen[key+1+strings.Index(screen[key+1:], "\n"):]
}

func TestAgyCapturedDialog_t11936(t *testing.T) {
	want := Stop{Pool: "agy", Window: "7d", Reset: t11936Reset, Choice: true}
	for _, name := range t11936Screens {
		t.Run(name, func(t *testing.T) {
			screen := t11936Screen(t, name)
			for _, s := range []string{screen, strings.ReplaceAll(screen, "\n", "\r\n")} {
				if got, ok := ClassifyAgent(s, "agy", t11936Now, t11936Zone); !ok || got != want {
					t.Fatalf("stop=%+v ok=%t, want %+v", got, ok, want)
				}
			}
			if !AgyQuotaDialogShown("agy", screen) {
				t.Fatal("the open dialog is not guarded")
			}
		})
	}
}

func TestAgyClosedDialog_t11936(t *testing.T) {
	want := Stop{Pool: "agy", Window: "7d", Reset: t11936Reset}
	for _, name := range t11936Screens {
		for _, from := range []string{"Quota limit reached", "Antigravity CLI"} {
			t.Run(name+"/"+from, func(t *testing.T) {
				screen := t11936Closed(t, t11936Screen(t, name), from)
				if got, ok := ClassifyAgent(screen, "agy", t11936Now, t11936Zone); !ok || got != want {
					t.Fatalf("stop=%+v ok=%t, want %+v\n%s", got, ok, want, screen)
				}
				if AgyQuotaDialogShown("agy", screen) {
					t.Fatal("a closed dialog still refuses input")
				}
			})
		}
	}
}

func TestAgyNotAStop_t11936(t *testing.T) {
	full := t11936Screen(t, t11936Screens[0])
	closed := t11936Closed(t, full, "Quota limit reached")
	dialog := full[strings.Index(full, "Quota limit reached  ("):]
	indented := "  " + strings.ReplaceAll(strings.TrimRight(dialog, "\n"), "\n", "\n  ")
	for _, kind := range []string{"codex", "claude", "devin", ""} {
		for name, screen := range map[string]string{"dialog": full, "closed": closed} {
			if stop, ok := ClassifyAgent(screen, kind, t11936Now, t11936Zone); ok {
				t.Errorf("%s in a %q pane: stop=%+v", name, kind, stop)
			}
			if AgyQuotaDialogShown(kind, screen) {
				t.Errorf("%s in a %q pane is guarded", name, kind)
			}
		}
	}
	for _, tc := range []struct{ name, screen string }{
		{"quoted in an answer", "● Read(notes.md) (ctrl+o to expand)\n\n  The row reads:\n  " + t11936Warning + t11936Composer},
		{"quoted in a user turn", "> " + t11936Warning + t11936Composer},
		{"tool row after it", t11936Warning + t11936Advert + "\n● Ran (go test ./...) (ctrl+o to expand)\n" + t11936Composer},
		{"tool row directly under it", t11936Warning + "● Ran (go test ./...) (ctrl+o to expand)\n" + t11936Composer},
		{"answer after it", t11936Warning + t11936Advert + "\n  The tests pass.\n" + t11936Composer},
		{"answer directly under it", t11936Warning + t11936Advert + "  The tests pass.\n" + t11936Composer},
		{"user turn after it", t11936Warning + t11936Advert + "\n> continue\n" + t11936Composer},
		{"spinner after it", t11936Warning + t11936Advert + "\n⠋ Running tools\n" + t11936Composer},
		{"running footer", t11936Warning + t11936Advert + "\n" + t11936Rule + ">\n" + t11936Rule + "   esc to cancel\n"},
		{"draft in the composer", t11936Warning + t11936Advert + "\n" + t11936Rule + "> continue\n" + t11936Rule},
		{"no composer", t11936Warning + t11936Advert},
		{"dialog then output", full + "\n● Ran (go test) (ctrl+o to expand)\n"},
		{"dialog quoted above the composer", "  The screen was:\n\n" + indented + "\n" + t11936Composer},
		{"dialog at the left edge above the composer", dialog + "\n" + t11936Composer},
	} {
		if stop, ok := ClassifyAgent(tc.screen, "agy", t11936Now, t11936Zone); ok {
			t.Errorf("%s: stop=%+v\n%s", tc.name, stop, tc.screen)
		}
		if AgyQuotaDialogShown("agy", tc.screen) && !strings.HasPrefix(tc.name, "dialog then output") {
			t.Errorf("%s: guarded", tc.name)
		}
	}
}

func TestAgyResetYear_t11936(t *testing.T) {
	screen := t11936Warning + t11936Advert + t11936Composer
	for _, tc := range []struct{ now, want time.Time }{
		{time.Date(2026, 12, 30, 12, 0, 0, 0, t11936Zone), t11936Reset},
		{time.Date(2027, 1, 5, 12, 0, 0, 0, t11936Zone), t11936Reset},
		// A passed reset still on the screen stays passed, not a year out.
		{time.Date(2027, 1, 6, 12, 7, 30, 0, t11936Zone), t11936Reset},
		{time.Date(2027, 1, 6, 12, 8, 0, 0, t11936Zone), t11936Reset},
	} {
		if got, ok := ClassifyAgent(screen, "agy", tc.now, t11936Zone); !ok || !got.Reset.Equal(tc.want) {
			t.Errorf("at %s: reset=%s ok=%t, want %s", tc.now, got.Reset, ok, tc.want)
		}
	}
}

func TestAgyResetText_t11936(t *testing.T) {
	full := t11936Screen(t, t11936Screens[1])
	wrapped := "⚠ You've reached your Antigravity Starter Quota limit. Resets Jan 6\nat 12:07 PM.\n" + t11936Advert + t11936Composer
	for _, tc := range []struct {
		name, screen string
		reset        time.Time
		choice       bool
	}{
		{"wrapped warning", wrapped, t11936Reset, false},
		{"unreadable warning", "⚠ You've reached your Antigravity Pro Quota limit. Resets in 6 days.\n" + t11936Composer, time.Time{}, false},
		{"wrapped dialog row", strings.Replace(full, "resets Jan 6 at 12:07 PM", "resets Jan 6 at\n  12:07 PM", 1), t11936Reset, true},
		{"unreadable dialog", strings.Replace(full, "resets Jan 6 at 12:07 PM", "resets in 6 days", 1), time.Time{}, true},
	} {
		got, ok := ClassifyAgent(tc.screen, "agy", t11936Now, t11936Zone)
		if !ok || got.Pool != "agy" || !got.Reset.Equal(tc.reset) || got.Choice != tc.choice {
			t.Errorf("%s: stop=%+v ok=%t, want reset=%s choice=%t", tc.name, got, ok, tc.reset, tc.choice)
		}
	}
}

// The guard is looser than the stop rule: a dialog cut by the read window or
// wrapped by a narrow pane still refuses.
func TestAgyDialogGuard_t11936(t *testing.T) {
	full := t11936Screen(t, t11936Screens[0])
	cut := full[strings.Index(full, "  Add AI credits"):]
	for name, screen := range map[string]string{
		"head scrolled off": cut,
		"wrapped head":      strings.Replace(full, "Quota limit reached  (", "Quota limit\nreached  (", 1),
		"moved selection":   strings.Replace(strings.Replace(full, "> Upgrade your plan", "  Upgrade your plan", 1), "  Not now", "> Not now", 1),
	} {
		if !AgyQuotaDialogShown("agy", screen) {
			t.Errorf("%s: not guarded\n%s", name, screen)
		}
	}
	if stop, ok := ClassifyAgent(strings.Replace(strings.Replace(full, "> Upgrade your plan", "  Upgrade your plan", 1), "  Not now", "> Not now", 1), "agy", t11936Now, t11936Zone); !ok || !stop.Choice {
		t.Errorf("moved selection: stop=%+v ok=%t", stop, ok)
	}
}

func TestAgyHerdrRuleNamesPool_t11936(t *testing.T) {
	got, basis, ok := Detect("unreadable", "agy", HerdrQuotaRule, DevinSessionEvidence{}, t11936Now, t11936Zone)
	if want := (Stop{Pool: "agy", Window: "7d"}); !ok || basis != BasisHerdr || got != want {
		t.Fatalf("stop=%+v basis=%s ok=%t", got, basis, ok)
	}
}
