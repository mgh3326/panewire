package quotastop

import (
	"os"
	"strings"
	"testing"
	"time"
)

const devinDailyGuidanceEndHK8566 = "   on-demand usage or turn on auto-reload.\n"

// The screens are copied verbatim from hk doc
// evidence/2026-12-08/pw-devin-daily-matrix.
func devinDailyMatrixScreenHK8566(t *testing.T, name string) string {
	t.Helper()
	screen, err := os.ReadFile("testdata/devin_daily_matrix/" + name + ".screen")
	if err != nil {
		t.Fatal(err)
	}
	return string(screen)
}

func TestDevinDailyQuotaMatrixHK8566(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		stop bool
	}{
		{"1-real", true},
		{"2-coderabbit", false},
		{"3-c3-trailing", true},
		{"3b-c3-complete-then-output", false},
		{"4-real-singlerow", true},
		{"4b-real-singlerow-wrapped", true},
		{"5-bullet", false},
		{"6-weekly-join", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, ok := ClassifyAgent(devinDailyMatrixScreenHK8566(t, tc.name), "devin", now, seoul)
			if ok != tc.stop {
				t.Fatalf("ClassifyAgent = (%+v, %v), want stop %v", got, ok, tc.stop)
			}
			if ok && (got.Pool != "devin" || !got.Reset.IsZero()) {
				t.Fatalf("ClassifyAgent = %+v, want pool devin with unknown reset", got)
			}
		})
	}
}

// A row after the banner's last guidance row is later output, so the screen is
// no stop. The "one row" cases are the variants where joining would change the
// result: nothing but the composer follows the extra row, so a classifier that
// joined it into the banner would report a stop. Screen 1's two-row form ends
// at the same row.
func TestDevinDailyQuotaBannerEndsAtLastGuidanceRowHK8566(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	for _, screenName := range []string{"1-real", "4-real-singlerow", "4b-real-singlerow-wrapped"} {
		screen := devinDailyMatrixScreenHK8566(t, screenName)
		end := strings.LastIndex(screen, devinDailyGuidanceEndHK8566)
		if end < 0 {
			t.Fatalf("%s: no last guidance row", screenName)
		}
		end += len(devinDailyGuidanceEndHK8566)
		for name, extra := range map[string]string{
			"one row":     "   unrelated assistant output\n",
			"more output": "   unrelated assistant output\n   more unrelated output\n",
		} {
			got, ok := ClassifyAgent(screen[:end]+extra+screen[end:], "devin", now, time.UTC)
			if ok {
				t.Errorf("%s, %s: ClassifyAgent = %+v, want no stop", screenName, name, got)
			}
		}
	}
}

func TestDevinDailyQuotaSingleRowBlockTextHK8566(t *testing.T) {
	block, ok := statusBlock(devinDailyMatrixScreenHK8566(t, "4-real-singlerow"))
	if !ok {
		t.Fatal("screen 4 has no status block")
	}
	status, _, _ := strings.Cut(block, "\n")
	const want = "▲ Quota exhausted — Your daily usage quota has been exhausted. Your ChatGPT plan pays for GPT models in Devin, not for Devin usage" +
		" quota. Switch to a GPT model to keep working on your plan, or visit https://app.devin.ai/settings/usage to purchase" +
		" on-demand usage or turn on auto-reload."
	if status != want {
		t.Fatalf("status = %q, want %q", status, want)
	}
}

// Only the banner's own words, indented and directly under it, continue a
// marked row that already holds the daily sentence. These screens are
// synthesised from screen 4; they were not captured.
func TestDevinDailyQuotaGuidanceIsKnownTextHK8566(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	screen := devinDailyMatrixScreenHK8566(t, "4-real-singlerow")
	for name, tc := range map[string]struct {
		old, new string
		stop     bool
	}{
		"wrapped inside a word":        {"turn on auto-reload.", "turn on auto-\n   reload.", true},
		"wrapped after the sentence":   {"exhausted. Your ChatGPT", "exhausted.\n   Your ChatGPT", true},
		"blank before the last row":    {"purchase\n", "purchase\n\n", false},
		"other text under the banner":  {"quota. Switch to a GPT model", "Finished processing the next item.", false},
		"flush-left guidance row":      {"\n   quota. Switch", "\nquota. Switch", false},
		"bulleted guidance row":        {"\n   quota. Switch", "\n   • quota. Switch", false},
		"other text on the marked row": {"Your ChatGPT plan pays", "Finished processing. Your ChatGPT plan pays", false},
	} {
		changed := strings.Replace(screen, tc.old, tc.new, 1)
		if changed == screen {
			t.Fatalf("%s: %q is not in screen 4", name, tc.old)
		}
		got, ok := ClassifyAgent(changed, "devin", now, time.UTC)
		if ok != tc.stop {
			t.Errorf("%s: ClassifyAgent = (%+v, %v), want stop %v", name, got, ok, tc.stop)
		}
	}
}

// Rows under a typed turn are not the banner's. Only a plain composer follows
// them here, so joining them would change the result.
func TestDevinDailyQuotaGuidanceUnderUserTurnIsNotJoinedHK8566(t *testing.T) {
	now := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	screen := devinDailyMatrixScreenHK8566(t, "4-real-singlerow")
	end := strings.Index(screen, devinDailyGuidanceEndHK8566)
	if end < 0 {
		t.Fatal("screen 4 has no last guidance row")
	}
	banner := screen[:end+len(devinDailyGuidanceEndHK8566)]
	changed := strings.Replace(banner, "\n   quota. Switch", "\n❭ typed message\n   quota. Switch", 1) +
		"\n──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" + devinHintFooterHK8555
	if got, ok := ClassifyAgent(changed, "devin", now, time.UTC); ok {
		t.Fatalf("ClassifyAgent = %+v, want no stop", got)
	}
}
