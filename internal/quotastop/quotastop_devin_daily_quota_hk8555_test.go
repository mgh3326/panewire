package quotastop

import (
	"os"
	"strings"
	"testing"
	"time"
)

const devinHintFooterHK8555 = "DeepSeek V4.1 Flash High · bypass                                      ctrl+o to expand edits\n"

func TestClassifyDevinDailyQuotaCapturedScreenHK8555(t *testing.T) {
	screen, err := os.ReadFile("testdata/devin_daily_quota_hk8555.txt")
	if err != nil {
		t.Fatal(err)
	}
	got, ok := ClassifyAgent(string(screen), "devin", time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC), time.UTC)
	if !ok || got.Pool != "devin" || !got.Reset.IsZero() {
		t.Fatalf("ClassifyAgent(captured screen) = (%+v, %v), want devin stop with unknown reset", got, ok)
	}
}

func TestClassifyDevinDailyQuotaWithGaugeFooterHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	screen := "▲ Quota exhausted — Your daily usage quota has been exhausted\n" +
		"──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" +
		"DeepSeek V4.1 Flash High · bypass Context: 76k / 1.0M tokens (7%)\n"
	got, ok := Classify(screen, now, time.UTC)
	if !ok || got.Pool != "devin" || !got.Reset.IsZero() {
		t.Fatalf("Classify(daily quota with gauge footer) = (%+v, %v), want devin stop with unknown reset", got, ok)
	}
}

func TestClassifyDevinDailyQuotaWrappedBannerHK8558(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	fixture, err := os.ReadFile("testdata/devin_daily_quota_hk8555.txt")
	if err != nil {
		t.Fatal(err)
	}
	for name, wrap := range map[string][2]string{
		"after has been":         {"▲ Quota exhausted — Your daily usage quota has been", "exhausted."},
		"after Your daily usage": {"▲ Quota exhausted — Your daily usage", "quota has been exhausted."},
	} {
		t.Run(name, func(t *testing.T) {
			// This narrow-terminal wrap is synthesised from review r4821801193; it was not captured.
			screen := devinDailyQuotaFixtureWithWrappedLastBanner(t, string(fixture), wrap[0], wrap[1])
			got, ok := ClassifyAgent(screen, "devin", now, time.UTC)
			if !ok || got.Pool != "devin" || !got.Reset.IsZero() {
				t.Fatalf("ClassifyAgent(wrapped daily quota) = (%+v, %v), want devin stop with unknown reset", got, ok)
			}
		})
	}
}

func TestWrappedDevinDailyQuotaInsideOutputIsNotStopHK8558(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	fixture, err := os.ReadFile("testdata/devin_daily_quota_hk8555.txt")
	if err != nil {
		t.Fatal(err)
	}
	chrome := devinDailyQuotaFixtureChrome(t, string(fixture))
	for name, screen := range map[string]string{
		"unmarked assistant output":  "Quota exhausted — Your daily usage\n    quota has been exhausted.\n" + chrome,
		"marked earlier output":      "▲ Quota exhausted — Your daily usage\n    quota has been exhausted.\nordinary assistant output\n" + chrome,
		"bullet before Devin marker": "• ▲ Quota exhausted — Your daily usage\n    quota has been exhausted.\n" + chrome,
		"bullet after user turn":     "❭ run\n\n• ▲ Quota exhausted — Your daily usage\n    quota has been exhausted.\n" + chrome,
	} {
		if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
			t.Errorf("%s: ClassifyAgent = %+v, want no stop", name, got)
		}
	}
}

func TestDevinDailyQuotaStopsAcceptingIndentedOutputAfterSentenceHK8558(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	composer := "──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" + devinHintFooterHK8555
	for name, banner := range map[string]string{
		"complete on first row":           "▲ Quota exhausted — Your daily usage quota has been exhausted\n",
		"wrapped after Your daily usage":  "▲ Quota exhausted — Your daily usage\n    quota has been exhausted.\n",
		"wrapped after has been":          "▲ Quota exhausted — Your daily usage quota has been\n    exhausted.\n",
		"trailing text on completion row": "▲ Quota exhausted — Your daily usage\n    quota has been exhausted. unrelated\n    more unrelated output\n",
	} {
		screen := banner + "    unrelated assistant output\n" + composer
		if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
			t.Errorf("%s: ClassifyAgent = %+v, want no stop after later output", name, got)
		}
	}
}

func TestDevinDailyPrefixDoesNotJoinWeeklyQuotaSentenceHK8558(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	screen := "▲ Quota exhausted — Your\n    weekly usage quota has been exhausted.\n" +
		"──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" + devinHintFooterHK8555
	if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
		t.Fatalf("ClassifyAgent(daily prefix with weekly continuation) = %+v, want no stop", got)
	}
}

func devinDailyQuotaFixtureChrome(t *testing.T, fixture string) string {
	t.Helper()
	idx := strings.LastIndex(fixture, "\n ⏺ ")
	if idx < 0 {
		t.Fatal("daily quota fixture has no Devin cwd row")
	}
	return fixture[idx+1:]
}

func devinDailyQuotaFixtureWithWrappedLastBanner(t *testing.T, fixture, first, continuation string) string {
	t.Helper()
	anchor := strings.LastIndex(fixture, "\n ▲ Quota exhausted\n")
	if anchor < 0 {
		t.Fatal("daily quota fixture has no final anchor row")
	}
	cwd := strings.Index(fixture[anchor:], "\n ⏺ ")
	if cwd < 0 {
		t.Fatal("daily quota fixture has no final Devin cwd row")
	}
	return fixture[:anchor] + "\n " + first + "\n    " + continuation + fixture[anchor+cwd:]
}

func TestClassifyDevinWeeklyQuotaWithHintFooterHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	screen := "Quota exhausted — Your weekly usage quota has been exhausted\n" +
		"──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" +
		devinHintFooterHK8555
	got, ok := Classify(screen, now, time.UTC)
	if !ok || got.Pool != "devin" || !got.Reset.IsZero() {
		t.Fatalf("Classify(weekly quota with hint footer) = (%+v, %v), want devin stop with unknown reset", got, ok)
	}
}

func TestDevinModelFooterHintRemainsAnchoredHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	screen := "Quota exhausted — Your weekly usage quota has been exhausted\n" +
		"──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n" +
		"Model X · note that this ctrl+o to expand edits\n"
	if got, ok := Classify(screen, now, time.UTC); ok {
		t.Fatalf("Classify(prose footer) = %+v, want no stop", got)
	}
	if devinFooterRow(strings.TrimSpace("Model X · note that this ctrl+o to expand edits")) {
		t.Fatal("prose row was recognised as Devin model footer")
	}
}

func TestDevinDailyQuotaInsideOutputIsNotStopHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	composer := "──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\nSWE-2 Medium\n"
	for name, screen := range map[string]string{
		"phrase within transcript row":           "The screenshot says: Quota exhausted — Your daily usage quota has been exhausted.\n" + composer,
		"transcript starts like unmarked status": "Quota exhausted — Your daily usage quota has been exhausted.\n" + composer,
	} {
		if got, ok := Classify(screen, now, time.UTC); ok {
			t.Errorf("%s: Classify = %+v, want no stop", name, got)
		}
		if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
			t.Errorf("%s: ClassifyAgent = %+v, want no stop", name, got)
		}
	}
}

func TestDevinHintFooterRequiresComposerPlacementHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	const proseHint = "Keyboard shortcuts · use ctrl+o to expand edits\n"
	weekly := "Quota exhausted — Your weekly usage quota has been exhausted\n"
	composer := "──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n"
	if got, ok := Classify(weekly+proseHint+composer, now, time.UTC); ok {
		t.Fatalf("Classify(prose hint before composer) = %+v, want no stop", got)
	}

	validFallback := t7346Banner + t7346Composer + "DeepSeek V4.1 Flash High · bypass                                      ctrl+o to expand edits\n"
	if got, ok := ClassifyAgent(validFallback, "devin", now, time.UTC); !ok || got.Pool != "devin" {
		t.Fatalf("ClassifyAgent(hint after composer edge) = (%+v, %v), want devin stop", got, ok)
	}

	invalidFallback := t7346Banner + "\n" + proseHint
	if got, ok := ClassifyAgent(invalidFallback, "devin", now, time.UTC); ok {
		t.Fatalf("ClassifyAgent(prose hint outside composer) = %+v, want no stop", got)
	}
}

func TestClassifyDevinWeeklyQuotaAfterSeparateErrorHeadHK8555(t *testing.T) {
	now := time.Date(2026, 12, 7, 6, 0, 0, 0, time.UTC)
	screen := "❭ run\n\n" +
		" ▲ Something went wrong\n" +
		"   Quota exhausted — Your weekly usage quota has been exhausted. Your limit will reset in 8 seconds. Send a message to retry\n\n" +
		"──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\nSWE-2 Medium\n"
	got, ok := ClassifyAgent(screen, "devin", now, time.UTC)
	wantReset := now.Add(8 * time.Second)
	if !ok || got.Pool != "devin" || !got.Reset.Equal(wantReset) {
		t.Fatalf("ClassifyAgent(separate error head) = (%+v, %v), want devin stop reset at %v", got, ok, wantReset)
	}
}
