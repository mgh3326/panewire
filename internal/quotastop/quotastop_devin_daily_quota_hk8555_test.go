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
