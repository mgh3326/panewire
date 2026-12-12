package quotastop

import (
	"os"
	"strings"
	"testing"
	"time"
)

func TestClassifyDevinRequestRateLimitGaugeFooterT8785(t *testing.T) {
	screen, err := os.ReadFile("testdata/devin_footer_gauge_t8785.txt")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 12, 1, 47, 30, 0, time.UTC)
	wantReset := now.Add(9 * time.Second)
	for name, classify := range map[string]func() (Stop, bool){
		"Classify":      func() (Stop, bool) { return Classify(string(screen), now, time.UTC) },
		"ClassifyAgent": func() (Stop, bool) { return ClassifyAgent(string(screen), "devin", now, time.UTC) },
	} {
		stop, ok := classify()
		if !ok || stop.Pool != "devin" || !stop.PoolFromProfile {
			t.Fatalf("%s: got (%+v, %v), want a devin request stop whose pool the profile decides", name, stop, ok)
		}
		if !stop.Reset.Equal(wantReset) {
			t.Fatalf("%s: reset = %v, want %v", name, stop.Reset, wantReset)
		}
	}
}

func TestClassifyDevinRequestRateLimitGaugeFooterModelsT8785(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 47, 30, 0, time.UTC)
	for _, model := range []string{
		"DeepSeek V4.1 Flash High",
		"SWE-2 Flash High",
		"Claude Opus 5.5 High",
		"GPT-5.4 High",
	} {
		for _, gauge := range []string{"· bypass   70k (7%)", "· normal   1.2M (98%)"} {
			screen := t7346Banner + t7346Composer + model + " " + gauge + "\n"
			for name, classify := range map[string]func() (Stop, bool){
				"Classify":      func() (Stop, bool) { return Classify(screen, now, time.UTC) },
				"ClassifyAgent": func() (Stop, bool) { return ClassifyAgent(screen, "devin", now, time.UTC) },
			} {
				if stop, ok := classify(); !ok {
					t.Errorf("%s %q %q: got (%+v, false), want a stop", name, model, gauge, stop)
				}
			}
		}
	}
}

func TestClassifyDevinRequestRateLimitRejectsProseNearGaugeT8785(t *testing.T) {
	now := time.Date(2026, 12, 12, 1, 47, 30, 0, time.UTC)
	for _, row := range []string{
		"Results · summary 70k (7%) of the files changed",
		"Total · bypass 70k (7%) extra",
	} {
		t.Run(row, func(t *testing.T) {
			if devinFooterRow(strings.TrimSpace(row)) {
				t.Fatalf("devinFooterRow(%q) = true, want false", row)
			}
			screen := t7346Banner + t7346Composer + row + "\n"
			if stop, ok := Classify(screen, now, time.UTC); ok {
				t.Fatalf("Classify = %+v, want no stop for non-footer row %q", stop, row)
			}
		})
	}
}

func TestClassifyDevinRequestRateLimitRejectsGaugeOutsideComposerT8785(t *testing.T) {
	now := time.Date(2026, 11, 29, 8, 9, 1, 0, time.UTC)
	const row = "Results · summary 70k (7%)"
	if !devinModelFooterGauge.MatchString(row) {
		t.Fatalf("gauge regexp does not match %q; this regression case must be footer-shaped", row)
	}
	screen := t7346Banner + "\n" + row + "\n"
	for name, classify := range map[string]func() (Stop, bool){
		"Classify":      func() (Stop, bool) { return Classify(screen, now, time.UTC) },
		"ClassifyAgent": func() (Stop, bool) { return ClassifyAgent(screen, "devin", now, time.UTC) },
	} {
		if stop, ok := classify(); ok {
			t.Errorf("%s = %+v, want no stop because the gauge-shaped transcript row is outside the composer", name, stop)
		}
	}
}
