package quotastop

import (
	"testing"
	"time"
)

// hk 7346: Devin's request-rate-limit stop on a DeepSeek session (devin-ds41)
// was not recognised: its model footer ("DeepSeek V4.1 Flash High · bypass …
// Context: 76k / 1.0M tokens") was read as later output, because only the
// SWE-2 footer counted as chrome. The stop's reset "in 0 seconds" also fell
// back to the "(at HH:MM UTC)" clock and came out 24 hours away.
const t7346Banner = " ▲ Something went wrong\n" +
	"   Reached request rate limit. Please switch to a different model or contact support. Your limit will reset in 0\n" +
	"   seconds (at 08:09 UTC). Send a message to retry\n"

const t7346Composer = "\n ● ~/work/panewire.pw-7319-park-cause\n" +
	"──── Review and follow the delivered project… ─\n" +
	"❭ Ask Devin to build features, fix bugs, or work on your code\n" +
	"────\n"

// t7346Footer draws a model footer the way the Devin CLI does: a model name, a
// middle dot and a mode, then the context gauge.
func t7346Footer(model string) string {
	return model + " · bypass                                                       Context: 76k / 1.0M tokens (7%)\n"
}

func TestClassifyDevinRequestRateLimitAnyModelFooterT7346(t *testing.T) {
	now := time.Date(2026, 11, 29, 8, 9, 1, 0, time.UTC)
	for _, model := range []string{
		"DeepSeek V4.1 Flash High",
		"SWE-2 Flash High",
		"Claude Opus 5.5 High",
		"GPT-5.4 High",
	} {
		screen := t7346Banner + t7346Composer + t7346Footer(model)
		for name, got := range map[string]func() (Stop, bool){
			"Classify":      func() (Stop, bool) { return Classify(screen, now, time.UTC) },
			"ClassifyAgent": func() (Stop, bool) { return ClassifyAgent(screen, "devin", now, time.UTC) },
		} {
			stop, ok := got()
			if !ok || stop.Pool != "devin" || !stop.PoolFromProfile {
				t.Fatalf("%s %q: got (%+v, %v), want a devin request stop whose pool the profile decides", name, model, stop, ok)
			}
			if stop.Choice {
				t.Fatalf("%s %q: read as a choice screen: %+v", name, model, stop)
			}
			// The reset is "in 0 seconds": the reset is now, so the stop is
			// due at once (quotaDecisionJob's reset_passed), not 24 hours on.
			if !stop.Reset.Equal(now) {
				t.Fatalf("%s %q: reset = %v, want %v (the reset is now)", name, model, stop.Reset, now)
			}
		}
	}
}

// A reset of "0 seconds" or "0 minutes" is the reset now, whatever the clock
// says. Read one second after the stated HH:MM, the at-clock fallback would
// have moved it to the next day.
func TestClassifyDevinZeroResetIsNowT7346(t *testing.T) {
	now := time.Date(2026, 11, 29, 8, 9, 1, 0, time.UTC)
	for name, screen := range map[string]string{
		"seconds": t7346Banner + t7346Composer + t7346Footer("SWE-2 Flash High"),
		"minutes": " ▲ Something went wrong — Reached free model rate limit. Your limit will reset in 0 minutes (at 08:09 UTC). Send a message to retry\n" +
			t7346Composer + t7346Footer("SWE-2 Flash High"),
	} {
		got, ok := Classify(screen, now, time.UTC)
		if !ok {
			t.Fatalf("%s: Classify = false, want a stop", name)
		}
		if !got.Reset.Equal(now) {
			t.Fatalf("%s: reset = %v, want %v, not the next day's clock", name, got.Reset, now)
		}
	}
}

// Without limit text, a DeepSeek footer is not a stop: the footer only makes
// the rows around it chrome.
func TestDeepSeekFooterWithoutLimitIsNotStopT7346(t *testing.T) {
	now := time.Date(2026, 11, 29, 8, 9, 1, 0, time.UTC)
	screen := "I retried the failing test and it passes now.\n" + t7346Composer + t7346Footer("DeepSeek V4.1 Flash High")
	if got, ok := Classify(screen, now, time.UTC); ok {
		t.Fatalf("Classify = %+v, want no stop", got)
	}
	if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
		t.Fatalf("ClassifyAgent(devin) = %+v, want no stop", got)
	}
}

// Prose with a middle dot and no context gauge is output, not a footer, so a
// limit followed by it still ends the stop.
func TestModelFooterNeedsContextGaugeT7346(t *testing.T) {
	now := time.Date(2026, 11, 29, 8, 9, 1, 0, time.UTC)
	screen := t7346Banner + t7346Composer + "DeepSeek V4.1 Flash High · bypass is the mode I chose for this run.\n"
	if got, ok := Classify(screen, now, time.UTC); ok {
		t.Fatalf("Classify = %+v, want no stop: the row has no context gauge", got)
	}
}
