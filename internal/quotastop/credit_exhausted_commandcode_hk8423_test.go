package quotastop

import (
	"testing"
	"time"
)

func TestCreditExhaustedCommandcodeOmpRenderingsHK8423(t *testing.T) {
	const retry = "Error: Retry failed after 1 attempts: Provider requested 1800000ms wait, exceeds retry.maxDelayMs (300000ms)."
	const original = "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue\nusing the service. (type=rate_limit_error param=insufficient_quota)"
	const wrappedSentence = "Error: 429 You have insufficient credits to make this\nrequest. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)"
	const old400 = "⏺ API Error: 400 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=invalid_request_error)"
	now := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)

	for _, tc := range []struct {
		name   string
		screen string
		want   bool
	}{
		{"verbatim retry and original error rows", retry + "\n" + original + "\n◔ DeepSeek V4.1 Flash\n", true},
		{"sentence wraps onto next row", wrappedSentence + "\n", true},
		{"sentence wraps before this", "Original error: 429 You have insufficient credits to make\nthis request. (type=rate_limit_error param=insufficient_quota)\n", true},
		{"type suffix wraps at other widths", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error\nparam=insufficient_quota)\n", true},
		{"invalid continuation is not a new openai error", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error\nunrelated output insufficient_quota\n", false},
		{"old 400 form", old400 + "\n", true},
		{"ordinary prose", "The error says You have insufficient credits to make this request.\n", false},
		{"code block", "```\n429 You have insufficient credits to make this request\n```\n", false},
		{"wrong status", "Original error: 401 You have insufficient credits to make this request\n", false},
		{"later ordinary output", original + "\nI will retry with a smaller prompt.\n", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stop, ok := Classify(tc.screen, now, time.UTC)
			if ok != tc.want || ok && (stop.Pool != "commandcode" || !stop.CreditExhaustedAt.Equal(now)) {
				t.Fatalf("Classify = (%+v, %t), want commandcode credit stop=%t", stop, ok, tc.want)
			}
			pool, credit := CreditExhausted(tc.screen)
			if credit != tc.want || credit && pool != "commandcode" {
				t.Fatalf("CreditExhausted = (%q, %t), want commandcode credit=%t", pool, credit, tc.want)
			}
		})
	}
	for _, glyph := range []string{"○", "◔", "◑", "◒", "◕", "◉", "⬢"} {
		t.Run("footer "+glyph, func(t *testing.T) {
			screen := "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)\n" + glyph + " DeepSeek V4.1 Flash\n"
			if _, ok := Classify(screen, now, time.UTC); !ok {
				t.Fatalf("footer %q invalidated the Command Code stop", glyph)
			}
		})
	}
	if _, ok := Classify("ordinary output\n◑ DeepSeek V4.1 Flash\n", now, time.UTC); ok {
		t.Fatal("an omp footer without an error status became a stop")
	}
}
