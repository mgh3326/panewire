package quotastop

import (
	"strings"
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
		{"incomplete commandcode suffix is not openai", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota\n", false},
		{"invalid continuation is not a new openai error", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error\nunrelated output insufficient_quota\n", false},
		{"old 400 form", old400 + "\n", true},
		{"old 400 form with closing type parenthesis", "400 You have insufficient credits to make this request. (type=invalid_request_error)\n", true},
		{"ordinary prose", "The error says You have insufficient credits to make this request.\n", false},
		{"answer footer followed by output", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)\n◉ The Answer Is\nThe request completed.\n", false},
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
	for _, tc := range []struct {
		name, later string
	}{
		{"glyph with ordinary word", "◉ result\n"},
		{"glyph with one word", "◉ DeepSeek\n"},
	} {
		t.Run("ordinary output after "+tc.name, func(t *testing.T) {
			screen := "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)\n" + tc.later
			if _, ok := Classify(screen, now, time.UTC); ok {
				t.Fatalf("ordinary footer text kept the Command Code stop: %q", tc.name)
			}
		})
	}
	if _, ok := Classify("Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)\n◔ Claude Opus\n", now, time.UTC); ok {
		t.Fatal("a footer without a version-bearing model token kept the Command Code stop")
	}
	for _, pool := range []string{"anthropic-api", "openai-api"} {
		t.Run("generic continuation is not chrome for "+pool, func(t *testing.T) {
			line := "Your credit balance is too low to access the Anthropic API"
			if pool == "openai-api" {
				line = "429 You exceeded your current quota"
			}
			if got, ok := CreditExhausted(line + "\nUsing the service normally now.\n"); ok {
				t.Fatalf("CreditExhausted = (%q, true), want no stop", got)
			}
		})
	}
	status, ok := statusBlock("Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error\nError: 429 You've reached your 5-hour usage limit for your plan. Your limit resets at 2026-11-18T08:31:56.856Z. Please wait for the window to reset or upgrade your plan to continue. (type=rate_limit_error param=RATE_LIMITED)\n")
	if !ok || !strings.Contains(status, "You've reached your 5-hour usage limit") {
		t.Fatalf("statusBlock = (%q, %t), want the later valid status row", status, ok)
	}
	if stop, ok := Classify("Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error\nError: 429 You've reached your 5-hour usage limit for your plan. Your limit resets at 2026-11-18T08:31:56.856Z. Please wait for the window to reset or upgrade your plan to continue. (type=rate_limit_error param=RATE_LIMITED)\n", now, time.UTC); !ok || stop.Pool != "commandcode" || stop.Reset.IsZero() {
		t.Fatalf("Classify after a later valid status = (%+v, %t), want the later Command Code window limit", stop, ok)
	}
	if _, ok := Classify("ordinary output\n◑ DeepSeek V4.1 Flash\n", now, time.UTC); ok {
		t.Fatal("an omp footer without an error status became a stop")
	}
}

func TestCreditExhaustedCommandcodeEveryWordWrapHK8423(t *testing.T) {
	const message = "You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)"
	const first = "Original error: 429 "
	words := strings.Fields(message)
	now := time.Date(2026, 12, 4, 7, 0, 0, 0, time.UTC)
	for split := 1; split < len(words); split++ {
		screen := first + strings.Join(words[:split], " ") + "\n" + strings.Join(words[split:], " ") + "\n"
		t.Run(strings.Join(words[:split], "_"), func(t *testing.T) {
			stop, ok := Classify(screen, now, time.UTC)
			if !ok || stop.Pool != "commandcode" || !stop.CreditExhaustedAt.Equal(now) {
				t.Fatalf("Classify = (%+v, %t), want Command Code credit stop", stop, ok)
			}
			pool, ok := CreditExhausted(screen)
			if !ok || pool != "commandcode" {
				t.Fatalf("CreditExhausted = (%q, %t), want Command Code credit stop", pool, ok)
			}
		})
	}
}
