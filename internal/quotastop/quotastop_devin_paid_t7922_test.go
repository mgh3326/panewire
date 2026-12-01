package quotastop

import (
	"testing"
	"time"
)

// hk 7922: Devin's paid weekly window also stops with the head on its own
// row. The ParkingArcade pane (pa-fu-7871) showed:
//
//	▲ Quota exhausted
//	  Your weekly usage quota has been exhausted. Your ChatGPT plan pays for
//	  GPT models in Devin, not for Devin usage quota. ...
//
// The per-row signal check therefore matched neither row. The anchor row is
// the stop only with the weekly sentence on the next non-empty row; the
// wrapped body joins it the way the request-rate-limit banner joins its own
// (hk 4644).
const paidTwoRowBanner = "   ▲ Quota exhausted\n" +
	"     Your weekly usage quota has been exhausted. Your ChatGPT plan pays for GPT models in Devin, not for Devin usage\n" +
	"     quota. Switch to a GPT model to keep working on your plan, or visit https://app.devin.ai/settings/usage to purchase\n" +
	"     on-demand usage or turn on auto-reload.\n"

// The paid two-row screen classifies as the paid devin pool stop, with the
// same fields as the one-row dash form over the same composer. That holds
// with a relay event row above the banner too: like every limit, the banner
// is a new limit after the blank row that follows the turn (hk 4507), and
// the anchor is the only indented row that exception takes.
func TestClassifyPaidWeeklyTwoRowIsDevinPoolStop(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	const prompt = "──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n  SWE-2 max\n"
	for _, tc := range []struct {
		name   string
		screen string
	}{
		{"banner alone", paidTwoRowBanner},
		{"banner and idle composer", paidTwoRowBanner + prompt},
		{
			"banner after relay event row",
			"❭ [relay] reviewer asks: check the weekly window\n" +
				"  wrapped event detail\n" +
				"\n" + paidTwoRowBanner + prompt,
		},
		{
			"banner above injected directive",
			paidTwoRowBanner + "\n❭ [relay] reviewer asks: check the weekly window\n\n" + prompt,
		},
	} {
		got, ok := Classify(tc.screen, now, time.UTC)
		if !ok || got.Pool != "devin" {
			t.Fatalf("%s: Classify = (%+v, %v), want a devin stop (paid pool, not devin-free)", tc.name, got, ok)
		}
		if got.PoolFromProfile {
			t.Fatalf("%s: the paid stop names its own pool: %+v", tc.name, got)
		}
		if got.Choice {
			t.Fatalf("%s: the paid stop was read as a choice screen: %+v", tc.name, got)
		}
		if !got.Reset.IsZero() {
			t.Fatalf("%s: reset = %v, want zero (the evidence screen names no reset)", tc.name, got.Reset)
		}
		want, ok := Classify(paidWeeklyExact+"\n"+prompt, now, time.UTC)
		if !ok {
			t.Fatalf("%s: one-row dash fixture stopped classifying", tc.name)
		}
		if got != want {
			t.Fatalf("%s: two-row stop = %+v, want one-row fields %+v", tc.name, got, want)
		}
		// Production reads a devin pane with its agent kind (hk 4680).
		if agentGot, ok := ClassifyAgent(tc.screen, "devin", now, time.UTC); !ok || agentGot != got {
			t.Fatalf("%s: ClassifyAgent(devin) = (%+v, %v), want (%+v, true)", tc.name, agentGot, ok, got)
		}
	}
}

// The two-row anchor alone, the weekly sentence alone, and the phrases where
// they cannot be a status are not stops.
func TestClassifyPaidWeeklyTwoRowRejectsNonStops(t *testing.T) {
	now := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	const prompt = "──────────\n❭ Ask Devin to build features, fix bugs, or work on your code\n──────────\n  SWE-2 max\n"
	for name, screen := range map[string]string{
		"anchor followed by an unrelated row": "   ▲ Quota exhausted\n" +
			"     Your team was mentioned in a comment.\n" + prompt,
		"weekly sentence alone, no anchor": "     Your weekly usage quota has been exhausted. Please try again later.\n" + prompt,
		"weekly sentence inside a relay event row": "   ▲ Quota exhausted\n" +
			"❭ [relay] Your weekly usage quota has been exhausted\n\n" + prompt,
		"weekly sentence in the middle of a row": "   ▲ Quota exhausted\n" +
			"     Please note Your weekly usage quota has been exhausted today\n" + prompt,
		"anchor in the middle of a sentence": "   ▲ The run hit Quota exhausted on a retry\n" +
			"     Your weekly usage quota has been exhausted.\n" + prompt,
		"anchor quoted in a user turn": "❭ [relay] see: Quota exhausted\n\n" + prompt,
	} {
		if got, ok := Classify(screen, now, time.UTC); ok {
			t.Fatalf("%s: Classify = %+v, want no stop", name, got)
		}
		// Production reads a devin pane with its agent kind (hk 4680).
		if got, ok := ClassifyAgent(screen, "devin", now, time.UTC); ok {
			t.Fatalf("%s: ClassifyAgent(devin) = %+v, want no stop", name, got)
		}
	}
}
