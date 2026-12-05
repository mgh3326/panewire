package quotastop

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 8516: a codex pane at its usage limit was raised as a 30-minute stall, not
// a quota stop. Its reset date wrapped onto the row below the limit row, and
// codex's two footer rows under the prompt were read as output after the limit.
// The screen is the raw capture from the 2026-12-05 14:44Z stall, verbatim under
// testdata (hk doc evidence/2026-12-05/pw-codex-usage-footer).

func codexUsageFooterFixture(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "codex_usage_footer_2026_12_05.txt"))
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// codexUsageFooterNow and codexUsageFooterReset are the capture's clock and its
// reset: "try again at Dec 10th, 2026 4:38 PM" in Asia/Seoul is 07:38Z.
var (
	codexUsageFooterNow   = time.Date(2026, 12, 5, 14, 44, 0, 0, time.UTC)
	codexUsageFooterReset = time.Date(2026, 12, 10, 7, 38, 0, 0, time.UTC)
)

func TestClassifyCodexUsageFooterVerbatimScreenHK8516(t *testing.T) {
	kst := time.FixedZone("KST", 9*60*60)
	stop, ok := Classify(codexUsageFooterFixture(t), codexUsageFooterNow, kst)
	if !ok || stop.Pool != "codex" {
		t.Fatalf("Classify = (%+v, %t), want a codex stop", stop, ok)
	}
	if !stop.Reset.Equal(codexUsageFooterReset) {
		t.Fatalf("reset = %v, want %v", stop.Reset, codexUsageFooterReset)
	}
}

func TestClassifyCodexUsageFooterCasesHK8516(t *testing.T) {
	kst := time.FixedZone("KST", 9*60*60)
	const limit = "■ You’ve hit your usage limit. Visit https://chatgpt.com/settings/usage to purchase more credits or try again at "
	const footer = "\n\n› Ask Codex to do anything\n\n" +
		"  GPT-6.1 Terra max · ~/work/auto_trader.athk8500-upbit-e1-strategy · Read and follow brief · Main [default]\n" +
		"  ← for agents · ? for shortcuts                                                             ⚠ 5 warnings · f2 to view\n"
	for _, tc := range []struct {
		name   string
		screen string
		ok     bool
		reset  time.Time
	}{
		{
			"wrapped date alone",
			limit + "Dec\n10th, 2026 4:38 PM.\n",
			true, codexUsageFooterReset,
		},
		{
			"footer rows alone",
			limit + "Dec 10th, 2026 4:38 PM." + footer,
			true, codexUsageFooterReset,
		},
		{
			"wrapped date with footer rows",
			limit + "Dec\n10th, 2026 4:38 PM." + footer,
			true, codexUsageFooterReset,
		},
		{
			"single-row date still parses",
			limit + "Dec 10th, 2026 4:38 PM.\n",
			true, codexUsageFooterReset,
		},
		{
			"output after the wrapped limit row",
			limit + "Dec\n10th, 2026 4:38 PM.\n\nI pushed the fix and opened the PR.\n",
			false, time.Time{},
		},
		{
			"output after the footer rows",
			limit + "Dec 10th, 2026 4:38 PM." + footer + "I pushed the fix and opened the PR.\n",
			false, time.Time{},
		},
		{
			"output between the limit row and its date",
			limit + "Dec\nI will retry with a smaller prompt.\n10th, 2026 4:38 PM.\n",
			false, time.Time{},
		},
		{
			"continuation that does not finish the date",
			limit + "Dec\nthe next window\n",
			false, time.Time{},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stop, ok := Classify(tc.screen, codexUsageFooterNow, kst)
			if ok != tc.ok {
				t.Fatalf("Classify ok = %t, want %t (stop %+v)", ok, tc.ok, stop)
			}
			if !ok {
				return
			}
			if stop.Pool != "codex" {
				t.Fatalf("pool = %q, want codex", stop.Pool)
			}
			if !stop.Reset.Equal(tc.reset) {
				t.Fatalf("reset = %v, want %v", stop.Reset, tc.reset)
			}
		})
	}
}

// The fixture's own rows are the same whichever file they come from: the verbatim
// screen with its wrapped date joined onto one row classifies the same stop.
func TestClassifyCodexUsageFooterJoinedRowIsSameStopHK8516(t *testing.T) {
	kst := time.FixedZone("KST", 9*60*60)
	joined := strings.ReplaceAll(codexUsageFooterFixture(t), "try again at Dec\n10th, 2026", "try again at Dec 10th, 2026")
	stop, ok := Classify(joined, codexUsageFooterNow, kst)
	if !ok || stop.Pool != "codex" || !stop.Reset.Equal(codexUsageFooterReset) {
		t.Fatalf("Classify(joined) = (%+v, %t), want the same codex stop", stop, ok)
	}
}
