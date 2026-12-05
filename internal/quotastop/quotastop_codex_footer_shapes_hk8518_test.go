package quotastop

import (
	"testing"
	"time"
)

// hk 8518: codex draws two more footer shapes under its prompt, after a usage-limit
// row. The model row can be "<model> <effort> · <cwd>" with nothing after the cwd,
// or with the warning count after it. The status row can drop its "← for agents"
// hint, bare or with the warning count. Neither was accepted by hk 8516, so the
// row read as output after the limit and the pane was raised as a stall. The
// cases pin each shape (PR #1057 review threads r4811524073, r4811524081) and
// prose that only resembles one of them, which must still end the stop.

func TestClassifyCodexFooterShapesHK8518(t *testing.T) {
	kst := time.FixedZone("KST", 9*60*60)
	now := time.Date(2026, 12, 5, 14, 44, 0, 0, time.UTC)
	reset := time.Date(2026, 12, 10, 7, 38, 0, 0, time.UTC)
	const limit = "■ You’ve hit your usage limit. Visit https://chatgpt.com/settings/usage to purchase more credits or try again at Dec 10th, 2026 4:38 PM."
	const prompt = "\n\n› Ask Codex to do anything\n\n"
	const modelRow = "  GPT-6.1 Terra max · ~/work/auto_trader.athk8500-upbit-e1-strategy · Read and follow brief · Main [default]\n"
	const hintStatus = "  ← for agents · ? for shortcuts                                                             ⚠ 5 warnings · f2 to view\n"

	for _, tc := range []struct {
		name   string
		screen string
		ok     bool
	}{
		{
			"status row without the agents hint, with warnings",
			limit + prompt + modelRow + "  ? for shortcuts      ⚠ 4 warnings · f2 to view\n",
			true,
		},
		{
			"bare status row",
			limit + prompt + modelRow + "  ? for shortcuts\n",
			true,
		},
		{
			"model row alone above the hint status row",
			limit + prompt + "  GPT-6.1 Example high · ~/tree\n" + hintStatus,
			true,
		},
		{
			"model row with the warning count and no status row",
			limit + prompt + "  GPT-6-Sol xhigh · ~/work/repro  ⚠ 1 warning · f2 to view\n",
			true,
		},
		{
			"model row with prose after the cwd is output",
			limit + prompt + "  GPT-6.1 Example high · ~/tree and I pushed the fix\n",
			false,
		},
		{
			"model row with prose after its warning count is output",
			limit + prompt + "  GPT-6-Sol xhigh · ~/work/repro  ⚠ 1 warning · f2 to view and I pushed the fix\n",
			false,
		},
		{
			"status row with prose after it is output",
			limit + prompt + "  ? for shortcuts and I pushed the fix\n",
			false,
		},
		{
			"status row with prose after its warning count is output",
			limit + prompt + "  ? for shortcuts      ⚠ 4 warnings · f2 to view extra\n",
			false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stop, ok := Classify(tc.screen, now, kst)
			if ok != tc.ok {
				t.Fatalf("Classify ok = %t, want %t (stop %+v)", ok, tc.ok, stop)
			}
			if !ok {
				return
			}
			if stop.Pool != "codex" {
				t.Fatalf("pool = %q, want codex", stop.Pool)
			}
			if !stop.Reset.Equal(reset) {
				t.Fatalf("reset = %v, want %v", stop.Reset, reset)
			}
		})
	}
}
