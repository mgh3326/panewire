package fleet

// hk 11019: the spawn brief is not typed, and no Return is pressed, in a claude
// pane that shows Claude's account choice or the notice of it.

import (
	"os"
	"strings"
	"testing"
	"time"
)

func t11019Screen(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("../claudeaccount/testdata/" + name + ".screen")
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// t11019Calls runs the delivery fake with a `pane read` or `agent read`
// showing screen(level, f) and returns the texts typed and the Returns pressed.
func t11019Calls(t *testing.T, reply Result, screen func(level string, f *deliveryWaitFake) string) (typed, returns int, err error) {
	t.Helper()
	var f *deliveryWaitFake
	a, fake := waitDeliveryApp(t, func(d time.Duration) Result { f.now = f.now.Add(d); return reply })
	f = fake
	base := a.Runner.(*fakeRunner).Do
	a.Runner.(*fakeRunner).Do = func(c Command) Result {
		if len(c.Args) >= 2 && c.Args[1] == "read" {
			return Result{Out: screen(c.Args[0], f)}
		}
		if len(c.Args) >= 2 && (c.Args[1] == "prompt" || c.Args[1] == "send-text") {
			typed++
		}
		return base(c)
	}
	err = a.deliver(t.Context(), "claude", "w:p1", claudeTestBrief)
	return typed, len(f.returns), err
}

func t11019Refused(t *testing.T, err error) {
	t.Helper()
	if code(err) != exitSubmitUnconfirmed || !strings.Contains(err.Error(), "account_prompt") {
		t.Fatalf("err=%v, want rc %d naming account_prompt", err, exitSubmitUnconfirmed)
	}
}

func TestBriefNotTypedIntoAccountPrompt_t11019(t *testing.T) {
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			shown := t11019Screen(t, name)
			typed, returns, err := t11019Calls(t, waitTimeout(), func(string, *deliveryWaitFake) string { return shown })
			t11019Refused(t, err)
			if typed != 0 || returns != 0 {
				t.Fatalf("typed=%d returns=%d, want neither", typed, returns)
			}
		})
	}
}

// The prompt appears after the brief went out: no Return.
func TestBriefReturnWithheldAtAccountPrompt_t11019(t *testing.T) {
	for _, name := range []string{"dialog", "notice"} {
		t.Run(name, func(t *testing.T) {
			shown := t11019Screen(t, name)
			typed, returns, err := t11019Calls(t, waitTimeout(), func(_ string, f *deliveryWaitFake) string {
				if !f.submitted {
					return claudeScreenEmpty()
				}
				return shown
			})
			t11019Refused(t, err)
			if typed != 1 || returns != 0 {
				t.Fatalf("typed=%d returns=%d, want the one prompt and no Return", typed, returns)
			}
		})
	}
}

// The prompt appears between the poll's read and the keypress, and between
// the working report and the settled read.
func TestBriefRereadsBeforeReturnAndLanding_t11019(t *testing.T) {
	dialog := t11019Screen(t, "dialog")
	t.Run("before the Return", func(t *testing.T) {
		// The poll reads the pane and sees the brief in the composer; only the
		// read made for the keypress shows the dialog.
		typed, returns, err := t11019Calls(t, waitTimeout(), func(level string, f *deliveryWaitFake) string {
			switch {
			case !f.submitted:
				return claudeScreenEmpty()
			case level == "agent":
				return dialog
			}
			return claudeScreenBriefInComposer()
		})
		t11019Refused(t, err)
		if typed != 1 || returns != 0 {
			t.Fatalf("typed=%d returns=%d, want the one prompt and no Return", typed, returns)
		}
	})
	t.Run("during the settle", func(t *testing.T) {
		reads := 0
		typed, returns, err := t11019Calls(t, waitAnswer("working"), func(_ string, f *deliveryWaitFake) string {
			if !f.submitted {
				return claudeScreenEmpty()
			}
			if reads++; reads == 1 {
				return claudeScreenEmpty()
			}
			return dialog
		})
		t11019Refused(t, err)
		if typed != 1 || returns != 0 || reads != 2 {
			t.Fatalf("typed=%d returns=%d reads=%d, want the one prompt, no Return and two reads", typed, returns, reads)
		}
	})
}
