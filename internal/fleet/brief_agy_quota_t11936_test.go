package fleet

// hk 11936: the spawn brief is not typed, and no Return is pressed, in an agy
// pane that waits at the plan-limit dialog.

import (
	"os"
	"strings"
	"testing"
	"time"
)

// t11936Calls delivers a brief to an agy pane that shows screen(f) to both
// reads, and returns the prompts typed and the Returns pressed.
func t11936Calls(t *testing.T, reply Result, screen func(f *deliveryWaitFake, dialog string) string) (typed, returns int, err error) {
	t.Helper()
	data, err := os.ReadFile("../quotastop/testdata/agy_limit_dialog_login_retry.txt")
	if err != nil {
		t.Fatal(err)
	}
	var f *deliveryWaitFake
	a, fake := waitDeliveryApp(t, func(d time.Duration) Result { f.now = f.now.Add(d); return reply })
	f = fake
	base := a.Runner.(*fakeRunner).Do
	a.Runner.(*fakeRunner).Do = func(c Command) Result {
		if len(c.Args) >= 2 && c.Args[1] == "read" {
			return Result{Out: screen(f, string(data))}
		}
		if len(c.Args) >= 2 && (c.Args[1] == "prompt" || c.Args[1] == "send-text") {
			typed++
		}
		return base(c)
	}
	err = a.deliver(t.Context(), "agy", "w:p1", claudeTestBrief)
	return typed, len(f.returns), err
}

func t11936Refused(t *testing.T, err error) {
	t.Helper()
	if code(err) != exitSubmitUnconfirmed || !strings.Contains(err.Error(), "agy_quota_dialog") {
		t.Fatalf("err=%v, want rc %d naming agy_quota_dialog", err, exitSubmitUnconfirmed)
	}
}

func TestBriefNotTypedIntoAgyQuotaDialog_t11936(t *testing.T) {
	typed, returns, err := t11936Calls(t, waitTimeout(), func(_ *deliveryWaitFake, dialog string) string { return dialog })
	t11936Refused(t, err)
	if typed != 0 || returns != 0 {
		t.Fatalf("typed=%d returns=%d, want neither", typed, returns)
	}
}

// The first turn meets the limit and the pane is idle at the dialog: the retry
// Return, which would press "Upgrade your plan", is not sent.
func TestBriefReturnWithheldAtAgyQuotaDialog_t11936(t *testing.T) {
	typed, returns, err := t11936Calls(t, waitTimeout(), func(f *deliveryWaitFake, dialog string) string {
		if !f.submitted {
			return ""
		}
		return dialog
	})
	t11936Refused(t, err)
	if typed != 1 || returns != 0 {
		t.Fatalf("typed=%d returns=%d, want the one prompt and no Return", typed, returns)
	}
}

// A working report still lands the brief: the stop that follows is the quota
// stop's to handle, and nothing is pressed.
func TestBriefLandsOnWorkingBeforeAgyQuotaDialog_t11936(t *testing.T) {
	typed, returns, err := t11936Calls(t, waitAnswer("working"), func(f *deliveryWaitFake, dialog string) string {
		if !f.submitted {
			return ""
		}
		return dialog
	})
	if err != nil || typed != 1 || returns != 0 {
		t.Fatalf("err=%v typed=%d returns=%d, want the brief landed and no Return", err, typed, returns)
	}
}
