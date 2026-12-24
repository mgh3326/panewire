package panewire

import (
	"testing"
	"time"
)

// hk 10462: an implementer pane on Claude's limit dialog, with its reset days
// past the job's expected time, is handed over, and nothing is typed into the
// pane. The screens are the captured fixtures of internal/quotastop.
func TestQuotaStopClaudeLimitDialogImplementerIsHandedOver(t *testing.T) {
	seoul, err := time.LoadLocation("Asia/Seoul")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"after_tool_row", "under_user_turn", "after_reply", "comma_reset"} {
		t.Run(name, func(t *testing.T) {
			rig := newRoleStopRigScreen(t, "implementer", time.Hour, roleStopTask, "internal/quotastop/testdata/claude_limit_dialog_"+name+".txt", "")
			rig.run()
			if d, reason := rig.decision(t); d != "handover" || reason != "choice_dialog" {
				t.Fatalf("decision=%s reason=%s, want handover choice_dialog", d, reason)
			}
			if rig.sends != 0 {
				t.Fatalf("input was sent to the pane: sends=%d", rig.sends)
			}
			if len(rig.announce) != 1 || rig.announced[0] != "job-active workspace:pane-1" {
				t.Fatalf("announced=%v, want one hand-over of the job", rig.announced)
			}
			stop := rig.announce[0]
			// The rig runs on the real clock, so the year may roll over; the
			// month, day and hour are the screen's.
			reset := stop.Reset.In(seoul)
			// The dialog shows in the reason above: the announcement is rebuilt
			// from the decision row, which does not carry Choice.
			if stop.Pool != "claude" || reset.Month() != time.December || reset.Day() != 27 || reset.Hour() != 2 {
				t.Fatalf("announced stop = %+v, want pool claude resetting Dec 27 2am Seoul", stop)
			}
		})
	}
}
