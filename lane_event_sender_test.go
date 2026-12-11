package panewire

import "testing"

func TestLaneEventSenderPane(t *testing.T) {
	const pane = "w1:p7"
	for _, tc := range []struct{ name, notifyType, eventID, want string }{
		{"WorkerInfo", "info", "note", pane},
		{"IdleWake", "idle-wake", "idle", ""},
		{"Stall", "blocked", "stall:notice", ""},
		{"T5_StallInfo", "info", "stall-info:notice", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			event := hubScannedRelayEvent{PaneID: pane, NotifyType: tc.notifyType, EventID: tc.eventID}
			if got := laneEventSenderPane(event); got != tc.want {
				t.Errorf("laneEventSenderPane = %q, want %q", got, tc.want)
			}
		})
	}
}
