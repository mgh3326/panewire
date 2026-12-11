package fleet

import (
	"path/filepath"
	"testing"
	"time"
)

func TestStallAttemptSignal(t *testing.T) {
	for _, tc := range []struct {
		text string
		want bool
	}{
		{"[worker] READY | report", true},
		{"[worker] ESC | question", true},
		{"progress: READY is pending", false},
	} {
		t.Run(tc.text, func(t *testing.T) {
			a := testApp(t)
			seedJob(t, a, "j", "worker")
			putLaneEvent(t, a, "w:p1", tc.text, a.Now())
			_, got, err := a.StallAttemptState("j")
			if err != nil || got != tc.want {
				t.Fatalf("signal=%v err=%v; want %v", got, err, tc.want)
			}
		})
	}
}

func TestStallAttemptSignalClearsOnDecisionResume(t *testing.T) {
	a := testApp(t)
	seedJob(t, a, "j", "worker")
	start := a.Now()
	putLaneEvent(t, a, "w:p1", "ESC | question", start)
	a.Now = func() time.Time { return start.Add(2 * time.Second) }
	putEvent(t, a, "j", "job.decision_resumed", map[string]any{"event_id": "e0"})
	if _, got, err := a.StallAttemptState("j"); err != nil || got {
		t.Fatalf("after decision resume: signal=%v err=%v", got, err)
	}
}

func TestStallAttemptSignalBlockedWithoutESC(t *testing.T) {
	a := testApp(t)
	seedJob(t, a, "j", "worker")
	putDecisionLaneEvent(t, a, "00001.json", a.Now(), "blocked", "blocked", "need input")
	_, _, escalated, err := a.StallAttemptSignals("j")
	if err != nil || escalated {
		t.Fatalf("blocked without ESC: escalated=%v err=%v, want false and nil", escalated, err)
	}
}

func TestStallAttemptSignalRepromptClearsNonOwnerReady(t *testing.T) {
	a, _, _ := watchFixture(t)
	start := a.Now()
	ready := laneAsk(start, "ready", "ready", "[job] READY | report")
	ready["pane_id"] = "w:p1"
	ready["owner_lane"] = "another-lane"
	writeLaneEvent(t, filepath.Dir(a.Jobs), "00001.json", start, ready)
	if _, complete, _, err := a.StallAttemptSignals("j"); err != nil || !complete {
		t.Fatalf("before reprompt: complete=%v err=%v, want true and nil", complete, err)
	}
	a.Now = func() time.Time { return start.Add(2 * time.Second) }
	putEvent(t, a, "j", "job.reprompted", map[string]any{"reason": "completed_pane_busy"})
	if _, complete, _, err := a.StallAttemptSignals("j"); err != nil || complete {
		t.Fatalf("after reprompt: complete=%v err=%v, want false and nil", complete, err)
	}
}
