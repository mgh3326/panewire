package fleet

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestPaneSweepConsultReportIgnoresAQuotaResumeMarker(t *testing.T) {
	f := newReportedConsult(t)
	pane := f.consult()
	f.report("c", consultReportBody, f.minute(reportMinute))
	f.now = f.minute(reportMinute + 5)
	putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
	f.now = f.minute(reportMinute + 15)
	putEvent(t, f.a, "c", "job.reprompted", map[string]any{"pane_id": pane, "reason": "quota_stop_resumed"})
	before := f.snapshot("c")

	f.at(dueMinute - 1)
	f.assertUntouched("c", before)
	f.at(dueMinute)
	f.assertCompleted("c", consultReportBody)
	if n := f.notices(); n != 1 {
		t.Fatalf("notices = %d", n)
	}
}

func TestPaneSweepConsultReportFinishesAcrossAQuotaResumeMarker(t *testing.T) {
	cases := map[string]struct {
		step          string
		directNotices int
	}{
		"intent written":     {step: "published", directNotices: 1},
		"hk holds settled":   {step: "settled", directNotices: 1},
		"hk holds announced": {step: "notified"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			f.now = f.minute(reportMinute + 5)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			stops := 0
			doneStepHook = func(_, step string) error {
				if step != tc.step || stops > 0 {
					return nil
				}
				stops++
				return errors.New("stopped after " + step)
			}
			t.Cleanup(func() { doneStepHook = nil })
			f.at(dueMinute)
			if stops != 1 {
				t.Fatalf("the %s step stopped %d times; events = %v", tc.step, stops, eventKindsOf(t, f.a, "c"))
			}
			f.now = f.minute(dueMinute + 1)
			putEvent(t, f.a, "c", "job.reprompted", map[string]any{"pane_id": pane, "reason": "quota_stop_resumed"})

			f.at(dueMinute + 2)
			f.at(dueMinute + 3)
			f.assertCompleted("c", consultReportBody)
			if n := f.notices(); n != tc.directNotices {
				t.Fatalf("notices = %d, want %d", n, tc.directNotices)
			}
		})
	}
}

func TestPaneSweepConsultReportARealRepromptAfterAQuotaResumeMarkerStillBlocks(t *testing.T) {
	for name, withMarker := range map[string]bool{"without a marker": false, "with a marker": true} {
		t.Run(name, func(t *testing.T) {
			f := newReportedConsult(t)
			pane := f.consult()
			f.report("c", consultReportBody, f.minute(reportMinute))
			f.now = f.minute(reportMinute + 5)
			putEvent(t, f.a, "c", "job.lost", map[string]any{"pane_id": pane, "reason": "quota_stop", "pool": "example"})
			if withMarker {
				f.now = f.minute(reportMinute + 15)
				putEvent(t, f.a, "c", "job.reprompted", map[string]any{"pane_id": pane, "reason": "quota_stop_resumed"})
			}
			f.now = f.minute(reportMinute + 20)
			putEvent(t, f.a, "c", "job.reprompted", map[string]any{"pane_id": pane})
			before := f.snapshot("c")

			f.at(dueMinute)
			f.assertUntouched("c", before)
		})
	}
}

func TestStallLastDeliveryStillCountsAQuotaResumeMarker(t *testing.T) {
	a := testApp(t)
	spawned := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	marked := spawned.Add(15 * time.Minute)
	if err := os.MkdirAll(filepath.Join(a.Jobs, "j", "events"), 0700); err != nil {
		t.Fatal(err)
	}
	putEventAt(t, a, "j", "job.spawned", map[string]any{"pane_id": "w:p1"}, spawned)
	putEventAt(t, a, "j", "job.reprompted", map[string]any{"pane_id": "w:p1", "reason": "quota_stop_resumed"}, marked)
	last, ok, err := a.StallLastDelivery("j")
	if err != nil || !ok || !last.Equal(marked) {
		t.Fatalf("StallLastDelivery = %v ok=%t err=%v, want %v", last, ok, err, marked)
	}
}
