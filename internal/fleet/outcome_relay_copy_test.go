package fleet

import (
	"encoding/json"
	"fmt"
	"testing"
)

// relayCopyEvent is the event a job's ledger reads for the relay copy `panewire
// emit` files: the flat record emitRecord (emit.go) marshals, with no payload.
// The literal is that record's shape; this package cannot import emitRecord.
func relayCopyEvent(t *testing.T, kind string) Event {
	t.Helper()
	literal := fmt.Sprintf(`{"type":%q,"kind":%q,"job_id":"j","epoch":1,"created_at":"2026-12-29T00:00:00Z","owner_lane":"owner","pane_id":"w:p1","report_path":"/jobs/j/report.md"}`, kind, kind)
	var ev Event
	if err := json.Unmarshal([]byte(literal), &ev); err != nil {
		t.Fatal(err)
	}
	if ev.Payload != nil {
		t.Fatalf("relay copy decoded with a payload: %v", ev.Payload)
	}
	return ev
}

// ledgerRoundEvent is a ledger record with a payload, decoded from a literal of
// the shape the done and escalate writers append (lifecycle_done.go).
func ledgerRoundEvent(t *testing.T, literal string) Event {
	t.Helper()
	var ev Event
	if err := json.Unmarshal([]byte(literal), &ev); err != nil {
		t.Fatal(err)
	}
	return ev
}

func TestOutcomeRoundsSkipsRelayCopy(t *testing.T) {
	completed := ledgerRoundEvent(t, `{"kind":"job.completed","payload":{"report":"/jobs/j/report.md","report_sha256":"aa","question":""}}`)
	escalated := ledgerRoundEvent(t, `{"kind":"job.escalate","payload":{"report":"/jobs/j/report.md","report_sha256":"bb","question":"which?"}}`)
	cases := []struct {
		name   string
		events []Event
		want   int
	}{
		{"completion with its copy", []Event{completed, relayCopyEvent(t, "job.completed")}, 1},
		{"two completions, each with its copy", []Event{completed, relayCopyEvent(t, "job.completed"), completed, relayCopyEvent(t, "job.completed")}, 2},
		{"completion pair then an escalation pair", []Event{completed, relayCopyEvent(t, "job.completed"), escalated, relayCopyEvent(t, "job.escalate")}, 2},
		{"escalation pair alone", []Event{escalated, relayCopyEvent(t, "job.escalate")}, 1},
		{"only a copy, no ledger record", []Event{relayCopyEvent(t, "job.completed")}, 1},
		{"payload record only", []Event{completed}, 1},
		{"no end", nil, 1},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := outcomeRounds(Job{ID: "j", Events: tc.events}); got != tc.want {
				t.Fatalf("outcomeRounds = %d, want %d", got, tc.want)
			}
		})
	}
}
