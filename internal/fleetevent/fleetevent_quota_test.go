package fleetevent

import (
	"encoding/json"
	"math"
	"testing"
)

func TestQuotaLineBoundedAndUnmeasuredValuesAbsent(t *testing.T) {
	var got Event
	writer := &Writer{Sink: func(ev Event) { got = ev }}
	used, bad := 0.0, math.NaN()
	writer.EmitEvent(Event{Kind: "quota_reading", Outcome: "ok", Quota: &Quota{
		Pool: "Claude", Account: "claude:0123456789abcdef", Window: "7d", UsedPct: &used, UnusedPct: &bad,
	}})
	encoded, err := json.Marshal(got.Quota)
	if err != nil {
		t.Fatal(err)
	}
	// A measured 0 stays; an unwritable figure and an unset one are absent.
	if want := `{"pool":"claude","account":"claude:0123456789abcdef","window":"7d","used_pct":0}`; string(encoded) != want {
		t.Fatalf("quota = %s, want %s", encoded, want)
	}
}
