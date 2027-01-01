package panewire

import (
	"testing"

	"github.com/mgh3326/panewire/internal/fleet"
)

// A record the hub builds from a trace for a placed job carries the raise mark
// as its reason; a job that was not placed, or that landed on another seat than
// the marked one, carries none.
func TestHubPlacementRecordUnusedRaiseReason(t *testing.T) {
	const mark = "raised from sonnet@medium: 70 % unused, reset in 8 h"
	task := hubSpawnTask{Job: "job-a", Attempt: 1, Status: "done"}
	for name, tc := range map[string]struct {
		outcome      hubSpawnOutcome
		state, want  string
		wantDecision string
	}{
		"placed":                   {outcome: hubSpawnOutcome{NodeResult: true, Profile: "opus"}, want: mark, wantDecision: "placed"},
		"placed on direct state":   {outcome: hubSpawnOutcome{NodeResult: true}, state: "hub_down", want: "hub_down; " + mark, wantDecision: "placed"},
		"another seat launched":    {outcome: hubSpawnOutcome{NodeResult: true, Profile: "sonnet"}, wantDecision: "placed"},
		"refused before the claim": {outcome: hubSpawnOutcome{NodeResult: true, RC: 70, Stage: "placement", Reason: "refused"}, want: "refused", wantDecision: "refused"},
	} {
		t.Run(name, func(t *testing.T) {
			task.Outcome = tc.outcome
			trace := fleet.PlacementTrace{Profile: "opus", Chosen: "host-a", StateReason: tc.state, Raised: mark}
			got := hubPlacementRecord(task, trace, 1)
			if got.Outcome != tc.wantDecision || got.Reason != tc.want {
				t.Fatalf("record %s %q, want %s %q", got.Outcome, got.Reason, tc.wantDecision, tc.want)
			}
		})
	}
}
