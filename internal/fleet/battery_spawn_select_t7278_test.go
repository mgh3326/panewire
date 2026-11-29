package fleet

import (
	"context"
	"testing"
)

// hk 7278 measurement: a spawn that names its host (--host remote) reads the
// hub's per-host reason in newSelPresence. A reason containing not_accepting
// marks the named host excluded, so selection cannot pick it. With the battery
// spawn switch on, the hub reports the host without on_battery; a power_unknown
// reason still excludes it.
func TestNamedHostExcludedOnlyByTheHubReason_t7278(t *testing.T) {
	for _, tc := range []struct {
		name, reason string
		excluded     bool
	}{
		{"on battery, switch off", "not_accepting(on_battery)", true},
		{"on battery, switch on", "", false},
		{"power unknown", "not_accepting(power_unknown)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := placementApp(t, nil)
			a.Config.Local = map[string]any{"spawn": false}
			a.Config.Hosts = map[string]map[string]any{"remote": {}}
			a.Config.HostOrder = []string{"remote"}
			a.Source = &fakePlacementSource{hosts: []HostView{{Name: "remote", Connected: true, Reason: tc.reason}}}
			sp := a.newSelPresence(context.Background(), Spawn{Host: "remote"}, selReq{})
			var got *selHost
			for i := range sp.hosts {
				if sp.hosts[i].name == "remote" {
					got = &sp.hosts[i]
				}
			}
			if got == nil {
				t.Fatal("the named host is not a selection candidate")
			}
			if got.excluded != tc.excluded {
				t.Fatalf("excluded=%t fit=%q, want excluded=%t", got.excluded, got.fit, tc.excluded)
			}
		})
	}
}
