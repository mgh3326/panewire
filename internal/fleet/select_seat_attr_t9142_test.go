package fleet

import (
	"context"
	"testing"
)

func policySeatAttrFixture(t *testing.T, twoHosts bool) (*App, Spawn) {
	t.Helper()
	rows := rankedSeatRows()[:2:2]
	a, s, q := selFixture(t, "B", rows, nil, nil)
	const firstKey = ccKeyA
	const secondKey = ccKeyB
	now := a.Now()
	firstView := riskPool(90, 100)  // urgency 0.10
	secondView := riskPool(85, 100) // urgency 0.15
	src := &fakePlacementSource{
		hosts:    []HostView{{Name: "mac-b", Connected: true}},
		presence: []PresenceRecord{{HostID: "mac-b", AccountKey: firstKey, LastSeen: now}},
		accounts: map[string]SharedAccount{
			firstKey: {Key: firstKey, Observed: true, Fresh: true, MeasuredAt: now, Quota: &firstView},
		},
	}
	a.Config.Local["omp_commandcode"] = true
	a.Config.Hosts = map[string]map[string]any{"mac-b": {"omp_commandcode": true}}
	a.Config.HostOrder = []string{"mac-b"}
	if twoHosts {
		src.hosts = append(src.hosts, HostView{Name: "cloud-small", Connected: true, LoadRatio: ptrF(0.5)})
		src.hosts[0].LoadRatio = ptrF(0.1)
		src.presence = append(src.presence, PresenceRecord{HostID: "cloud-small", AccountKey: secondKey, LastSeen: now})
		src.accounts[secondKey] = SharedAccount{Key: secondKey, Observed: true, Fresh: true, MeasuredAt: now, Quota: &secondView}
		a.Config.Hosts["cloud-small"] = map[string]any{"omp_commandcode": true}
		a.Config.HostOrder = append(a.Config.HostOrder, "cloud-small")
	}
	a.Source = src
	q.GateDo = gatePools(map[string]string{"omp-dsflash41": "commandcode"})
	return a, s
}

func TestPolicySeatAttributionUsesAdmittingHostOrder_T9142(t *testing.T) {
	a, s := policySeatAttrFixture(t, true)
	sel, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatalf("%v; record=%v", err, sel.record())
	}
	if got := chosenRung(sel); got != "omp-dsflash41@high" || sel.chosen.host != "mac-b" {
		t.Fatalf("chosen %s on %s, want omp-dsflash41@high on mac-b", got, sel.chosen.host)
	}
	if got := candOutcome(sel.record(), "omp-dsflash41", "high")["seat_source"]; got != "policy" {
		t.Fatalf("chosen seat_source = %v, want policy", got)
	}
}

func TestPolicySeatAttributionSingleHostRemainsUnchanged_T9142(t *testing.T) {
	a, s := policySeatAttrFixture(t, false)
	sel, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatalf("%v; record=%v", err, sel.record())
	}
	rec := sel.record()
	if got := candOutcome(rec, "omp-dsflash41", "high")["seat_source"]; got != "policy" {
		t.Fatalf("high seat_source = %v, want policy", got)
	}
	if got := candOutcome(rec, "omp-dsflash41", "low")["seat_source"]; got != nil {
		t.Fatalf("low seat_source = %v, want no attribution", got)
	}
}
