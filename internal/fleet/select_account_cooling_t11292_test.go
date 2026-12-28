package fleet

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	coolKeyA = "claude:000000000000000a"
	coolKeyB = "claude:000000000000000b"
)

// accountCoolingFixture is one claude pool with two accounts: a host holds one
// claude account, so mac-a holds A and mac-b holds B. A has the more headroom,
// so it is the choice until something holds it.
func accountCoolingFixture(t *testing.T) (*App, Spawn) {
	t.Helper()
	rows := []CatalogRow{{Profile: "sonnet", Effort: "high", Grade: "A", Pool: "claude", Gate: "default", ModelID: "m"}}
	a, s, q := selFixture(t, "A", rows, nil, nil)
	src := &fakePlacementSource{accounts: map[string]SharedAccount{}}
	for host, key := range map[string]string{"mac-a": coolKeyA, "mac-b": coolKeyB} {
		view := riskPool(20, 100)
		if key == coolKeyB {
			view = riskPool(60, 100)
		}
		src.presence = append(src.presence, PresenceRecord{HostID: host, AccountKey: key, LastSeen: a.Now()})
		src.accounts[key] = SharedAccount{Key: key, Observed: true, Fresh: true, MeasuredAt: a.Now().Add(-time.Minute), Quota: &view}
	}
	src.hosts = []HostView{{Name: "mac-a", Connected: true}, {Name: "mac-b", Connected: true}}
	a.Source = src
	a.Config.Hosts = map[string]map[string]any{"mac-a": {}, "mac-b": {}}
	a.Config.HostOrder = []string{"mac-a", "mac-b"}
	q.GateDo = gatePools(map[string]string{"sonnet": "claude"})
	a.planOnly = true
	return a, s
}

// A hold keyed by an account key drops that account's candidates as
// pool_cooling and leaves the pool's other account placeable, until the reset
// (hk 11292). A band key still holds the whole pool.
func TestAccountCoolingDropsOnlyThatAccount_T11292(t *testing.T) {
	a, s := accountCoolingFixture(t)
	now := a.Now()
	clock := now
	a.Now = func() time.Time { return clock }
	reset := now.Add(40 * time.Minute)
	a.State = &fakeStateReader{snap: FleetSnapshot{Cooling: map[string]time.Time{coolKeyA: reset}}}

	sel, err := a.selectProfile(context.Background(), s)
	if err != nil || sel.chosen == nil {
		t.Fatalf("no choice: %v", err)
	}
	if sel.chosen.accountKey != coolKeyB {
		t.Fatalf("chose %s, want %s", sel.chosen.accountKey, coolKeyB)
	}
	if got := ccCandidates(sel)[coolKeyA]; got.outcome != "dropped:pool_cooling" || got.reason != "pool_cooling" {
		t.Fatalf("held account: outcome %q reason %q, want pool_cooling", got.outcome, got.reason)
	}
	if got := ccRecordRow(t, sel.record(), coolKeyA)["reason"]; got != "pool_cooling" {
		t.Fatalf("record reason = %v, want pool_cooling", got)
	}

	clock = reset
	sel, err = a.selectProfile(context.Background(), s)
	if err != nil || sel.chosen == nil {
		t.Fatalf("no choice at the reset: %v", err)
	}
	if sel.chosen.accountKey != coolKeyA {
		t.Fatalf("chose %s at the reset, want %s", sel.chosen.accountKey, coolKeyA)
	}

	// The same stop as a band hold drops both.
	a, s = accountCoolingFixture(t)
	a.State = &fakeStateReader{snap: FleetSnapshot{Cooling: map[string]time.Time{"claude": reset}}}
	sel, err = a.selectProfile(context.Background(), s)
	if err == nil {
		t.Fatalf("a band hold left %s placeable", sel.chosen.accountKey)
	}
	for _, c := range sel.cands {
		if c.reason != "pool_cooling" {
			t.Fatalf("band hold: %s reads %q, want pool_cooling", c.accountKey, c.reason)
		}
	}
}

// A held account is not measured, and reads pool_cooling whatever its stored
// reading says, as a held band does.
func TestAccountCoolingDoesNotMeasureTheHeldAccount_T11292(t *testing.T) {
	a, s := accountCoolingFixture(t)
	src := a.Source.(*fakePlacementSource)
	stale := src.accounts[coolKeyA]
	stale.Fresh, stale.Quota = false, nil
	src.accounts[coolKeyA] = stale
	a.State = &fakeStateReader{snap: FleetSnapshot{Cooling: map[string]time.Time{coolKeyA: a.Now().Add(time.Hour)}}}

	sel, err := a.selectProfile(context.Background(), s)
	if err != nil || sel.chosen == nil {
		t.Fatalf("no choice: %v", err)
	}
	held := ccCandidates(sel)[coolKeyA]
	if held.reason != "pool_cooling" || held.code != "" || len(held.judgments) != 0 {
		t.Fatalf("held account: reason %q code %q judgments %+v, want pool_cooling and nothing judged", held.reason, held.code, held.judgments)
	}
}

// When every account of the only rung that passes is held, the consult floor
// counts the row and falls back exactly as with a band hold, and a selection
// that ends with nothing refuses with the same outcome (hk 11292). codex holds
// account ...02 in the consult fixture (selFixture numbers present pools).
func TestConsultFloorAllAccountsCoolingReadsAsBandCooling_T11292(t *testing.T) {
	const codexKey = "codex:0000000000000002"
	for name, tc := range map[string]struct {
		rows    []CatalogRow
		present []string
		grade   string
	}{
		"falls back to the asker's grade": {
			rows:    []CatalogRow{consultFloorRung("codex-sol", "high", "S", "codex"), consultFloorRung("opus", "high", "S", "claude")},
			present: consultFloorBothPools, grade: "S",
		},
		"refused with the held rung alone": {
			rows:    []CatalogRow{consultFloorRung("codex-sol", "high", "SS", "codex")},
			present: consultFloorBothPools, grade: "S+",
		},
		"refused beside a rung with no presence": {
			rows:    []CatalogRow{consultFloorRung("opus", "high", "SS", "claude"), consultFloorRung("codex-sol", "high", "SS", "codex")},
			present: []string{"devin", "codex"}, grade: "S+",
		},
	} {
		t.Run(name, func(t *testing.T) {
			run := func(key string) (chosen, refusal, fallback string, reasons []string) {
				sel, err := consultFloorSelectWith(t, consultFloorOpts{cooling: []string{key}}, tc.rows, tc.present, tc.grade, "")
				if err != nil {
					refusal = err.Error()
				}
				if sel.chosen != nil {
					chosen = sel.chosen.seat.Canon
				}
				fallback = sel.req.fallback
				for _, c := range sel.cands {
					if strings.HasPrefix(c.outcome, "dropped:") {
						reasons = append(reasons, c.row.Profile+":"+c.reason)
					}
				}
				slices.Sort(reasons)
				return chosen, refusal, fallback, reasons
			}
			bandChosen, bandRefusal, bandFallback, bandReasons := run("codex")
			chosen, refusal, fallback, reasons := run(codexKey)
			if !slices.Contains(bandReasons, "codex-sol:pool_cooling") {
				t.Fatalf("the band hold did not drop codex-sol: %v", bandReasons)
			}
			if chosen != bandChosen || refusal != bandRefusal || fallback != bandFallback || !slices.Equal(reasons, bandReasons) {
				t.Fatalf("account hold: chosen %q refusal %q fallback %q drops %v\nband hold: chosen %q refusal %q fallback %q drops %v",
					chosen, refusal, fallback, reasons, bandChosen, bandRefusal, bandFallback, bandReasons)
			}
		})
	}
}
