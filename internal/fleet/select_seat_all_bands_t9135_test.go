package fleet

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func allBandSeatPick(t *testing.T, grade string, rows []CatalogRow, pools map[string]PoolView, policy string) *selPlan {
	t.Helper()
	var present []string
	gates := map[string]string{}
	for _, row := range rows {
		if !slices.Contains(present, row.Pool) {
			present = append(present, row.Pool)
		}
		gates[row.Profile] = row.Pool
	}
	a, s, q := selFixture(t, grade, rows, pools, present)
	q.GateDo = gatePools(gates)
	a.Config.Local["omp_commandcode"] = true
	if policy != "" {
		a.Config.Local["pool_policy"] = policy
	}
	sel, err := a.selectProfile(context.Background(), s)
	if err != nil {
		t.Fatal(err)
	}
	return sel
}

func allBandSeatOrder(sel *selPlan, omitPool string) []string {
	var order []string
	for _, c := range sel.ranked {
		if c.row.Pool != omitPool {
			order = append(order, fmt.Sprintf("%s@%s, %s, %s", c.row.Profile, c.row.Effort, c.row.Pool, c.tierName))
		}
	}
	return order
}

func firstCommandCodeSeat(sel *selPlan) int {
	return slices.IndexFunc(sel.ranked, func(c *selCand) bool { return c.row.Pool == "commandcode" })
}

func TestPolicySeatInEveryBand_T9135(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	for _, tc := range []struct {
		name, tier string
		urgency    float64
		risk, muse bool
	}{
		{name: "waste_with_muse", tier: "waste", urgency: 0.1, muse: true},
		{name: "waste_without_muse", tier: "waste", urgency: 0.1},
		{name: "ranked", tier: "ranked", urgency: -0.1},
		{name: "waste_risk", tier: "waste", urgency: 0.3, risk: true, muse: true},
	} {
		for _, grade := range []string{"B", "C"} {
			t.Run(tc.name+"/"+grade, func(t *testing.T) {
				rows := rankedSeatRows()[:2:2]
				if tc.muse {
					rows = append(rows, CatalogRow{Profile: "omp-musespark13c", Effort: "high", Grade: "B", Pool: "commandcode", Gate: "default", ModelID: "muse"})
				}
				sel := allBandSeatPick(t, grade, rows, map[string]PoolView{"commandcode": rankedView(tc.urgency)}, "")
				i := firstCommandCodeSeat(sel)
				if i < 0 {
					t.Fatal("Command Code has no candidate")
				}
				first := sel.ranked[i]
				if first.tierName != tc.tier || first.risk != tc.risk {
					t.Fatalf("first candidate tier=%s risk=%t, want tier=%s risk=%t", first.tierName, first.risk, tc.tier, tc.risk)
				}
				if first.row.Profile != "omp-dsflash41" || first.row.Effort != "high" || chosenRung(sel) != "omp-dsflash41@high" {
					t.Fatalf("first candidate %s@%s, chosen %s, want omp-dsflash41@high", first.row.Profile, first.row.Effort, chosenRung(sel))
				}
				if got := candOutcome(sel.record(), "omp-dsflash41", "high")["seat_source"]; got != "policy" {
					t.Fatalf("seat_source = %v, want policy", got)
				}
			})
		}
	}
}

func allBandSeatPolicy(t *testing.T, edit func(*PoolPolicy)) string {
	t.Helper()
	policy, err := LoadPoolPolicy("")
	if err != nil {
		t.Fatal(err)
	}
	edit(&policy)
	body, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "pool-order.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestPolicySeatKeepsOtherPoolOrder_T9135(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	without := allBandSeatPolicy(t, func(p *PoolPolicy) { p.Seats = nil })
	rows := append(rankedSeatRows(), CatalogRow{Profile: "devin-swe2-medium", Effort: "medium", Grade: "A", Pool: "devin", Gate: "default", ModelID: "swe-2-medium"})
	rows[3].Grade = "A"
	for _, tc := range []struct {
		name    string
		urgency float64
	}{{"waste", 0.1}, {"waste_risk", 0.3}} {
		t.Run(tc.name, func(t *testing.T) {
			pools := map[string]PoolView{"commandcode": rankedView(tc.urgency), "codex": rankedView(0.1), "claude": rankedView(-0.1)}
			with := allBandSeatPick(t, "B", rows, pools, "")
			noSeat := allBandSeatPick(t, "B", rows, pools, without)
			got, want := allBandSeatOrder(with, "commandcode"), allBandSeatOrder(noSeat, "commandcode")
			if len(want) != 3 || !slices.Equal(got, want) || firstCommandCodeSeat(with) != firstCommandCodeSeat(noSeat) {
				t.Fatalf("pool order changed: with %v, without %v", allBandSeatOrder(with, ""), allBandSeatOrder(noSeat, ""))
			}

			with = allBandSeatPick(t, "A", rows, pools, "")
			noSeat = allBandSeatPick(t, "A", rows, pools, without)
			if got, want := allBandSeatOrder(with, ""), allBandSeatOrder(noSeat, ""); !slices.Equal(got, want) {
				t.Fatalf("grade A: with %v, without %v", got, want)
			}
		})
	}

	pools := map[string]PoolView{"commandcode": rankedView(0.1), "codex": rankedView(0.1)}
	t.Logf("waste observation with seats: %q", allBandSeatOrder(allBandSeatPick(t, "B", rows[:3], pools, ""), ""))
	t.Logf("waste observation without seats: %q", allBandSeatOrder(allBandSeatPick(t, "B", rows[:3], pools, without), ""))
}

func TestPolicySeatFallsBack_T9135(t *testing.T) {
	t.Setenv("PANEWIRE_POOL_POLICY", "")
	pools := map[string]PoolView{"commandcode": rankedView(-0.1)}
	t.Run("absent", func(t *testing.T) {
		rows := rankedSeatRows()[:1]
		without := allBandSeatPolicy(t, func(p *PoolPolicy) { p.Seats = nil })
		got := allBandSeatOrder(allBandSeatPick(t, "B", rows, pools, ""), "")
		want := allBandSeatOrder(allBandSeatPick(t, "B", rows, pools, without), "")
		if len(want) != 1 || !slices.Equal(got, want) {
			t.Fatalf("with %v, without %v", got, want)
		}
	})
	t.Run("different_band", func(t *testing.T) {
		rows := rankedSeatRows()[:2]
		rows[0].ModelID = "free-model"
		free := func(p *PoolPolicy) {
			p.Free = append(p.Free, FreeSet{Pool: "commandcode", Models: []string{"free-model"}})
		}
		with := allBandSeatPolicy(t, free)
		without := allBandSeatPolicy(t, func(p *PoolPolicy) {
			free(p)
			p.Seats = nil
		})
		sel := allBandSeatPick(t, "B", rows, pools, with)
		got := allBandSeatOrder(sel, "")
		want := allBandSeatOrder(allBandSeatPick(t, "B", rows, pools, without), "")
		if len(want) != 2 || !slices.Equal(got, want) || sel.ranked[0].tierName != "free" || sel.ranked[0].row.Effort != "low" {
			t.Fatalf("with %v, without %v; want the low row first in free", got, want)
		}
	})
}
