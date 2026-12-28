package fleet

import (
	"context"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/fleetevent"
)

func TestPlacementShadowAccountsReasonsT11295(t *testing.T) {
	chosen := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "chosen", host: "first"}
	quota := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "quota", hosts: []selHost{{name: "first"}}, holders: []selHost{{name: "first"}}, reason: "pool_cooling"}
	later := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "later", hosts: []selHost{{name: "later"}}, holders: []selHost{{name: "later"}}}
	down := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "down", hosts: []selHost{{name: "down"}}, holders: []selHost{{name: "down"}}}
	p := &selPlan{chosen: chosen, cands: []*selCand{chosen, quota, later, down}, hosts: []hostTrace{
		{host: selHost{name: "first"}, rank: 1, outcome: "chosen"},
		{host: selHost{name: "later"}, rank: 2, outcome: "not_tried"},
		{host: selHost{name: "down"}, rank: 3, outcome: "host_unavailable:probe"},
	}}
	got := placementShadowAccounts(p, map[*selCand]map[string]int{
		later: {"later": 1},
		down:  {"down": 1},
	})
	want := []fleetevent.ShadowAccountReason{
		{AccountKey: "down", Pool: "pool", Hosts: []string{"down"}, Reasons: []string{"host_down"}},
		{AccountKey: "later", Pool: "pool", Hosts: []string{"later"}, Reasons: []string{"host_not_reached"}},
		{AccountKey: "quota", Pool: "pool", Hosts: []string{"first"}, Reasons: []string{"pool_cooling"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("accounts = %#v, want %#v", got, want)
	}
}

func TestPlacementShadowAccountsOmitRequestDropsAndKeepPoolHoldT11295(t *testing.T) {
	dropped := &selCand{row: CatalogRow{Pool: "pool"}, reason: "family_excluded"}
	band := &selCand{row: CatalogRow{Pool: "pool"}, reason: "pool_cooling"}
	if got := placementShadowAccounts(&selPlan{cands: []*selCand{dropped, band}}, nil); !reflect.DeepEqual(got, []fleetevent.ShadowAccountReason{{Pool: "pool", Hosts: []string{}, Reasons: []string{"pool_cooling"}}}) {
		t.Fatalf("accounts = %#v", got)
	}
}

func TestPlacementShadowAccountsBelowChoiceAndSecondPassT11295(t *testing.T) {
	chosen := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "chosen", host: "first"}
	below := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "below", hosts: []selHost{{name: "first"}}, holders: []selHost{{name: "first"}}}
	waiting := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "waiting", announced: &AnnouncedResetRef{Pace: "over"}, hosts: []selHost{{name: "later"}}, holders: []selHost{{name: "later"}}}
	p := &selPlan{chosen: chosen, cands: []*selCand{chosen, below, waiting}, hosts: []hostTrace{
		{host: selHost{name: "first"}, rank: 1, outcome: "chosen"},
		{host: selHost{name: "later"}, rank: 2, outcome: "not_tried"},
	}}
	got := placementShadowAccounts(p, map[*selCand]map[string]int{below: {"first": 1}, waiting: {"later": 2}})
	want := []fleetevent.ShadowAccountReason{
		{AccountKey: "below", Pool: "pool", Hosts: []string{"first"}, Reasons: []string{"below_choice"}},
		{AccountKey: "waiting", Pool: "pool", Hosts: []string{"later"}, Reasons: []string{"second_pass"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("accounts = %#v, want %#v", got, want)
	}
}

func TestPlacementShadowAccountsLimitSortedT11295(t *testing.T) {
	cands := make([]*selCand, 20)
	for i := range cands {
		cands[i] = &selCand{row: CatalogRow{Pool: "pool"}, accountKey: fmt.Sprintf("account-%02d", 19-i), reason: "stale_reading"}
	}
	got := placementShadowAccounts(&selPlan{cands: cands}, nil)
	if len(got) != 16 {
		t.Fatalf("accounts = %d, want 16", len(got))
	}
	for i, account := range got {
		if want := fmt.Sprintf("account-%02d", i); account.AccountKey != want {
			t.Fatalf("account %d = %q, want %q", i, account.AccountKey, want)
		}
	}
}

func TestSafePlacementShadowAccountsDropsPanicT11295(t *testing.T) {
	got := recoverPlacementShadowAccounts(func() []fleetevent.ShadowAccountReason { panic("fixture") })
	if got != nil {
		t.Fatalf("accounts = %#v, want nil after panic", got)
	}
}

func TestPlacementShadowAccountsCoolingRequestFilterT11295(t *testing.T) {
	excluded := &selCand{row: CatalogRow{Pool: "pool"}, reason: "pool_cooling", shadowRequestFiltered: true}
	eligible := &selCand{row: CatalogRow{Pool: "pool"}, reason: "pool_cooling"}
	got := placementShadowAccounts(&selPlan{cands: []*selCand{excluded, eligible}}, nil)
	want := []fleetevent.ShadowAccountReason{{Pool: "pool", Hosts: []string{}, Reasons: []string{"pool_cooling"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("accounts = %#v, want %#v", got, want)
	}
	if got := placementShadowAccounts(&selPlan{cands: []*selCand{excluded}}, nil); len(got) != 0 {
		t.Fatalf("request-filtered cooling rung produced %#v", got)
	}
}

func TestSelectMarksCoolingRequestFilteredRungT11295(t *testing.T) {
	a, s := accountCoolingFixture(t)
	a.State = &fakeStateReader{snap: FleetSnapshot{Cooling: map[string]time.Time{"claude": a.Now().Add(time.Hour)}}}
	route, err := a.routeFor(context.Background(), s.Role, s.RoutingRole)
	if err != nil {
		t.Fatal(err)
	}
	req := selReq{grade: "A", gradeSource: "flag", t: s.T, role: s.Role, route: route, excludeProfiles: []string{"sonnet"}}
	p, _ := a.selectFor(context.Background(), s, req)
	if p == nil || len(p.cands) != 1 || !p.cands[0].shadowRequestFiltered {
		t.Fatalf("filtered cooling candidates = %#v", p)
	}
	if got := placementShadowAccounts(p, nil); len(got) != 0 {
		t.Fatalf("filtered cooling rung entered shadow accounts: %#v", got)
	}
}

func TestPlacementShadowAccountsTracksPassPerHostT11295(t *testing.T) {
	chosen := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "chosen", host: "first"}
	paced := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "paced", behindCredit: true,
		hosts: []selHost{{name: "first"}, {name: "later"}}, holders: []selHost{{name: "first"}, {name: "later"}}}
	p := &selPlan{chosen: chosen, cands: []*selCand{chosen, paced}, hosts: []hostTrace{
		{host: selHost{name: "first"}, rank: 1, outcome: "chosen"},
		{host: selHost{name: "later"}, rank: 2, outcome: "not_tried"},
	}}
	got := placementShadowAccounts(p, map[*selCand]map[string]int{paced: {"first": 1, "later": 2}})
	want := []fleetevent.ShadowAccountReason{{AccountKey: "paced", Pool: "pool", Hosts: []string{"first", "later"}, Reasons: []string{"below_choice", "second_pass"}}}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("accounts = %#v, want %#v", got, want)
	}
}

func TestPlacementShadowAccountsDownSkippedTryT11295(t *testing.T) {
	chosen := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "chosen", host: "first"}
	skipped := &selCand{row: CatalogRow{Pool: "pool"}, accountKey: "skipped", hosts: []selHost{{name: "first"}}, holders: []selHost{{name: "first"}}}
	p := &selPlan{chosen: chosen, cands: []*selCand{chosen, skipped}, hosts: []hostTrace{{
		host: selHost{name: "first"}, rank: 1, outcome: "all_refused",
		tries: []hostTry{{cand: skipped, result: "skipped", reason: "host_unavailable:gate_timeout"}},
	}}}
	got := placementShadowAccounts(p, map[*selCand]map[string]int{skipped: {"first": 1}})
	if len(got) != 1 || !reflect.DeepEqual(got[0].Reasons, []string{"host_down"}) {
		t.Fatalf("accounts = %#v, want host_down", got)
	}
}
