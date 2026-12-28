package fleet

import (
	"fmt"
	"reflect"
	"testing"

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
	got := placementShadowAccounts(p)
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
	if got := placementShadowAccounts(&selPlan{cands: []*selCand{dropped, band}}); !reflect.DeepEqual(got, []fleetevent.ShadowAccountReason{{Pool: "pool", Hosts: []string{}, Reasons: []string{"pool_cooling"}}}) {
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
	got := placementShadowAccounts(p)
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
	got := placementShadowAccounts(&selPlan{cands: cands})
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
