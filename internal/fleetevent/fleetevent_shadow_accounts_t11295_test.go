package fleetevent

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestPlacementShadowAccountsBoundsAndOmissionT11295(t *testing.T) {
	accounts := make([]ShadowAccountReason, 20)
	for i := range accounts {
		accounts[i] = ShadowAccountReason{Pool: "pool", AccountKey: fmt.Sprintf("account-%02d", i), Hosts: []string{"host"}, Reasons: []string{
			"z_reason", "y_reason", "x_reason", "w_reason", "v_reason", "u_reason", "t_reason", "s_reason", "r_reason",
		}}
	}
	got := (&PlacementShadow{Accounts: accounts}).bounded()
	if len(got.Accounts) != MaxCandidates {
		t.Fatalf("accounts = %d, want %d", len(got.Accounts), MaxCandidates)
	}
	for i, account := range got.Accounts {
		if account.AccountKey != fmt.Sprintf("account-%02d", i) || len(account.Reasons) != 8 {
			t.Fatalf("account %d = %#v", i, account)
		}
		if !strings.Contains(strings.Join(account.Reasons, ","), "s_reason") {
			t.Fatalf("reasons not sorted and capped: %#v", account.Reasons)
		}
	}
	line, err := json.Marshal((&PlacementShadow{}).bounded())
	if err != nil || strings.Contains(string(line), `"accounts"`) {
		t.Fatalf("empty accounts field: %s (%v)", line, err)
	}
}
