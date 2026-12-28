package fleetevent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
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

func TestPlacementShadowAccountsRedactsReasonT11295(t *testing.T) {
	const reason = "role_restricted: password=examplevalue"
	dir := t.TempDir()
	w := New(dir, "panewire", func() time.Time { return time.Unix(0, 0) })
	if !w.EmitEvent(Event{Kind: "placement_shadow", Shadow: &PlacementShadow{Accounts: []ShadowAccountReason{{
		AccountKey: "account", Pool: "pool", Hosts: []string{"host"}, Reasons: []string{reason},
	}}}}) {
		t.Fatal("event was not written")
	}
	line, err := os.ReadFile(filepath.Join(dir, "events", FileName))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(line), "examplevalue") || !strings.Contains(string(line), "redacted") {
		t.Fatalf("account reason was not safely redacted: %s", line)
	}
}
