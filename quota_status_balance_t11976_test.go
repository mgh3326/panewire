package panewire

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// t11976: `panewire quota status` shows a commandcode account's remaining
// credits (the stored reading's balance) and, when the balance alone refuses the
// account, the refusal in the gate's form. The gate side of the same rule is
// TestCommandcodeBalanceGate_t5138 in internal/fleet, which asserts the same
// refusal text at 0.99 and 1; both read fleet.CreditBalanceRefusal.

// t11976BalanceA is the balance text of account A's "remaining" value in
// omp_usage_two_accounts.json (account B keeps the fixture's value).
const t11976BalanceA = "17.5330931265"

// t11976Reading is the status JSON fields this test reads. A nil pointer is an
// absent field, which is what the contract says for an unknown balance.
type t11976Reading struct {
	Pool    string   `json:"pool"`
	Account string   `json:"account"`
	Balance *float64 `json:"balance"`
	Refused *string  `json:"refused"`
}

// t11976Status stores omp's two-account commandcode report in a fake shared
// store and runs `panewire quota status` with args. Account A's balance is set
// to balanceA; an empty balanceA removes every balance row, so the readings
// carry no balance at all. It returns stdout, stderr and the exit code.
func t11976Status(t *testing.T, balanceA string, args ...string) (string, string, int) {
	t.Helper()
	t.Setenv("PATH", t.TempDir())
	hosts := filepath.Join(t.TempDir(), "hosts.toml")
	if err := os.WriteFile(hosts, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("FLEET_HOSTS_CONFIG", hosts)
	report := commandcodeFixture(t, "omp_usage_two_accounts.json")
	if balanceA == "" {
		report = bytes.ReplaceAll(report, []byte(`"commandcode:balance"`), []byte(`"commandcode:unread"`))
	} else {
		report = bytes.Replace(report, []byte(t11976BalanceA), []byte(balanceA), 1)
	}
	store := newAccountStore(t)
	spawn := claudeStore(t, store.server.URL)
	source := commandcodeTestSource(spawn, &ompFake{output: report})
	if _, _, err := source.RefreshAccounts(t.Context()); err != nil {
		t.Fatal(err)
	}
	previous := quotaCLISource
	t.Cleanup(func() { quotaCLISource = previous })
	quotaCLISource = func(pool string) *nativeQuotaSource {
		switch pool {
		case "commandcode":
			return source
		case "claude":
			return claudeTestSource(spawn, claudeLoginFiles(claudeSecret, claudeTestNow.Add(time.Hour)), claudeAPIReply(500, ""))
		}
		return &nativeQuotaSource{Pool: pool, Now: func() time.Time { return claudeTestNow }}
	}
	var out, errOut bytes.Buffer
	code := runQuotaCLI(append([]string{"status"}, args...), &out, &errOut)
	return out.String(), errOut.String(), code
}

// t11976CommandcodeReadings decodes the commandcode readings of a status JSON
// document, keyed by account.
func t11976CommandcodeReadings(t *testing.T, doc string) map[string]t11976Reading {
	t.Helper()
	var status struct {
		Hosts []struct {
			Readings []t11976Reading `json:"readings"`
		} `json:"hosts"`
	}
	if err := json.Unmarshal([]byte(doc), &status); err != nil {
		t.Fatalf("status --json is not JSON: %v\n%s", err, doc)
	}
	readings := map[string]t11976Reading{}
	for _, host := range status.Hosts {
		for _, r := range host.Readings {
			if r.Pool == "commandcode" {
				readings[r.Account] = r
			}
		}
	}
	return readings
}

// t11976BalanceLine is account's balance row in the status table, or "" when
// the table has none.
func t11976BalanceLine(text, account string) string {
	for _, line := range strings.Split(text, "\n") {
		f := strings.Fields(line)
		if len(f) >= 4 && f[1] == "commandcode" && f[2] == account && f[3] == "balance" {
			return line
		}
	}
	return ""
}

// TestQuotaStatusBalanceBelowOneCreditShowsRefusal_t11976: a stored balance of
// 0.065 shows in the JSON and in the table, and both name the refusal the gate
// prints. Account B keeps its balance and is not refused.
func TestQuotaStatusBalanceBelowOneCreditShowsRefusal_t11976(t *testing.T) {
	doc, errText, code := t11976Status(t, "0.0650882008", "--json")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errText)
	}
	readings := t11976CommandcodeReadings(t, doc)
	a, ok := readings[commandcodeFPA]
	if !ok {
		t.Fatalf("no commandcode reading for account A in %s", doc)
	}
	if a.Balance == nil || *a.Balance != 0.0650882008 {
		t.Fatalf("account A balance = %v, want 0.0650882008", a.Balance)
	}
	if a.Refused == nil || *a.Refused != "credit_exhausted balance=0.0650882008" {
		t.Fatalf("account A refused = %v, want credit_exhausted balance=0.0650882008", a.Refused)
	}
	if b := readings[commandcodeFPB]; b.Refused != nil {
		t.Fatalf("account B refused = %q, want none (its balance is %v)", *b.Refused, b.Balance)
	}

	text, errText, code := t11976Status(t, "0.0650882008")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errText)
	}
	line := t11976BalanceLine(text, commandcodeFPA)
	if line == "" {
		t.Fatalf("status table has no balance row for account A:\n%s", text)
	}
	if !strings.Contains(line, "0.0650882008") || !strings.Contains(line, "credit_exhausted balance=0.0650882008") {
		t.Fatalf("balance row = %q, want the number and the refusal", line)
	}
}

// TestQuotaStatusBalanceThresholdsMatchGate_t11976: the refusal is the gate's
// rule at the floor: below one credit (0.99) refuses, one credit and more
// (1, 25) shows the balance and refuses nothing.
func TestQuotaStatusBalanceThresholdsMatchGate_t11976(t *testing.T) {
	for _, tc := range []struct {
		balance float64
		text    string
		refused string
	}{
		{0.99, "0.99", "credit_exhausted balance=0.99"},
		{1, "1", ""},
		{25, "25", ""},
	} {
		t.Run(tc.text, func(t *testing.T) {
			doc, errText, code := t11976Status(t, tc.text, "--json")
			if code != 0 {
				t.Fatalf("exit %d: %s", code, errText)
			}
			a := t11976CommandcodeReadings(t, doc)[commandcodeFPA]
			if a.Balance == nil || *a.Balance != tc.balance {
				t.Fatalf("balance = %v, want %v", a.Balance, tc.balance)
			}
			if tc.refused == "" {
				if a.Refused != nil {
					t.Fatalf("refused = %q, want none", *a.Refused)
				}
			} else if a.Refused == nil || *a.Refused != tc.refused {
				t.Fatalf("refused = %v, want %q", a.Refused, tc.refused)
			}
			text, _, _ := t11976Status(t, tc.text)
			line := t11976BalanceLine(text, commandcodeFPA)
			if line == "" {
				t.Fatalf("status table has no balance row for account A:\n%s", text)
			}
			if got := strings.Contains(line, "credit_exhausted"); got != (tc.refused != "") {
				t.Fatalf("table refusal = %v for row %q, want %v", got, line, tc.refused != "")
			}
		})
	}
}

// TestQuotaStatusWithoutBalanceShowsNoBalance_t11976: a reading without a
// balance has no balance or refused field and no balance row, so a missing
// balance is never shown as zero.
func TestQuotaStatusWithoutBalanceShowsNoBalance_t11976(t *testing.T) {
	doc, errText, code := t11976Status(t, "", "--json")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errText)
	}
	if strings.Contains(doc, `"balance"`) || strings.Contains(doc, `"refused"`) {
		t.Fatalf("a reading without a balance carries balance fields: %s", doc)
	}
	text, errText, code := t11976Status(t, "")
	if code != 0 {
		t.Fatalf("exit %d: %s", code, errText)
	}
	for _, account := range []string{commandcodeFPA, commandcodeFPB} {
		if line := t11976BalanceLine(text, account); line != "" {
			t.Fatalf("status table shows a balance row without a balance: %q", line)
		}
	}
}
