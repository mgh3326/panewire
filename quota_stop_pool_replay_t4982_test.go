package panewire

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// hk 4982: the node's single-screen observation recognises quota and credit
// stops. Pool-scoped API credits stay on the watcher path; Command Code credit
// uses the account-scoped quota-stop handoff.
func TestQuotaStopObservationReplaysT4982(t *testing.T) {
	kst := time.FixedZone("KST", 9*60*60)
	for _, tc := range []struct {
		name, fixture, screen string
		decided               bool
	}{
		{"codex usage limit", "codex-usage-limit-2026-11-16.txt", "", true},
		{"omp anthropic credit", "omp-anthropic-credit-2026-11-17.txt", "", false},
		{"omp Command Code credit", "", "Original error: 429 You have insufficient credits to make this request. Please purchase more credits to continue using the service. (type=rate_limit_error param=insufficient_quota)\n◔ DeepSeek V4.1 Flash\n", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			q, store, logs := quotaShadowFixture(t)
			screen := []byte(tc.screen)
			if tc.fixture != "" {
				var err error
				screen, err = os.ReadFile("testdata/quota-stop/" + tc.fixture)
				if err != nil {
					t.Fatal(err)
				}
			}
			q.read = func(context.Context, string) (string, error) { return string(screen), nil }
			now := time.Date(2026, 11, 16, 20, 25, 0, 0, kst)
			var announcedCredit time.Time
			if tc.name == "omp Command Code credit" {
				q.act = true
				q.announce = func(_ context.Context, _, _, _ string, stop quotastop.Stop) error {
					announcedCredit = stop.CreditExhaustedAt
					return nil
				}
			}
			q.observeBounded(context.Background(), quotaShadowWake("wake-4982"), now)

			line := ""
			for _, l := range strings.Split(logs.String(), "\n") {
				if strings.Contains(l, `msg="quota-stop observation"`) {
					line = l
				}
			}
			if !strings.Contains(line, "outcome=quota") || !strings.Contains(line, "basis=classifier") {
				t.Fatalf("observation log line: %q\nall logs:\n%s", line, logs)
			}
			var pool, decision, creditAt string
			if err := store.db.QueryRow(`SELECT pool,decision,credit_exhausted_at FROM quota_stop_decisions WHERE event_id='wake-4982'`).Scan(&pool, &decision, &creditAt); err != nil {
				t.Fatal(err)
			}
			if (decision != "") != tc.decided {
				t.Fatalf("decision = %q, want decided=%t", decision, tc.decided)
			}
			if tc.name == "omp Command Code credit" && (pool != "commandcode" || decision != "handover") {
				t.Fatalf("Command Code decision = pool %q decision %q, want account-scoped handover", pool, decision)
			}
			if tc.name == "omp Command Code credit" {
				want := now.UTC()
				if creditAt != want.Format(time.RFC3339Nano) {
					t.Fatalf("stored Command Code credit timestamp = %q, want %q", creditAt, want.Format(time.RFC3339Nano))
				}
				if _, err := store.db.Exec(`UPDATE quota_stop_decisions SET role='implementer',action_recorded=0 WHERE event_id='wake-4982'`); err != nil {
					t.Fatal(err)
				}
				q.tick(context.Background(), now, false)
				if !announcedCredit.Equal(want) {
					t.Fatalf("announced Command Code credit timestamp = %v, want %v", announcedCredit, want)
				}
			}
		})
	}
}
