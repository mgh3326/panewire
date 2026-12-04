package panewire

import (
	"context"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/mgh3326/panewire/internal/quotastop"
)

// hk 8445: the verbatim Claude usage-limit footer, as the pane showed it on
// 2026-12-04 (pane w8:p19), host-local KST.
const claudeUsageFooterScreen = "● Usage limit reached · set to continue automatically at 9:10pm\n" +
	"✻ Crunched for 1m 30s · done 6:26 PM\n" +
	"  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n" +
	"    Continuing automatically at 9:10pm · Esc to cancel · /usage-credits to continue now\n" +
	"────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"

// claudeUsagePrompt is the composer drawn under the footer.
const claudeUsagePrompt = "────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"

// The footer is a quota stop the decision path can wait out, not a stall for
// panewire-design: the screen classifies on the claude pool with its reset, not
// as a dialog, and the wait decision follows the policy's expected time.
func TestQuotaStopClaudeUsageFooterTakesQuotaPath(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 18, 26, 0, 0, local)

	stop, basis, ok := quotastop.Detect(claudeUsageFooterScreen, "claude", "", quotastop.DevinSessionEvidence{}, now, local)
	if !ok || basis != quotastop.BasisClassifier || stop.Pool != "claude" {
		t.Fatalf("stall-safety Detect = (%+v, %q, %v), want a claude classifier stop", stop, basis, ok)
	}
	if got := stop.Reset.In(local); got.Hour() != 21 || got.Minute() != 10 {
		t.Fatalf("reset = %v, want 21:10 host-local", got)
	}

	policy := quotaPolicy{Expected: 3 * time.Hour, MaxWaits: 2, Urgent: map[int]bool{}}
	decision, reason := quotaDecision(policy, true, 3, 0, 0, stop, now)
	if decision != "wait" || reason != "reset_within_expected" {
		t.Fatalf("quotaDecision = (%q, %q), want (wait, reset_within_expected)", decision, reason)
	}
}

// Desired 3: a typed resume is never sent under Claude's "Continuing
// automatically" footer, because typing may cancel Claude's own continue. The
// same pane without that row is still a valid resume target.
func TestQuotaResumeScreenRefusesSelfContinuingFooter(t *testing.T) {
	local := time.FixedZone("KST", 9*3600)
	now := time.Date(2026, 12, 4, 21, 12, 0, 0, local)
	const footerOnly = "  ⚠ Usage limit reached · limit resets 9:10pm · clau.de/wrap-up\n" +
		"────────────────────────────────────────\n❯ \n────────────────────────────────────────\n"

	if quotaResumeScreenOK("claude", "claude", claudeUsageFooterScreen, now, local) {
		t.Fatal("resume screen check passed a pane whose footer says Claude continues itself")
	}
	if !quotaResumeScreenOK("claude", "claude", footerOnly, now, local) {
		t.Fatal("resume screen check refused a usage-limit pane with no continue row")
	}
}

// mergewake (hk 8445): a wait decided on Claude's self-continuing footer must
// survive to its due time. At the reset Claude has usually resumed on its own,
// so the due screen shows its output after the footer, or no stop at all. That
// is the resume: nothing is typed and nothing is handed over.
func TestQuotaStopClaudeFooterDueScreenIsResumedNotHandedOver(t *testing.T) {
	for name, dueScreen := range map[string]func(clock string) string{
		"output after the footer": func(clock string) string {
			return "  ⚠ Usage limit reached · limit resets " + clock + " · clau.de/wrap-up\n" +
				"    Continuing automatically at " + clock + " · Esc to cancel\n" +
				"● Working on the next step.\n" + claudeUsagePrompt
		},
		"footer gone": func(string) string {
			return "● Working on the next step.\n" + claudeUsagePrompt
		},
	} {
		t.Run(name, func(t *testing.T) {
			rig := newIdleWakeTestRig(t, time.Second)
			root := rig.manager.inboxRoot
			events := filepath.Join(root, "jobs", "job-claude", "events")
			if err := os.MkdirAll(events, 0700); err != nil {
				t.Fatal(err)
			}
			stamp := time.Now().UTC().Format(time.RFC3339)
			for file, body := range map[string]string{
				"00001-job.claimed.json": `{"kind":"job.claimed","type":"job.claimed","created_at":"` + stamp + `","agent_label":"worker-synthetic","owner_lane":"owner","role":"implementer","epoch":1}`,
				"00002-job.spawned.json": `{"kind":"job.spawned","type":"job.spawned","created_at":"` + stamp + `","pane_id":"workspace:pane-1"}`,
			} {
				if err := os.WriteFile(filepath.Join(events, file), []byte(body), 0600); err != nil {
					t.Fatal(err)
				}
			}
			q, err := newQuotaStopManager(rig.store, root, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
			if err != nil {
				t.Fatal(err)
			}
			rig.manager.quota = q

			// Reset two hours out, to the minute (the footer carries no seconds).
			reset := rig.now.Add(2 * time.Hour).Truncate(time.Minute)
			clock := reset.In(time.Local).Format("3:04pm")
			footer := "  ⚠ Usage limit reached · limit resets " + clock + " · clau.de/wrap-up\n" +
				"    Continuing automatically at " + clock + " · Esc to cancel · /usage-credits to continue now\n" +
				claudeUsagePrompt
			screen := footer
			sends := 0
			q.read = func(context.Context, string) (string, error) { return screen, nil }
			q.hk = quotaStopHKFixture(quotaPolicyAnswer("## Values\n- default_expected: 1d\n- urgent_priorities: [1, 2]\n- max_waits: 1\n- resume_text: \"continue\"\n"), `{"tasks":[{"priority":3,"refs":{"job_id":"job-claude"}}]}`, nil)
			q.send = func(context.Context, string, string, string) relayInjectResult {
				sends++
				return relayInjectResult{Outcome: relayInjectDelivered}
			}

			rig.observe("working", 1, rig.now)
			rig.observe("idle", 2, rig.now.Add(time.Second))
			rig.manager.Tick(context.Background(), rig.now.Add(5*time.Second))
			if len(rig.requests) != 1 {
				t.Fatalf("settled candidates = %d, want 1", len(rig.requests))
			}
			rig.route(0, "owner")
			rig.manager.Tick(context.Background(), rig.now.Add(6*time.Second))

			var decision, reason string
			if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE job=?`, "job-claude").Scan(&decision, &reason); err != nil {
				t.Fatal(err)
			}
			if decision != "wait" {
				t.Fatalf("observed footer decision=%s reason=%s, want a wait", decision, reason)
			}

			// Due one to five seconds after the reset; the pane has moved on.
			screen = dueScreen(clock)
			rig.manager.Tick(context.Background(), reset.Add(10*time.Second))
			if err := rig.store.db.QueryRow(`SELECT decision,reason FROM quota_stop_decisions WHERE job=?`, "job-claude").Scan(&decision, &reason); err != nil {
				t.Fatal(err)
			}
			if sends != 0 {
				t.Fatalf("a resume was typed into a self-continuing pane: sends=%d", sends)
			}
			if decision != "wait" {
				t.Fatalf("due screen handed the wait over: decision=%s reason=%s", decision, reason)
			}
		})
	}
}
