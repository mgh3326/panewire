package panewire

import (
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
