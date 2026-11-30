package fleet

import (
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// hk 7498: mac-dev's jobs root held folders with no events/ and no
// submission.json (a lead's inbox since 11-03, a reviewer's brief, a claim
// that never wrote its ledger). Each failed a.job, so every pass set the
// revive's unreadable gate and no completed pane was revived for 25 h, with
// no log line. A directory with no ledger never bound a pane, so it must not
// stop the revive; a ledger that exists and cannot be read still does, and
// says so.

// A lead's inbox (brief.md and report.md, no events/) under the jobs root does
// not block the revive of the node's own completed job. On base it does.
func TestCompletedPaneReviveIgnoresALedgerlessDirectory_hk7498(t *testing.T) {
	f, pane, started := reviveFixture(t)
	inbox := filepath.Join(f.a.Jobs, "hk-tracker-lead")
	if err := os.MkdirAll(inbox, 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"brief.md", "report.md"} {
		if err := os.WriteFile(filepath.Join(inbox, name), []byte("# lead\n"), 0600); err != nil {
			t.Fatal(err)
		}
	}
	f.status[pane] = "idle"
	f.at(2)
	f.status[pane] = "working"
	f.at(3)
	if got := reprompts(t, f.a, "j"); len(got) != 1 || str(got[0], "reason") != CompletedPaneReviveReason {
		t.Fatalf("a ledgerless directory blocked the revive: reprompts=%v", got)
	}
	if !slices.Equal(*started, []string{"j"}) {
		t.Fatalf("watchers started %v, want the revived job's", *started)
	}
}

// A ledger that exists but cannot be read (events/ with no claim) may be the
// job now bound to the pane, so the revive still waits, and the pass names
// the job that stops it.
func TestCompletedPaneReviveNamesTheUnreadableLedgerThatStopsIt_hk7498(t *testing.T) {
	f, pane, started := reviveFixture(t)
	if err := os.MkdirAll(filepath.Join(f.a.Jobs, "broken", "events"), 0700); err != nil {
		t.Fatal(err)
	}
	f.status[pane] = "idle"
	f.at(2)
	f.status[pane] = "working"
	f.at(3)
	if got := reprompts(t, f.a, "j"); len(got) != 0 {
		t.Fatalf("revived although a ledger is unreadable: %v", got)
	}
	if len(*started) != 0 {
		t.Fatalf("watchers started %v, want none", *started)
	}
	if !f.infoHas("completed jobs not revived", "reason=job_unreadable", "unreadable_job=broken", "completed_jobs=1") {
		t.Fatalf("info lines = %q", f.info)
	}
}
