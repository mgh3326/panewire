package fleet

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
	"time"
)

// scanFixture lays out five job dirs: a clean one, one with an open close
// intent, one with an unreadable ledger, one placement-only and one with no
// events directory at all.
func scanFixture(t *testing.T) (root string, a *App) {
	t.Helper()
	root = t.TempDir()
	a = &App{Jobs: root, Now: time.Now}
	write := func(job, name, body string) {
		t.Helper()
		dir := filepath.Join(root, job, "events")
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	claim := `{"kind":"job.claim","created_at":"2026-11-29T00:00:00Z","payload":{"owner_lane":"owner"}}`
	spawn := `{"kind":"job.spawned","created_at":"2026-11-29T00:00:01Z","payload":{"pane_id":"w1:p1","label":"job-a","role":"reviewer","herdr_session":"fleet"}}`
	for _, job := range []string{"pw-a", "pw-b"} {
		write(job, "00001-job.claim.json", claim)
		write(job, "00002-job.spawned.json", spawn)
	}
	write("pw-a", "00003-job.report.json", `{"kind":"job.report","created_at":"2026-11-29T00:00:02Z","payload":{"text":"progress"}}`)
	write("pw-c", "00001-job.claim.json", `{not json`)
	write("pw-d", "00001-job.placement.json", `{"kind":"job.placement","created_at":"2026-11-29T00:00:00Z","payload":{}}`)
	if err := os.MkdirAll(filepath.Join(root, "pw-e"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := a.recordHubCloseIntent(context.Background(), "pw-b", HubCloseIntent{RequestID: "close-1", Attempt: "00002-job.spawned.json", Pane: "w1:p1", Label: "job-a", EndReason: hubCloseReason}); err != nil {
		t.Fatal(err)
	}
	return root, a
}

// scanAgrees fails unless the scanner's answer equals PendingHubCloseJobs.
func scanAgrees(t *testing.T, sc *HubCloseScanner, root string) ([]string, HubCloseScanStats) {
	t.Helper()
	got, st, err := sc.Pending()
	if err != nil {
		t.Fatal(err)
	}
	want, err := PendingHubCloseJobs(root)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	slices.Sort(want)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("scanner pending %v, PendingHubCloseJobs %v", got, want)
	}
	return got, st
}

// The daemon's scanner answers exactly what PendingHubCloseJobs answers, on
// every pass, including the passes that answer from memory.
func TestHubCloseScannerMatchesFullScan_t7215(t *testing.T) {
	root, _ := scanFixture(t)
	sc := NewHubCloseScanner(root)
	for pass := 0; pass < 3; pass++ {
		got, _ := scanAgrees(t, sc, root)
		if want := []string{"pw-b", "pw-c"}; !reflect.DeepEqual(got, want) {
			t.Fatalf("pass %d pending %v, want %v (open intent, unreadable ledger)", pass, got, want)
		}
	}
}

// A clean ledger that is not read again on the next pass, and the pass that
// finds it unchanged reads nothing.
func TestHubCloseScannerSkipsUnchangedCleanLedgers_t7215(t *testing.T) {
	root, _ := scanFixture(t)
	sc := NewHubCloseScanner(root)
	scanAgrees(t, sc, root)
	_, st := scanAgrees(t, sc, root)
	if st.Read != 3 || st.Skipped != 2 {
		// pw-b holds an intent and pw-c is unreadable, and pw-e has no events
		// directory to remember, so all three are read again. pw-a and pw-d
		// are clean and unchanged, so they are skipped.
		t.Fatalf("second pass stats %+v, want read=3 skipped=2", st)
	}
}

// An append to a clean ledger, and an intent recorded on a clean ledger, are
// both seen by the next pass with no restart.
func TestHubCloseScannerSeesAnAppendedIntent_t7215(t *testing.T) {
	root, a := scanFixture(t)
	sc := NewHubCloseScanner(root)
	scanAgrees(t, sc, root)
	if err := a.recordHubCloseIntent(context.Background(), "pw-a", HubCloseIntent{RequestID: "close-2", Attempt: "00002-job.spawned.json", Pane: "w1:p1", Label: "job-a", EndReason: hubCloseReason}); err != nil {
		t.Fatal(err)
	}
	got, st := scanAgrees(t, sc, root)
	if want := []string{"pw-a", "pw-b", "pw-c"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("pending after an appended intent %v, want %v", got, want)
	}
	if st.Read < 1 {
		t.Fatalf("the changed ledger was not re-read: %+v", st)
	}
}

// An unreadable ledger is pending on every pass, and is never remembered as
// clean.
func TestHubCloseScannerKeepsUnreadableLedgersPending_t7215(t *testing.T) {
	root, _ := scanFixture(t)
	sc := NewHubCloseScanner(root)
	for pass := 0; pass < 3; pass++ {
		got, _ := scanAgrees(t, sc, root)
		if !slices.Contains(got, "pw-c") {
			t.Fatalf("pass %d: unreadable pw-c not pending: %v", pass, got)
		}
	}
	if _, ok := sc.clean["pw-c"]; ok {
		t.Fatal("an unreadable ledger was remembered as clean")
	}
}

// A job dir removed by TTL drops out of the memory on the pass that finds it
// gone, so the memory cannot grow past the jobs on disk.
func TestHubCloseScannerForgetsRemovedJobs_t7215(t *testing.T) {
	root, _ := scanFixture(t)
	sc := NewHubCloseScanner(root)
	scanAgrees(t, sc, root)
	if _, ok := sc.clean["pw-a"]; !ok {
		t.Fatal("clean pw-a not remembered")
	}
	if err := os.RemoveAll(filepath.Join(root, "pw-a")); err != nil {
		t.Fatal(err)
	}
	scanAgrees(t, sc, root)
	if _, ok := sc.clean["pw-a"]; ok {
		t.Fatal("removed pw-a still remembered")
	}
	if len(sc.clean) != 1 {
		t.Fatalf("memory holds %d clean jobs, want only pw-d", len(sc.clean))
	}
}

// A permission change on a clean ledger's event changes its mode, not its
// name, size or mtime. The scanner must re-read it, so it answers what the full
// scan answers: pending when the event can no longer be read.
func TestHubCloseScannerSeesAPermissionChange_t7215(t *testing.T) {
	root, _ := scanFixture(t)
	sc := NewHubCloseScanner(root)
	scanAgrees(t, sc, root)
	ev := filepath.Join(root, "pw-a", "events", "00001-job.claim.json")
	info, err := os.Stat(ev)
	if err != nil {
		t.Fatal(err)
	}
	mtime := info.ModTime()
	if err := os.Chmod(ev, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(ev, 0o600) })
	if err := os.Chtimes(ev, mtime, mtime); err != nil {
		t.Fatal(err)
	}
	_, st := scanAgrees(t, sc, root)
	if st.Read < 1 {
		t.Fatalf("a chmod on a clean ledger's event was not re-read: %+v", st)
	}
}
