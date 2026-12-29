package fleet

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// writeRelayCopy files the relay copy a `panewire done` leaves beside its
// ledger record: the emitRecord shape writeEmitRecord marshals, under the next
// sequence name in the job's events directory. The fake runner in these tests
// does not run the real emit, so the copy is written here.
func writeRelayCopy(t *testing.T, a *App, kind, report string) {
	t.Helper()
	dir := filepath.Join(a.Jobs, "j", "events")
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	// The literal is the emitRecord shape (emit.go); this package cannot import it.
	body := fmt.Sprintf(`{"type":%q,"kind":%q,"job_id":"j","epoch":1,"created_at":"2026-12-29T00:00:00Z","owner_lane":"owner","report_path":%q}`, kind, kind, report)
	name := filepath.Join(dir, fmt.Sprintf("%05d-%s.json", len(entries)+1, kind))
	if err := os.WriteFile(name, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
}

// TestDoneSnapshotCountsRoundsWithoutRelayCopy: one completed round leaves a
// payload record and its relay copy, so a later answer at the same report path
// is the -r2 snapshot, not -r3, and an -r2 file already there is kept.
func TestDoneSnapshotCountsRoundsWithoutRelayCopy(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing string
		want     string
	}{
		{"second round takes r2", "", "report-r2.md"},
		{"existing r2 is kept and the round takes r3", "keep\n", "report-r3.md"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a := testApp(t)
			useFakeHK(t).Handle(hkCommentAnswer)
			ledgerRunner(t, a)
			seedJob(t, a, "j", "implementer")
			path := filepath.Join(a.Jobs, "j", "report.md")
			if e := os.WriteFile(path, []byte("first\n"), 0600); e != nil {
				t.Fatal(e)
			}
			if e := a.lifecycle(context.Background(), "done", []string{"j", "--report", path}); e != nil {
				t.Fatal(e)
			}
			writeRelayCopy(t, a, "job.completed", path)
			if tc.existing != "" {
				if e := os.WriteFile(filepath.Join(a.Jobs, "j", "report-r2.md"), []byte(tc.existing), 0600); e != nil {
					t.Fatal(e)
				}
			}
			if e := os.WriteFile(path, []byte("second\n"), 0600); e != nil {
				t.Fatal(e)
			}
			if e := a.lifecycle(context.Background(), "done", []string{"j", "--report", path}); e != nil {
				t.Fatal(e)
			}
			if b, e := os.ReadFile(filepath.Join(a.Jobs, "j", tc.want)); e != nil || string(b) != "second\n" {
				t.Fatalf("%s = %q, %v; want the second round", tc.want, b, e)
			}
			if tc.existing != "" {
				if b, e := os.ReadFile(filepath.Join(a.Jobs, "j", "report-r2.md")); e != nil || string(b) != tc.existing {
					t.Fatalf("existing report-r2.md overwritten: %q, %v", b, e)
				}
			}
		})
	}
}
