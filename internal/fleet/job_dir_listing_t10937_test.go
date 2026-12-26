package fleet

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// hk 10937: a TTL pass with a Listing hook reports every folder it kept. Every
// folder these tests build lives under the rig's temp jobs root (ttlRig).

// seedOwnedJob builds a job dir like ttlRig.seedJob whose spawn receipt names
// owner as its owner lane.
func (r *ttlRig) seedOwnedJob(id, owner string) {
	r.t.Helper()
	putEvent(r.t, r.a, id, "job.claim", map[string]any{"owner_lane": owner, "parent_lane": "parent", "task_id": "42", "t_level": "T1", "role": "implementer"})
	putEvent(r.t, r.a, id, "job.spawned", map[string]any{"owner_lane": owner, "pane_id": "w:" + id, "tab_id": "w:t1", "herdr_session": "default", "label": id, "profile": "cmd-dsflash41", "family": "deepseek", "keep": false})
	putEvent(r.t, r.a, id, "job.completed", map[string]any{"report": filepath.Join(r.dir(id), "report.md")})
	putEvent(r.t, r.a, id, "job.reaped", map[string]any{"pane_id": "w:" + id})
	report := []byte("work done\nREADY: done\n")
	r.write(id, "report.md", report)
	r.write(id, "brief.md", []byte("the brief\n"))
	r.store.records[id] = map[string]any{"job_id": id, "task_id": "42", "state": "running"}
	r.pin(id, "report.md", report)
	r.age(id)
}

// seedYoungJob builds a job dir whose events and files are one hour younger
// than the pass's clock allows: too-young.
func (r *ttlRig) seedYoungJob(id string) {
	r.t.Helper()
	at := r.base.Add(72 * time.Hour)
	if err := os.MkdirAll(filepath.Join(r.dir(id), "events"), 0700); err != nil {
		r.t.Fatal(err)
	}
	putEventAt(r.t, r.a, id, "job.claim", map[string]any{"owner_lane": "owner", "task_id": "42", "role": "implementer"}, at)
	putEventAt(r.t, r.a, id, "job.spawned", map[string]any{"pane_id": "w:" + id, "label": id, "herdr_session": "default"}, at)
	r.write(id, "brief.md", []byte("the brief\n"))
	r.touch(id, at)
}

// touch sets every mtime under the job dir to at.
func (r *ttlRig) touch(id string, at time.Time) {
	r.t.Helper()
	err := filepath.WalkDir(r.dir(id), func(path string, _ fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		return os.Chtimes(path, at, at)
	})
	if err != nil {
		r.t.Fatal(err)
	}
}

// listingPass runs one pass with a listing hook and returns the listing and
// the pass's output.
func (r *ttlRig) listingPass(apply bool) (JobDirListing, string) {
	r.t.Helper()
	var got *JobDirListing
	out, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Apply: apply, Listing: func(l JobDirListing) { got = &l }})
	if err != nil {
		r.t.Fatal(err)
	}
	if got == nil {
		r.t.Fatal("the pass that ran gave no listing")
	}
	return *got, out
}

func TestJobDirListingRowForEachKeptFolder(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("scratch", "notes.md", []byte("lead scratch\n"))
	r.age("scratch")
	r.seedYoungJob("young")
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "big.bin"), make([]byte, 4096), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(r.a.Jobs, "linked-out")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(r.dir("scratch"), filepath.Join(r.a.Jobs, "linked-in")); err != nil {
		t.Fatal(err)
	}
	r.write("not an id", "x.txt", []byte("12345"))
	r.write(".expiring-j9-1", "x.txt", []byte("1234567"))

	listing, out := r.listingPass(true)
	wantDelete(t, r, out, "j1", "confirmed")

	rows := map[string]JobDirListingRow{}
	for _, row := range listing.Rows {
		rows[row.Name] = row
	}
	if _, ok := rows["j1"]; ok || len(listing.Rows) != 6 {
		t.Fatalf("rows = %+v, want one row for each of the six kept folders and none for the deleted j1", listing.Rows)
	}
	if row := rows["scratch"]; row.Reason != "not-a-job" || row.Bytes == nil || *row.Bytes != int64(len("lead scratch\n")) || row.Newest == nil || !row.Newest.Equal(r.base) {
		t.Fatalf("scratch row = %+v", row)
	}
	if row := rows["young"]; row.Reason != "too-young" || row.Bytes == nil || *row.Bytes == 0 || row.Newest == nil || !row.Newest.Equal(r.base.Add(72*time.Hour)) {
		t.Fatalf("young row = %+v", row)
	}
	for _, name := range []string{"linked-out", "linked-in"} {
		if row := rows[name]; row.Bytes != nil || row.Newest != nil {
			t.Fatalf("%s row = %+v, want null bytes and newest: a symlink is never measured", name, row)
		}
	}
	if rows["linked-out"].Reason != "outside-root" || rows["linked-in"].Reason != "symlink" {
		t.Fatalf("symlink reasons = %q, %q", rows["linked-out"].Reason, rows["linked-in"].Reason)
	}
	if row := rows["not an id"]; row.Reason != "invalid-id" || row.Bytes == nil || *row.Bytes != 5 {
		t.Fatalf("invalid-id row = %+v, want its bytes measured", row)
	}
	if row := rows[".expiring-j9-1"]; row.Reason != "tombstone" || row.Bytes == nil || *row.Bytes != 7 {
		t.Fatalf("tombstone row = %+v, want its bytes measured", row)
	}
	if listing.Deleted != 1 || listing.DeletedBytes <= 0 || listing.Kept != 6 || listing.RowsCut != 0 {
		t.Fatalf("totals = deleted %d (%d bytes), kept %d, cut %d", listing.Deleted, listing.DeletedBytes, listing.Kept, listing.RowsCut)
	}
	if listing.Root != r.a.Jobs || listing.TTL != DefaultJobDirTTL {
		t.Fatalf("root %q ttl %s, want %q %s", listing.Root, listing.TTL, r.a.Jobs, DefaultJobDirTTL)
	}
	if _, err := os.Stat(filepath.Join(outside, "big.bin")); err != nil {
		t.Fatalf("the symlink target was touched: %v", err)
	}
}

func TestJobDirListingRowsSortAndCap(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	b := newJobDirListingBuilder()
	// The shapes are given, so keep reads no folder: the path is never used.
	for _, row := range []struct {
		name  string
		bytes int64
	}{{"d", 9}, {"c", 9}, {"a", 5}} {
		b.keep("/unused", "", row.name, jobDirVerdict{reason: "too-young", shape: jobDirShape{bytes: row.bytes, newest: at}, shapeOK: true})
	}
	b.keep("/unused", "", "b", jobDirVerdict{reason: "symlink"})
	b.keep("/unused", "", "z", jobDirVerdict{reason: "symlink"})
	sum := JobDirTTLSummary{Keep: 5}

	all := b.finish(at, "/root", DefaultJobDirTTL, sum, 10)
	var order []string
	for _, row := range all.Rows {
		order = append(order, row.Name)
	}
	if got := strings.Join(order, ","); got != "c,d,a,b,z" {
		t.Fatalf("order = %s, want bytes descending, the nulls last, then by name: c,d,a,b,z", got)
	}

	capped := b.finish(at, "/root", DefaultJobDirTTL, sum, 2)
	if len(capped.Rows) != 2 || capped.RowsCut != 3 || capped.Rows[0].Name != "c" || capped.Rows[1].Name != "d" {
		t.Fatalf("capped rows = %+v cut %d, want the first two rows and a cut of 3", capped.Rows, capped.RowsCut)
	}
	if capped.Kept != 5 || capped.KeptBytes != 23 {
		t.Fatalf("capped totals kept %d (%d bytes), want every kept folder: 5 (23 bytes)", capped.Kept, capped.KeptBytes)
	}
	if got := capped.Reasons["too-young"]; got.Count != 3 || got.Bytes != 23 {
		t.Fatalf("too-young total = %+v, want 3 folders and 23 bytes", got)
	}
	if got := capped.Reasons["symlink"]; got.Count != 2 || got.Bytes != 0 {
		t.Fatalf("symlink total = %+v, want 2 folders and no known bytes", got)
	}
}

func TestJobDirListingOwnerIsTheReceiptsLane(t *testing.T) {
	r := newTTLRig(t)
	r.seedOwnedJob("owned", "lane-7")
	r.write("scratch", "notes.md", []byte("lead scratch\n"))
	r.age("scratch")
	listing, _ := r.listingPass(false)
	rows := map[string]JobDirListingRow{}
	for _, row := range listing.Rows {
		rows[row.Name] = row
	}
	if row := rows["owned"]; row.Reason != "hk-not-terminal" || row.Owner != "lane-7" {
		t.Fatalf("owned row = %+v, want the receipt's owner lane lane-7", row)
	}
	if row := rows["scratch"]; row.Owner != "" {
		t.Fatalf("scratch row owner = %q, want empty for a folder that is no job", row.Owner)
	}
}

func TestJobDirListingSubmissionOwnerIsTheSubmittedOwner(t *testing.T) {
	r := newTTLRig(t)
	r.seedSubmission("submitted")
	listing, _ := r.listingPass(false)
	for _, row := range listing.Rows {
		if row.Name == "submitted" {
			if row.Owner != "owner" {
				t.Fatalf("submitted row = %+v, want the submission's --owner", row)
			}
			return
		}
	}
	t.Fatalf("no row for the submitter-side dir: %+v", listing.Rows)
}

func TestJobDirListingLeavesThePassOutputAlone(t *testing.T) {
	r := newTTLRig(t)
	r.seedJob("j1")
	r.write("scratch", "notes.md", []byte("lead scratch\n"))
	r.age("scratch")
	r.seedYoungJob("young")
	docs := len(r.hk.docs)
	plain, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL})
	if err != nil {
		t.Fatal(err)
	}
	listed, err := r.passWith(&JobDirTTL{TTL: DefaultJobDirTTL, Listing: func(JobDirListing) {}})
	if err != nil {
		t.Fatal(err)
	}
	if plain != listed || plain == "" {
		t.Fatalf("a listed dry run printed %q, the plain one %q", listed, plain)
	}
	if len(r.hk.docs) != docs {
		t.Fatalf("a pass wrote %d hk documents, want none", len(r.hk.docs)-docs)
	}
}

func TestJobDirListingBodyIsTheDocumentShape(t *testing.T) {
	at := time.Date(2026, 1, 1, 3, 0, 0, 0, time.FixedZone("plus-one", 3600))
	newest := time.Date(2025, 12, 31, 1, 2, 3, 0, time.UTC)
	bytes := int64(13)
	listing := JobDirListing{
		At:           at,
		Root:         "/srv/jobs",
		TTL:          DefaultJobDirTTL,
		Kept:         2,
		KeptBytes:    13,
		Deleted:      1,
		DeletedBytes: 99,
		Reasons:      map[string]JobDirReasonTotal{"not-a-job": {Count: 1, Bytes: 13}, "symlink": {Count: 1}},
		Rows: []JobDirListingRow{
			{Name: "a", Reason: "not-a-job", Bytes: &bytes, Newest: &newest, Owner: "lane"},
			{Name: "b", Reason: "symlink"},
		},
	}
	raw, err := JobDirListingBody(listing, "node-a")
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		V       int            `json:"v"`
		At      string         `json:"at"`
		Machine string         `json:"machine"`
		Root    string         `json:"root"`
		TTL     string         `json:"ttl"`
		Kept    int            `json:"kept"`
		Deleted int            `json:"deleted"`
		Reasons map[string]any `json:"reasons"`
		Rows    []struct {
			Name   string  `json:"name"`
			Bytes  *int64  `json:"bytes"`
			Newest *string `json:"newest"`
			Owner  string  `json:"owner"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(raw, &got); err != nil {
		t.Fatalf("body %s: %v", raw, err)
	}
	if got.V != 1 || got.At != "2026-01-01T02:00:00Z" || got.Machine != "node-a" || got.Root != "/srv/jobs" || got.TTL != "72h0m0s" || got.Kept != 2 || got.Deleted != 1 {
		t.Fatalf("body header = %+v in %s", got, raw)
	}
	if len(got.Rows) != 2 || got.Rows[0].Newest == nil || *got.Rows[0].Newest != "2025-12-31T01:02:03Z" || got.Rows[0].Bytes == nil || *got.Rows[0].Bytes != 13 || got.Rows[0].Owner != "lane" {
		t.Fatalf("rows = %+v", got.Rows)
	}
	if got.Rows[1].Bytes != nil || got.Rows[1].Newest != nil {
		t.Fatalf("symlink row = %+v, want null bytes and newest", got.Rows[1])
	}
	if !strings.Contains(string(raw), `"rows":[{"name":"a"`) || !strings.Contains(string(raw), `"reasons":{"not-a-job":{"count":1,"bytes":13}`) {
		t.Fatalf("body %s is not in the documented field order", raw)
	}
	empty, err := JobDirListingBody(JobDirListing{At: at, TTL: DefaultJobDirTTL}, "node-a")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(empty), `"reasons":{},`) || !strings.HasSuffix(string(empty), `"rows":[]}`) {
		t.Fatalf("empty listing %s: want an empty reasons object and an empty rows array, not null", empty)
	}
	if got := JobDirListingKey("node-a"); got != "ops/job-dirs/node-a" {
		t.Fatalf("key = %q", got)
	}
}
