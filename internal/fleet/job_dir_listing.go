package fleet

import (
	"cmp"
	"encoding/json"
	"slices"
	"strings"
	"time"
)

// The job dir listing (hk 10937, docs/job-dir-ttl.md "Kept listing"): a TTL
// pass that has a Listing hook reports every folder it kept, one row each,
// with the reason the gate kept it, the bytes and newest activity the gate
// already read, and the owner lane of the job's own spawn receipt. The node
// writes the listing to one hk document per host (node_job_dir_listing.go).
// Building it reads nothing the pass did not read, and changes no verdict.

// jobDirListingRowLimit caps the rows of one listing. Rows past it are counted
// in RowsCut; the totals still count every kept folder.
const jobDirListingRowLimit = 2000

// JobDirListing is one pass's listing, given to JobDirTTL.Listing.
type JobDirListing struct {
	At   time.Time
	Root string
	TTL  time.Duration
	// Kept and KeptBytes count every kept folder; KeptBytes sums only the
	// folders whose shape was read.
	Kept      int
	KeptBytes int64
	// Deleted and DeletedBytes are this pass's own deletes, or in a dry run
	// the ones it would make.
	Deleted      int
	DeletedBytes int64
	Reasons      map[string]JobDirReasonTotal
	RowsCut      int
	Rows         []JobDirListingRow
	// work is every row condition (f) kept, those past the row limit too, in
	// the order of Rows (job_dir_kept_told.go). The body does not hold it.
	work []JobDirListingRow
}

// JobDirReasonTotal is the kept folders of one reason and their known bytes.
type JobDirReasonTotal struct {
	Count int
	Bytes int64
}

// JobDirListingRow is one kept folder. Bytes is nil when the gate did not
// read the folder's shape: a symlink, a folder outside the root, or a shape
// that could not be read. Newest is nil when Bytes is, or when the shape holds
// no activity time. Owner is "" for a folder that is no job or whose receipt
// names no owner.
type JobDirListingRow struct {
	Name   string
	Reason string
	Bytes  *int64
	Newest *time.Time
	Owner  string
}

// jobDirListingBuilder collects the kept folders of one pass.
type jobDirListingBuilder struct {
	rows      []JobDirListingRow
	reasons   map[string]JobDirReasonTotal
	keptBytes int64
}

func newJobDirListingBuilder() *jobDirListingBuilder {
	return &jobDirListingBuilder{reasons: map[string]JobDirReasonTotal{}}
}

// keep records the kept folder id, whose path is path, with its verdict v.
// A plain folder the gate keeps before it reads a shape (invalid-id, tombstone)
// is measured once here with the same read-only helper the gate uses. A
// symlink or a folder outside the root is never followed.
func (b *jobDirListingBuilder) keep(root, path, id string, v jobDirVerdict) {
	if !v.shapeOK && (v.reason == "invalid-id" || v.reason == "tombstone") && confineJobDir(root, path, id) == "" {
		if shape, err := jobDirShapeOf(path); err == nil {
			v.shape, v.shapeOK = shape, true
		}
	}
	total := b.reasons[v.reason]
	total.Count++
	row := JobDirListingRow{Name: id, Reason: v.reason, Owner: v.owner}
	if v.shapeOK {
		bytes := v.shape.bytes
		row.Bytes = &bytes
		total.Bytes += bytes
		b.keptBytes += bytes
		if !v.shape.newest.IsZero() {
			newest := v.shape.newest.UTC()
			row.Newest = &newest
		}
	}
	b.reasons[v.reason] = total
	b.rows = append(b.rows, row)
}

// finish is the listing of the pass that ended with sum, keeping at most limit
// rows.
func (b *jobDirListingBuilder) finish(at time.Time, root string, ttl time.Duration, sum JobDirTTLSummary, limit int) JobDirListing {
	// The rows are sorted in place, so b.rows is in the listing's order too.
	rows, cut := jobDirListingRows(b.rows, limit)
	return JobDirListing{At: at, Root: root, TTL: ttl, Kept: sum.Keep, KeptBytes: b.keptBytes, Deleted: sum.Delete, DeletedBytes: sum.Bytes, Reasons: b.reasons, RowsCut: cut, Rows: rows, work: jobDirKeptWork(b.rows)}
}

// jobDirListingRows sorts rows by bytes, largest first, a null last, then by
// name, and keeps the first limit. It returns the kept rows and how many it cut.
func jobDirListingRows(rows []JobDirListingRow, limit int) ([]JobDirListingRow, int) {
	slices.SortFunc(rows, compareJobDirListingRows)
	if len(rows) <= limit {
		return rows, 0
	}
	return rows[:limit], len(rows) - limit
}

func compareJobDirListingRows(a, b JobDirListingRow) int {
	if a.Bytes == nil || b.Bytes == nil {
		switch {
		case a.Bytes != nil:
			return -1
		case b.Bytes != nil:
			return 1
		}
	} else if c := cmp.Compare(*b.Bytes, *a.Bytes); c != 0 {
		return c
	}
	return strings.Compare(a.Name, b.Name)
}

// JobDirListingKey is the hk document key a node writes its listing to. The
// key has no date: each write replaces the last.
func JobDirListingKey(machine string) string {
	return "ops/job-dirs/" + machine
}

// jobDirListingWire is the listing's document body: one JSON object, with the
// field order docs/job-dir-ttl.md names.
type jobDirListingWire struct {
	V            int                         `json:"v"`
	At           string                      `json:"at"`
	Machine      string                      `json:"machine"`
	Root         string                      `json:"root"`
	TTL          string                      `json:"ttl"`
	Kept         int                         `json:"kept"`
	KeptBytes    int64                       `json:"kept_bytes"`
	Deleted      int                         `json:"deleted"`
	DeletedBytes int64                       `json:"deleted_bytes"`
	Reasons      map[string]jobDirReasonWire `json:"reasons"`
	RowsCut      int                         `json:"rows_cut"`
	Rows         []jobDirRowWire             `json:"rows"`
}

type jobDirReasonWire struct {
	Count int   `json:"count"`
	Bytes int64 `json:"bytes"`
}

type jobDirRowWire struct {
	Name   string  `json:"name"`
	Reason string  `json:"reason"`
	Bytes  *int64  `json:"bytes"`
	Newest *string `json:"newest"`
	Owner  string  `json:"owner"`
}

// JobDirListingBody is the listing's document body for the node machine: one
// JSON object (docs/job-dir-ttl.md "Kept listing").
func JobDirListingBody(l JobDirListing, machine string) ([]byte, error) {
	reasons := make(map[string]jobDirReasonWire, len(l.Reasons))
	for reason, total := range l.Reasons {
		reasons[reason] = jobDirReasonWire{Count: total.Count, Bytes: total.Bytes}
	}
	rows := make([]jobDirRowWire, 0, len(l.Rows))
	for _, row := range l.Rows {
		wire := jobDirRowWire{Name: row.Name, Reason: row.Reason, Bytes: row.Bytes, Owner: row.Owner}
		if row.Newest != nil {
			newest := row.Newest.UTC().Format(time.RFC3339)
			wire.Newest = &newest
		}
		rows = append(rows, wire)
	}
	return json.Marshal(jobDirListingWire{
		V:            1,
		At:           l.At.UTC().Format(time.RFC3339),
		Machine:      machine,
		Root:         l.Root,
		TTL:          l.TTL.String(),
		Kept:         l.Kept,
		KeptBytes:    l.KeptBytes,
		Deleted:      l.Deleted,
		DeletedBytes: l.DeletedBytes,
		Reasons:      reasons,
		RowsCut:      l.RowsCut,
		Rows:         rows,
	})
}
