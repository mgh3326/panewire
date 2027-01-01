package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// The old-rows list (docs/hub-spawn-operations.md, "Old rows"). Once a UTC day
// the hub writes one hk document that counts the brief texts of ended spawn
// requests, and their placement snapshot bodies, that could be cleared. It
// clears nothing: every statement here is a SELECT outside any transaction. The
// document holds counts and one hash per set, never an id, a job or a text.

const (
	hubOldRowsDocKey  = "ops/hub-old-rows"
	hubOldRowsVersion = 1
	// hubOldRowsPageSize bounds the rows of one page.
	hubOldRowsPageSize = 1000
	// hubOldRowsCheckEvery is how often the loop looks for a new UTC date.
	hubOldRowsCheckEvery = time.Hour
	// hubOldRowsRewriteDays is how long a list that has not changed stands.
	hubOldRowsRewriteDays = 7
)

// Why a row is not on a list, beside spawnStillNeededBy's reasons.
const (
	oldRowNotEnded        = "not_ended"
	oldRowEndedRecently   = "ended_within_30_days"
	oldRowNoBrief         = "no_brief"
	oldRowReplacementLive = "replacement_live"

	oldSnapshotNotRecorded   = "not_recorded"
	oldSnapshotOutbox        = "outbox_row"
	oldSnapshotNoOperation   = "no_operation"
	oldSnapshotNotEnded      = "operation_not_ended"
	oldSnapshotEndedRecently = "operation_ended_within_30_days"
)

// oldRowsHolds is what keeps an ended operation's brief, as SQL: everything
// retention waits for except the reservation itself, plus a task role the
// reservation still holds and a ladder step still owed to its job.
var oldRowsHolds = append(slices.Clone(spawnStillNeededBy),
	spawnHold{"task_role_held", `EXISTS (SELECT 1 FROM spawn_reservations r WHERE r.request_id=so.request_id AND r.task_role IS NOT NULL)`},
	spawnHold{"ladder_step_open", `EXISTS (SELECT 1 FROM ladder_deferred_steps d WHERE d.job=so.job AND d.state<>'` + ladderDeferralEnded + `')`},
)

// oldRowsDoc is the hk document.
type oldRowsDoc struct {
	V          int               `json:"v"`
	At         time.Time         `json:"at"`
	Cutoff     time.Time         `json:"cutoff"`
	Operations oldRowsOperations `json:"operations"`
	Snapshots  oldRowsSet        `json:"snapshots"`
}

// oldRowsSet is one list in counts: the rows that could be cleared, and why
// the others are kept back.
type oldRowsSet struct {
	Rows     int            `json:"rows"`
	Bytes    int64          `json:"bytes"`
	Weeks    map[string]int `json:"weeks"`
	Statuses map[string]int `json:"statuses"`
	Kept     map[string]int `json:"kept"`
	// IDsSHA256 is over the sorted ids, each followed by a newline.
	IDsSHA256 string `json:"ids_sha256"`
}

type oldRowsOperations struct {
	oldRowsSet
	// BriefHKDoc counts the rows whose -p argument names an hk document.
	BriefHKDoc   int `json:"brief_hk_doc"`
	BriefNoHKDoc int `json:"brief_no_hk_doc"`
}

// oldRowsTally builds one oldRowsSet.
type oldRowsTally struct {
	set oldRowsSet
	ids []string
}

func newOldRowsTally(reasons ...string) *oldRowsTally {
	t := &oldRowsTally{set: oldRowsSet{Weeks: map[string]int{}, Statuses: map[string]int{}, Kept: map[string]int{}}}
	for _, reason := range reasons {
		t.set.Kept[reason] = 0
	}
	return t
}

func (t *oldRowsTally) keep(reasons ...string) {
	for _, reason := range reasons {
		t.set.Kept[reason]++
	}
}

func (t *oldRowsTally) list(id, status string, endedMS int64, size int) {
	t.set.Rows++
	t.set.Bytes += int64(size)
	year, week := time.UnixMilli(endedMS).UTC().ISOWeek()
	t.set.Weeks[fmt.Sprintf("%04d-W%02d", year, week)]++
	t.set.Statuses[status]++
	t.ids = append(t.ids, id)
}

func (t *oldRowsTally) done() oldRowsSet {
	slices.Sort(t.ids)
	hash := sha256.New()
	for _, id := range t.ids {
		_, _ = io.WriteString(hash, id+"\n")
	}
	t.set.IDsSHA256 = hex.EncodeToString(hash.Sum(nil))
	return t.set
}

// oldOperation is what one spawn_operations row says to the list. The brief
// itself is measured and dropped.
type oldOperation struct {
	id, job, status string
	endedMS         int64
	briefBytes      int
	briefHKDoc      bool
	// replaces is the job this operation takes over from, by each place that
	// can name one.
	replaces []string
	holds    []string
}

// oldSnapshot is what one spawn_placement_snapshots row says to the list.
type oldSnapshot struct {
	requestID         string
	attempt, recorded int
	bytes             int
	outbox            bool
	// status and endedMS are the operation's; status is empty without one.
	status  string
	endedMS int64
}

// oldOperationsPage reads the operations after the request id `after`, in
// primary key order, and names the holds of those that ended before cutMS.
func (s *laneInboxStore) oldOperationsPage(ctx context.Context, after string, limit int, cutMS int64) ([]oldOperation, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT request_id,job,status,terminal_ms,replaced_from,payload FROM spawn_operations WHERE request_id>? ORDER BY request_id LIMIT ?`), after, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []oldOperation
	for rows.Next() {
		var row oldOperation
		var replacedFrom sql.NullString
		var payload string
		if err := rows.Scan(&row.id, &row.job, &row.status, &row.endedMS, &replacedFrom, &payload); err != nil {
			return nil, err
		}
		if replacedFrom.String != "" {
			row.replaces = append(row.replaces, replacedFrom.String)
		}
		// A payload that does not decode has no brief to clear.
		var request fleet.Submission
		if json.Unmarshal([]byte(payload), &request) == nil {
			row.briefBytes = len(request.Brief)
			row.briefHKDoc = strings.HasPrefix(hubSpawnFlagArg(request.Args, "-p"), "hk:doc/")
			if step := request.LadderStep; step != nil {
				row.replaces = append(row.replaces, step.Parent)
			}
			// A reviewer or consult child names its parent and replaces nothing.
			if parent := hubSpawnFlagArg(request.Args, "--parent-job"); parent != "" && firstNonEmptyString(hubSpawnFlagArg(request.Args, "--role"), "implementer") == "implementer" {
				row.replaces = append(row.replaces, parent)
			}
		}
		page = append(page, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil || len(page) == 0 {
		return page, err
	}
	return page, s.oldOperationHolds(ctx, page, after, cutMS)
}

// oldOperationHolds fills each page row's holds, in one statement over the
// page's key range.
func (s *laneInboxStore) oldOperationHolds(ctx context.Context, page []oldOperation, after string, cutMS int64) error {
	last := page[len(page)-1].id
	var parts []string
	var args []any
	for _, hold := range oldRowsHolds {
		parts = append(parts, `SELECT '`+hold.reason+`',so.request_id FROM spawn_operations so WHERE so.request_id>? AND so.request_id<=? AND `+spawnEndedBefore+` AND `+hold.when)
		args = append(args, after, last, cutMS)
	}
	rows, err := s.db.QueryContext(ctx, s.q(strings.Join(parts, " UNION ALL ")), args...)
	if err != nil {
		return err
	}
	defer rows.Close()
	held := map[string][]string{}
	for rows.Next() {
		var reason, id string
		if err := rows.Scan(&reason, &id); err != nil {
			return err
		}
		held[id] = append(held[id], reason)
	}
	for i := range page {
		page[i].holds = held[page[i].id]
	}
	return rows.Err()
}

// oldSnapshotsPage reads the snapshots after (requestID, attempt), in primary
// key order.
func (s *laneInboxStore) oldSnapshotsPage(ctx context.Context, requestID string, attempt, limit int) ([]oldSnapshot, error) {
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT p.request_id,p.attempt,p.recorded,p.payload,CASE WHEN EXISTS (SELECT 1 FROM placement_record_outbox x WHERE x.request_id=p.request_id AND x.attempt=p.attempt) THEN 1 ELSE 0 END,o.status,o.terminal_ms FROM spawn_placement_snapshots p LEFT JOIN spawn_operations o ON o.request_id=p.request_id WHERE p.request_id>? OR (p.request_id=? AND p.attempt>?) ORDER BY p.request_id,p.attempt LIMIT ?`), requestID, requestID, attempt, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var page []oldSnapshot
	for rows.Next() {
		var row oldSnapshot
		var payload string
		var outbox int
		var status sql.NullString
		var ended sql.NullInt64
		if err := rows.Scan(&row.requestID, &row.attempt, &row.recorded, &payload, &outbox, &status, &ended); err != nil {
			return nil, err
		}
		row.bytes, row.outbox = len(payload), outbox != 0
		row.status, row.endedMS = status.String, ended.Int64
		page = append(page, row)
	}
	return page, rows.Err()
}

// hubOldRows is the HubServer's old-rows loop. Zero every keeps it off, so a
// hub built for a test never reads or writes. The other zero values mean the
// production ones; tests set them.
type hubOldRows struct {
	every       time.Duration
	pageSize    int
	pageTimeout time.Duration
	// beforePage runs under the page's time limit, before its reads.
	beforePage func(ctx context.Context, set string, page int)
	// docRead replaces the hk read of the stored document.
	docRead func(context.Context, string) (string, bool, error)
	// date is the UTC date of the last pass; only the loop touches it.
	date string
}

// oldRowsPages calls read for one page after another until a page comes short.
// Each page has its own time limit.
func (h *HubServer) oldRowsPages(ctx context.Context, set string, read func(ctx context.Context, limit int) (int, error)) error {
	limit, timeout := h.oldRows.pageSize, h.oldRows.pageTimeout
	if limit <= 0 {
		limit = hubOldRowsPageSize
	}
	if timeout <= 0 {
		timeout = laneInboxOpTimeout
	}
	for page := 1; ; page++ {
		pageCtx, done := h.inbox.store.opWithin(ctx, timeout)
		if h.oldRows.beforePage != nil {
			h.oldRows.beforePage(pageCtx, set, page)
		}
		n, err := read(pageCtx, limit)
		done()
		if err != nil {
			return fmt.Errorf("%s page %d: %w", set, page, h.inbox.store.loggable("old_rows", err))
		}
		if n < limit {
			return nil
		}
	}
}

// oldRowsList reads both sets and builds the document as of now. A failed page
// fails the whole list.
func (h *HubServer) oldRowsList(ctx context.Context, now time.Time) (oldRowsDoc, error) {
	store := h.inbox.store
	cutoff := now.Add(-spawnOperationRetention)
	cutMS := cutoff.UnixMilli()

	reasons := []string{oldRowNotEnded, oldRowEndedRecently, oldRowNoBrief, oldRowReplacementLive}
	for _, hold := range oldRowsHolds {
		reasons = append(reasons, hold.reason)
	}
	operations := newOldRowsTally(reasons...)
	// A live operation can name a job from any page, so the rows with a brief
	// are judged after the last one.
	var ended []oldOperation
	replaced := map[string]bool{}
	after := ""
	err := h.oldRowsPages(ctx, "operations", func(ctx context.Context, limit int) (int, error) {
		page, err := store.oldOperationsPage(ctx, after, limit, cutMS)
		if err != nil {
			return 0, err
		}
		for _, row := range page {
			after = row.id
			live := !spawnTerminalStatus(row.status)
			if live {
				for _, job := range row.replaces {
					replaced[job] = true
				}
			}
			switch {
			case live || row.endedMS <= 0:
				operations.keep(oldRowNotEnded)
			case row.endedMS >= cutMS:
				operations.keep(oldRowEndedRecently)
			case row.briefBytes == 0:
				operations.keep(oldRowNoBrief)
			default:
				row.replaces = nil
				ended = append(ended, row)
			}
		}
		return len(page), nil
	})
	if err != nil {
		return oldRowsDoc{}, err
	}
	hkDoc, noHKDoc := 0, 0
	for _, row := range ended {
		if replaced[row.job] {
			row.holds = append(row.holds, oldRowReplacementLive)
		}
		if len(row.holds) != 0 {
			operations.keep(row.holds...)
			continue
		}
		operations.list(row.id, row.status, row.endedMS, row.briefBytes)
		if row.briefHKDoc {
			hkDoc++
		} else {
			noHKDoc++
		}
	}

	snapshots := newOldRowsTally(oldSnapshotNotRecorded, oldSnapshotOutbox, oldSnapshotNoOperation, oldSnapshotNotEnded, oldSnapshotEndedRecently)
	requestID, attempt := "", 0
	err = h.oldRowsPages(ctx, "snapshots", func(ctx context.Context, limit int) (int, error) {
		page, err := store.oldSnapshotsPage(ctx, requestID, attempt, limit)
		if err != nil {
			return 0, err
		}
		for _, row := range page {
			requestID, attempt = row.requestID, row.attempt
			var kept []string
			if row.recorded != 1 {
				kept = append(kept, oldSnapshotNotRecorded)
			}
			if row.outbox {
				kept = append(kept, oldSnapshotOutbox)
			}
			switch {
			case row.status == "":
				kept = append(kept, oldSnapshotNoOperation)
			case !spawnTerminalStatus(row.status) || row.endedMS <= 0:
				kept = append(kept, oldSnapshotNotEnded)
			case row.endedMS >= cutMS:
				kept = append(kept, oldSnapshotEndedRecently)
			}
			if len(kept) != 0 {
				snapshots.keep(kept...)
				continue
			}
			snapshots.list(fmt.Sprintf("%s/%d", row.requestID, row.attempt), row.status, row.endedMS, row.bytes)
		}
		return len(page), nil
	})
	if err != nil {
		return oldRowsDoc{}, err
	}
	return oldRowsDoc{V: hubOldRowsVersion, At: now, Cutoff: cutoff,
		Operations: oldRowsOperations{oldRowsSet: operations.done(), BriefHKDoc: hkDoc, BriefNoHKDoc: noHKDoc},
		Snapshots:  snapshots.done()}, nil
}

// writeOldRows writes the day's document. One already written today stands, and
// so does one that says the same and is younger than hubOldRowsRewriteDays.
func (h *HubServer) writeOldRows(ctx context.Context) error {
	now := h.now().UTC()
	read := h.oldRows.docRead
	if read == nil {
		read = readHKDocumentBody
	}
	readCtx, cancel := context.WithTimeout(ctx, handoffkeepTimeout)
	body, found, err := read(readCtx, hubOldRowsDocKey)
	cancel()
	if err != nil {
		return fmt.Errorf("stored document: %w", err)
	}
	// A body this build cannot read is written over.
	var stored oldRowsDoc
	found = found && json.Unmarshal([]byte(body), &stored) == nil && stored.V == hubOldRowsVersion
	today := now.Truncate(24 * time.Hour)
	storedDay := stored.At.UTC().Truncate(24 * time.Hour)
	if found && storedDay.Equal(today) {
		return nil
	}
	doc, err := h.oldRowsList(ctx, now)
	if err != nil {
		return err
	}
	if found && today.Before(storedDay.AddDate(0, 0, hubOldRowsRewriteDays)) &&
		reflect.DeepEqual(stored.Operations, doc.Operations) && reflect.DeepEqual(stored.Snapshots, doc.Snapshots) {
		return nil
	}
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, handoffkeepTimeout)
	defer cancel()
	return h.loopsPublish(writeCtx, hubOldRowsDocKey, string(raw))
}

// stepOldRows runs the pass at the first turn of each UTC date.
func (h *HubServer) stepOldRows(ctx context.Context) {
	h.loopTick(loopOldRows)
	date := loopDateOf(h.now())
	if h.oldRows.date == date {
		return
	}
	h.oldRows.date = date
	if err := h.writeOldRows(ctx); err != nil && ctx.Err() == nil {
		h.loopNoteError(loopOldRows)
		h.logger.Warn("hub old rows list not written; the next UTC date tries again", "key", hubOldRowsDocKey, "error", err)
	}
}

// runOldRows runs until the maintenance context ends.
func (h *HubServer) runOldRows(ctx context.Context) {
	if h.oldRows.every <= 0 || h.inbox == nil || h.inbox.store == nil {
		return
	}
	h.stepOldRows(ctx)
	ticker := time.NewTicker(h.oldRows.every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			h.stepOldRows(ctx)
		}
	}
}
