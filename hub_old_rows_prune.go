package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/mgh3326/panewire/internal/fleet"
)

// Clearing old rows (docs/hub-spawn-operations.md, "Old rows"). Once a UTC day,
// when a setting file turns it on, the hub empties the placement snapshot bodies
// the list counts, and the briefs of the listed requests whose -p names an hk
// document. It deletes no row and cannot be undone, so every doubt leaves the
// text in place: each row is tested again, with the list's own functions, inside
// the transaction that writes it.

const (
	hubOldRowsClearDocKey  = "ops/hub-old-rows-clear"
	hubOldRowsClearVersion = 1
	defaultOldRowsClear    = "/etc/panewire/old-rows-clear.json"
	// hubOldRowsClearBatch bounds the rows of one transaction.
	hubOldRowsClearBatch = 100
	// oldRowsClearedSnapshot is an emptied snapshot body. A real trace never
	// marshals to it, and every reader takes it as no snapshot.
	oldRowsClearedSnapshot = "{}"
	// oldRowsBriefCleared is the reason a path that would need a cleared brief
	// gives for starting nothing.
	oldRowsBriefCleared = "brief_cleared"
)

// Why a candidate was not cleared, beside the list's own reasons.
const (
	oldRowsSkipGone    = "gone"
	oldRowsSkipChanged = "changed"
	oldRowsSkipNoHKDoc = "no_hk_doc"
	oldRowsSkipShape   = "payload_shape"
)

// Why a set's clearing ended before its rows or its bound did.
const (
	oldRowsStopSettingOff = "setting_off"
	oldRowsStopReadFailed = "read_failed"
	oldRowsStopFailed     = "batch_failed"
	oldRowsStopStored     = "stored_document_unreadable"
	// oldRowsStopRunning stands in the document while the clearing runs, and
	// stays when the hub ends before the clearing does.
	oldRowsStopRunning = "running"
)

var errBriefCleared = errors.New(oldRowsBriefCleared)

// briefCleared reports whether a request read back from the store has lost its
// brief. Every accepted submission has one, so only the clearing leaves it empty.
func briefCleared(request fleet.Submission) bool { return request.Brief == "" }

// storedSpawn validates a stored request for a caller that needs what it names
// (job, role, task, owner) and not its brief. A caller that would send the brief
// on checks briefCleared first.
func storedSpawn(request fleet.Submission) (fleet.Spawn, error) {
	if briefCleared(request) {
		request.Brief = oldRowsBriefCleared
	}
	return fleet.ValidateSubmission(request)
}

// replaysStoredSpawn reports whether request is the one old was accepted from.
// A cleared brief is no longer in the stored request, so the fingerprint taken
// at the claim answers for it.
func (h *HubServer) replaysStoredSpawn(ctx context.Context, old hubSpawnTask, request fleet.Submission) (bool, error) {
	sent, err := json.Marshal(request)
	if err != nil {
		return false, err
	}
	if !briefCleared(old.Request) {
		stored, err := json.Marshal(old.Request)
		return string(stored) == string(sent), err
	}
	fingerprint, err := h.inbox.store.spawnFingerprint(ctx, old.Request.RequestID)
	if err != nil {
		return false, err
	}
	sum := sha256.Sum256(sent)
	return fingerprint == hex.EncodeToString(sum[:]), nil
}

func (s *laneInboxStore) spawnFingerprint(parent context.Context, requestID string) (string, error) {
	ctx, done := s.op(parent)
	defer done()
	var fingerprint string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT fingerprint FROM spawn_operations WHERE request_id=?`), requestID).Scan(&fingerprint)
	return fingerprint, err
}

// readOldRowsClearLimit reads the setting: the most rows of each set to clear in
// a day. Zero is off. A missing file or a zero is off without an error; a file
// that says anything else is off with one.
func readOldRowsClearLimit(path string) (int, error) {
	if path == "" {
		return 0, nil
	}
	info, err := os.Stat(path)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, errors.New("the setting is not a regular file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return 0, err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return 0, err
	}
	limit := 0
	for key, value := range fields {
		if key != "max_rows_per_day" {
			return 0, fmt.Errorf("unknown key %q", key)
		}
		if err := json.Unmarshal(value, &limit); err != nil {
			return 0, err
		}
	}
	if limit < 0 {
		return 0, errors.New("max_rows_per_day is negative")
	}
	return limit, nil
}

// oldRowsClearLimit is the setting as the clearing reads it, with one warning a
// day for a broken file.
func (h *HubServer) oldRowsClearLimit() int {
	limit, err := readOldRowsClearLimit(h.oldRows.clearPath)
	if err != nil {
		if date := loopDateOf(h.now()); h.oldRows.clearWarned != date {
			h.oldRows.clearWarned = date
			h.logger.Warn("hub old rows clearing is off: the setting file is broken", "path", h.oldRows.clearPath, "error", err)
		}
		return 0
	}
	return limit
}

// oldRowsClearDoc is the hk document of one day's clearing.
type oldRowsClearDoc struct {
	V             int             `json:"v"`
	At            time.Time       `json:"at"`
	Day           string          `json:"day"`
	MaxRowsPerDay int             `json:"max_rows_per_day"`
	Operations    oldRowsClearSet `json:"operations"`
	Snapshots     oldRowsClearSet `json:"snapshots"`
}

// oldRowsClearSet is what happened to one set, in counts.
type oldRowsClearSet struct {
	Cleared int `json:"cleared"`
	// Bytes is the text removed: brief bytes, or snapshot body bytes.
	Bytes   int64          `json:"bytes"`
	Skipped map[string]int `json:"skipped"`
	// Remaining is the listed rows the day's clearing did not try.
	Remaining int `json:"remaining"`
	// IDsSHA256 is over the sorted ids of the cleared rows, as the list's.
	IDsSHA256 string `json:"ids_sha256"`
	Stopped   string `json:"stopped,omitempty"`
}

// oldRowsCandidate is a row the list's tests passed, with what was read of it.
type oldRowsCandidate struct {
	// id is the request id.
	id string
	// snapshot is the snapshot's attempt, 0 for an operation.
	snapshot int
	// status, attempt and endedMS are the operation's.
	status  string
	attempt int
	endedMS int64
	size    int
	// sum is over the whole payload of the row to clear.
	sum [sha256.Size]byte
}

// listID is the id the list and the clearing hash.
func (c oldRowsCandidate) listID() string {
	if c.snapshot == 0 {
		return c.id
	}
	return fmt.Sprintf("%s/%d", c.id, c.snapshot)
}

// oldRowsBatchFunc clears the rows of one batch that still pass, in one
// transaction, and counts the others by reason.
type oldRowsBatchFunc func(ctx context.Context, batch []oldRowsCandidate, cutMS int64) (cleared []oldRowsCandidate, skipped map[string]int, err error)

// clearOldRowsSet clears one set, oldest end first, in batches, up to limit. The
// setting is read again before every batch.
func (h *HubServer) clearOldRowsSet(ctx context.Context, name string, rows []oldRowsCandidate, limit int, cutMS int64, clearBatch oldRowsBatchFunc) oldRowsClearSet {
	slices.SortFunc(rows, func(a, b oldRowsCandidate) int {
		switch {
		case a.endedMS != b.endedMS:
			if a.endedMS < b.endedMS {
				return -1
			}
			return 1
		case a.id != b.id:
			return strings.Compare(a.id, b.id)
		}
		return a.snapshot - b.snapshot
	})
	set := oldRowsClearSet{Skipped: map[string]int{}}
	var ids []string
	for batch := 1; len(rows) > 0 && set.Cleared < limit; batch++ {
		if h.oldRows.beforeClearBatch != nil {
			h.oldRows.beforeClearBatch(name, batch)
		}
		current := h.oldRowsClearLimit()
		if current == 0 {
			set.Stopped = oldRowsStopSettingOff
			break
		}
		limit = min(limit, current)
		n := min(hubOldRowsClearBatch, limit-set.Cleared, len(rows))
		if n <= 0 {
			break
		}
		cleared, skipped, err := clearBatch(ctx, rows[:n], cutMS)
		if err != nil {
			set.Stopped = oldRowsStopFailed
			h.logger.Warn("hub old rows batch not cleared", "set", name, "error", h.inbox.store.loggable("old_rows_clear", err))
			break
		}
		rows = rows[n:]
		for _, row := range cleared {
			set.Cleared++
			set.Bytes += int64(row.size)
			ids = append(ids, row.listID())
		}
		for reason, count := range skipped {
			set.Skipped[reason] += count
		}
	}
	set.Remaining = len(rows)
	slices.Sort(ids)
	hash := sha256.New()
	for _, id := range ids {
		_, _ = io.WriteString(hash, id+"\n")
	}
	set.IDsSHA256 = hex.EncodeToString(hash.Sum(nil))
	return set
}

// clearOldRows is the day's clearing. It does nothing while the setting is off,
// and once the stored document names today. The document is written before the
// first row changes, so that a hub restarted in the middle does not clear a
// second day's worth, and again with the counts.
func (h *HubServer) clearOldRows(ctx context.Context) error {
	limit := h.oldRowsClearLimit()
	if limit == 0 {
		return nil
	}
	now := h.now().UTC()
	day := now.Format(time.DateOnly)
	read := h.oldRows.docRead
	if read == nil {
		read = readHKDocumentBody
	}
	readCtx, cancel := context.WithTimeout(ctx, handoffkeepTimeout)
	body, found, err := read(readCtx, hubOldRowsClearDocKey)
	cancel()
	if err != nil {
		return fmt.Errorf("stored document: %w", err)
	}
	doc := oldRowsClearDoc{V: hubOldRowsClearVersion, At: now, Day: day, MaxRowsPerDay: limit,
		Operations: oldRowsClearSet{Skipped: map[string]int{}}, Snapshots: oldRowsClearSet{Skipped: map[string]int{}}}
	if found {
		// A document of any version names its day. One that does not cannot be
		// read: nothing is cleared today, and it is replaced so that a later day
		// can go on.
		var stored struct {
			Day string `json:"day"`
		}
		err := json.Unmarshal([]byte(body), &stored)
		if err == nil {
			_, err = time.Parse(time.DateOnly, stored.Day)
		}
		if err != nil {
			doc.Operations.Stopped, doc.Snapshots.Stopped = oldRowsStopStored, oldRowsStopStored
			return errors.Join(errors.New("stored document names no day; nothing cleared today"), h.publishOldRowsClear(ctx, doc))
		}
		if stored.Day == day {
			return nil
		}
	}
	doc.Operations.Stopped, doc.Snapshots.Stopped = oldRowsStopRunning, oldRowsStopRunning
	if err := h.publishOldRowsClear(ctx, doc); err != nil {
		return fmt.Errorf("document not written, nothing cleared: %w", err)
	}
	scan, scanErr := h.oldRowsScan(ctx, now)
	if scanErr != nil {
		doc.Operations.Stopped, doc.Snapshots.Stopped = oldRowsStopReadFailed, oldRowsStopReadFailed
		return errors.Join(scanErr, h.publishOldRowsClear(ctx, doc))
	}
	cutMS := scan.doc.Cutoff.UnixMilli()
	doc.Snapshots = h.clearOldRowsSet(ctx, "snapshots", scan.snapshots, limit, cutMS, h.clearOldSnapshots)
	// A set that ended early ends the whole clearing.
	if stopped := doc.Snapshots.Stopped; stopped != "" {
		doc.Operations = oldRowsClearSet{Skipped: map[string]int{}, Remaining: len(scan.operations), Stopped: stopped, IDsSHA256: hex.EncodeToString(sha256.New().Sum(nil))}
	} else {
		doc.Operations = h.clearOldRowsSet(ctx, "operations", scan.operations, limit, cutMS, h.clearOldBriefs)
	}
	h.logger.Info("hub old rows cleared", "day", day, "max_rows_per_day", limit,
		"briefs", doc.Operations.Cleared, "brief_bytes", doc.Operations.Bytes, "brief_remaining", doc.Operations.Remaining,
		"snapshots", doc.Snapshots.Cleared, "snapshot_bytes", doc.Snapshots.Bytes, "snapshot_remaining", doc.Snapshots.Remaining,
		"stopped", doc.Operations.Stopped)
	return h.publishOldRowsClear(ctx, doc)
}

func (h *HubServer) publishOldRowsClear(ctx context.Context, doc oldRowsClearDoc) error {
	raw, err := json.Marshal(doc)
	if err != nil {
		return err
	}
	writeCtx, cancel := context.WithTimeout(ctx, handoffkeepTimeout)
	defer cancel()
	return h.loopsPublish(writeCtx, hubOldRowsClearDocKey, string(raw))
}

// oldRowsTx runs one batch in a transaction, under the store's operation limit.
func (h *HubServer) oldRowsTx(parent context.Context, run func(ctx context.Context, tx *sql.Tx) error) error {
	store := h.inbox.store
	timeout := h.oldRows.pageTimeout
	if timeout <= 0 {
		timeout = laneInboxOpTimeout
	}
	ctx, done := store.opWithin(parent, timeout)
	defer done()
	tx, err := store.beginTx(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := run(ctx, tx); err != nil {
		return err
	}
	return tx.Commit()
}

// updatedOne is whether a guarded update found its row.
func (s *laneInboxStore) updatedOne(result sql.Result) (bool, error) {
	n, err := s.dialect.rowsMatched(result)
	return n == 1, err
}

// clearOldBriefs empties the briefs of batch.
func (h *HubServer) clearOldBriefs(ctx context.Context, batch []oldRowsCandidate, cutMS int64) ([]oldRowsCandidate, map[string]int, error) {
	store := h.inbox.store
	var cleared []oldRowsCandidate
	skipped := map[string]int{}
	// No request is claimed while the batch runs, so no new successor can name
	// a job between the read of the live operations and the commit.
	store.claimGate.Lock()
	defer store.claimGate.Unlock()
	err := h.oldRowsTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		replaced, err := store.oldRowsReplacedJobs(ctx, tx)
		if err != nil {
			return err
		}
		marks := strings.TrimSuffix(strings.Repeat("?,", len(batch)), ",")
		ids := make([]any, len(batch))
		for i, candidate := range batch {
			ids[i] = candidate.id
		}
		held, err := store.oldOperationHolds(ctx, tx, `so.request_id IN (`+marks+`)`, ids, cutMS)
		if err != nil {
			return err
		}
		type current struct {
			row     oldOperation
			payload string
		}
		now := make(map[string]current, len(batch))
		rows, err := tx.QueryContext(ctx, store.q(oldOperationSelect+` WHERE request_id IN (`+marks+`)`), ids...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			row, payload, err := scanOldOperation(rows)
			if err != nil {
				return err
			}
			now[row.id] = current{row, payload}
		}
		if err := errors.Join(rows.Err(), rows.Close()); err != nil {
			return err
		}
		for _, candidate := range batch {
			read, ok := now[candidate.id]
			row := read.row
			why, emptied := "", ""
			switch {
			case !ok:
				why = oldRowsSkipGone
			case oldRowsEndKeep(row.status, row.endedMS, cutMS) != "":
				why = oldRowsEndKeep(row.status, row.endedMS, cutMS)
			case row.briefBytes == 0:
				why = oldRowNoBrief
			case !row.briefHKDoc:
				why = oldRowsSkipNoHKDoc
			case len(held[row.id]) != 0:
				why = held[row.id][0]
			case replaced[row.job]:
				why = oldRowReplacementLive
			case row.sum != candidate.sum || row.status != candidate.status || row.attempt != candidate.attempt || row.endedMS != candidate.endedMS:
				why = oldRowsSkipChanged
			default:
				var shaped bool
				if emptied, shaped = emptiedBrief(read.payload); !shaped {
					why = oldRowsSkipShape
				}
			}
			if why != "" {
				skipped[why]++
				continue
			}
			if h.oldRows.beforeClearWrite != nil {
				h.oldRows.beforeClearWrite(ctx, tx, "operations", candidate.listID())
			}
			result, err := tx.ExecContext(ctx, store.q(`UPDATE spawn_operations SET payload=? WHERE request_id=? AND payload=? AND status=? AND attempt=? AND terminal_ms=?`),
				emptied, row.id, read.payload, row.status, row.attempt, row.endedMS)
			if err != nil {
				return err
			}
			if ok, err := store.updatedOne(result); err != nil {
				return err
			} else if !ok {
				skipped[oldRowsSkipChanged]++
				continue
			}
			cleared = append(cleared, candidate)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return cleared, skipped, nil
}

// oldRowsReplacedJobs is the jobs a live operation takes over from, by each
// place that can name one.
func (s *laneInboxStore) oldRowsReplacedJobs(ctx context.Context, tx *sql.Tx) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, s.q(oldOperationSelect+` WHERE status NOT IN (`+spawnTerminalStatuses+`)`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	replaced := map[string]bool{}
	for rows.Next() {
		row, _, err := scanOldOperation(rows)
		if err != nil {
			return nil, err
		}
		for _, job := range row.replaces {
			replaced[job] = true
		}
	}
	return replaced, errors.Join(rows.Err(), rows.Close())
}

// clearOldSnapshots empties the snapshot bodies of batch.
func (h *HubServer) clearOldSnapshots(ctx context.Context, batch []oldRowsCandidate, cutMS int64) ([]oldRowsCandidate, map[string]int, error) {
	store := h.inbox.store
	var cleared []oldRowsCandidate
	skipped := map[string]int{}
	err := h.oldRowsTx(ctx, func(ctx context.Context, tx *sql.Tx) error {
		for _, candidate := range batch {
			row, payload, found, err := store.oldSnapshot(ctx, tx, candidate.id, candidate.snapshot)
			if err != nil {
				return err
			}
			why := ""
			switch {
			case !found:
				why = oldRowsSkipGone
			case len(oldSnapshotKeeps(row, cutMS)) != 0:
				why = oldSnapshotKeeps(row, cutMS)[0]
			case row.sum != candidate.sum || row.status != candidate.status || row.opAttempt != candidate.attempt || row.endedMS != candidate.endedMS:
				why = oldRowsSkipChanged
			}
			if why != "" {
				skipped[why]++
				continue
			}
			if h.oldRows.beforeClearWrite != nil {
				h.oldRows.beforeClearWrite(ctx, tx, "snapshots", candidate.listID())
			}
			result, err := tx.ExecContext(ctx, store.q(`UPDATE spawn_placement_snapshots SET payload=? WHERE request_id=? AND attempt=? AND recorded=1 AND payload=? AND NOT EXISTS (SELECT 1 FROM placement_record_outbox x WHERE x.request_id=? AND x.attempt=?) AND EXISTS (SELECT 1 FROM spawn_operations o WHERE o.request_id=? AND o.status=? AND o.attempt=? AND o.terminal_ms=?)`),
				oldRowsClearedSnapshot, candidate.id, candidate.snapshot, payload, candidate.id, candidate.snapshot, candidate.id, row.status, row.opAttempt, row.endedMS)
			if err != nil {
				return err
			}
			if ok, err := store.updatedOne(result); err != nil {
				return err
			} else if !ok {
				skipped[oldRowsSkipChanged]++
				continue
			}
			cleared = append(cleared, candidate)
		}
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	return cleared, skipped, nil
}

// oldSnapshot reads one snapshot as the list does.
func (s *laneInboxStore) oldSnapshot(ctx context.Context, tx *sql.Tx, requestID string, attempt int) (oldSnapshot, string, bool, error) {
	rows, err := tx.QueryContext(ctx, s.q(oldSnapshotSelect+` WHERE p.request_id=? AND p.attempt=?`), requestID, attempt)
	if err != nil {
		return oldSnapshot{}, "", false, err
	}
	defer rows.Close()
	if !rows.Next() {
		return oldSnapshot{}, "", false, rows.Err()
	}
	row, payload, err := scanOldSnapshot(rows)
	if err != nil {
		return oldSnapshot{}, "", false, err
	}
	return row, payload, true, rows.Close()
}

// emptiedBrief is payload with the value of its "brief" key made "", and every
// other byte as it was, keys this build does not know among them. It is false
// unless payload is one object that names the brief once, as "brief", with a
// string.
func emptiedBrief(payload string) (string, bool) {
	if !json.Valid([]byte(payload)) {
		return "", false
	}
	decoder := json.NewDecoder(strings.NewReader(payload))
	if token, err := decoder.Token(); err != nil || token != json.Delim('{') {
		return "", false
	}
	found, start, end := 0, 0, 0
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return "", false
		}
		var value json.RawMessage
		if err := decoder.Decode(&value); err != nil {
			return "", false
		}
		// The decoder matches a field name without regard to case, so another
		// spelling would be read as the brief too.
		name, _ := token.(string)
		if !strings.EqualFold(name, "brief") {
			continue
		}
		if name != "brief" || len(value) == 0 || value[0] != '"' {
			return "", false
		}
		found++
		end = int(decoder.InputOffset())
		start = end - len(value)
	}
	if found != 1 {
		return "", false
	}
	return payload[:start] + `""` + payload[end:], true
}
