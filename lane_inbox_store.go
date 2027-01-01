package panewire

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
)

// This is the hub's durable queue, not the node's filesystem emit spool.
// Synchronous commits precede producer ACKs. The SQLite database and its WAL
// belong on persistent storage and must be backed up together using SQLite;
// the Postgres backend (lane_inbox_store_postgres.go) holds the same tables.
// Both backends run the same statements through s.q, which only rebinds
// placeholders; what differs is asked of the dialect (hub_sql_dialect.go), so
// one method set is the store contract for either.
type laneInboxStore struct {
	db      *sql.DB
	dialect sqlDialect
	// life ends when abort is called: every in-flight and later call fails
	// at once, so shutdown never waits on a stalled database.
	life  context.Context
	abort context.CancelFunc
	mu    sync.Mutex
	// notify is closed and replaced when a new unread item lands (an
	// inbox-class item or a must-ack one), waking every long-poll waiter so
	// they re-check for unread work.
	notify chan struct{}
	// batchesGen counts the writes that can change the pending batch page:
	// a lane_inbox_batches or lane_inbox_batch_quarantine row, or a claim,
	// ack, read or supersede on the lane_inbox rows the page counts and
	// retires by. The flush re-reads the page only when this moves or its
	// fallback lapses, so an idle hub does not scan either table every tick
	// (hk 4910).
	batchesGen atomic.Uint64
	// workGen counts the writes that can create or change batch work: an
	// insert, a hold or digest change, a read, ack, supersede or claim
	// release on lane_inbox. The flush builds batches only when it moves, the
	// earliest known due time passes, or the safety fallback lapses
	// (inbox_work_gate.go).
	workGen atomic.Uint64
	// inboxChange tells the re-wake pass which lanes' unread sets and which
	// lane list may have changed (inbox_change_signal.go, hk 6257).
	inboxChange inboxChangeSignal
	// reads gates the hub's polling loops on writes and due times, one gate
	// per loop (read_gate.go, hk 5302).
	reads [readKinds]readGate
	// succeededNoticesMarked is the rows the one-time backfill of succeeded
	// spawn notices updated, when this store's start applied it; nil otherwise
	// (hub_spawn_notice_recorded.go).
	succeededNoticesMarked *int64
	// spawnBoundBackfilled is the size of each batch of the one-time backfill
	// of bound_machine and exclusive, when this start ran it (empty when it
	// found no row); nil otherwise.
	spawnBoundBackfilled []int
	// spawnBoundRepairBatches is the rows in each batch this start's repair of
	// in-flight rows read, and spawnBoundRepaired the rows it rewrote
	// (hub_spawn_drain.go).
	spawnBoundRepairBatches []int
	spawnBoundRepaired      int
	// earlierCopiesMarked is the rows markEarlierObligationCopies marked at
	// this start.
	earlierCopiesMarked int64
	// spawnRetryDelay is the hub's re-placement back-off after a request's
	// n-th failed attempt (hub_spawn_park.go); nil retries at once.
	spawnRetryDelay func(failures int) time.Duration
	// outboxReconcileCtx, set by a test, sees the context the start-up outbox
	// reconcile runs under (hk 5298).
	outboxReconcileCtx func(context.Context)
	// landingIntent, set by the hub, decides inside the spawn completion
	// transaction whether a succeeded successor owes a supersede close.
	landingIntent func(hubSpawnTask) (supersedeLanding, bool)
	// spawnFrozen refuses every new spawn row (--spawn-rollback-drain).
	spawnFrozen bool
}

type laneInboxItem struct {
	SurfacedAt      int64              `json:"surfaced_at_ms,omitempty"`
	HoldUntil       int64              `json:"hold_until_ms,omitempty"`
	SupersededAt    int64              `json:"superseded_at_ms,omitempty"`
	SupersededBy    int64              `json:"superseded_by,omitempty"`
	Fresh           bool               `json:"-"`
	ID              int64              `json:"id"`
	Lane            string             `json:"lane"`
	Kind            string             `json:"kind"`
	Class           string             `json:"delivery_class"`
	Event           hubJobEventPayload `json:"event"`
	CreatedAt       int64              `json:"created_at_ms"`
	DeliveredAt     int64              `json:"delivered_at_ms,omitempty"`
	ReadAt          int64              `json:"read_at_ms,omitempty"`
	AckedAt         int64              `json:"acked_at_ms,omitempty"`
	DueAt           int64              `json:"due_at_ms,omitempty"`
	DigestAt        int64              `json:"digest_at_ms,omitempty"`
	DigestBatch     string             `json:"digest_batch,omitempty"`
	EscalationBatch string             `json:"escalation_batch,omitempty"`
	// MustAck marks an item that stays unread until `inbox ack`, even after
	// it was injected into a pane or read (mustAckNotifyTypes).
	MustAck bool `json:"must_ack,omitempty"`
}

// laneInboxUnread is the unread predicate every reader shares: a must-ack
// item until it is acked, any other inbox-class item until it is read or
// acked. Interrupt items without must-ack are read when stored.
const laneInboxUnread = `(superseded_at=0 AND ((must_ack=1 AND acked_at=0) OR (must_ack=0 AND class='inbox' AND read_at=0)))`

type laneInboxBatch struct {
	ID   string
	Lane string
	Text string
}

func (b laneInboxBatch) invalidReason() string {
	if len(b.Text) > laneEventTextLimit && !strings.HasPrefix(b.ID, "held-") {
		return "lane.event text exceeds 2048 bytes"
	}
	if !validLaneEventText(b.Text) {
		return "lane.event text is empty, invalid UTF-8, or contains control characters"
	}
	if !validLaneEventID(b.ID) || !validLaneReference(b.Lane) {
		return "invalid lane.event batch identity or lane"
	}
	return ""
}

func openLaneInboxStore(path string) (*laneInboxStore, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	err = f.Chmod(0600)
	closeErr := f.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, closeErr
	}
	db, err := sql.Open("sqlite", path)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(context.Background(), laneInboxOpTimeout)
	defer cancel()
	for _, q := range []string{
		// busy_timeout must come before the first DDL statement: a reopen
		// while the previous store's last connection still holds the file
		// lock (its rollback and WAL checkpoint run after Close returns) has
		// to wait, not fail at once with SQLITE_BUSY (hk 5449).
		`PRAGMA busy_timeout=5000`,
		inboxSurfaceSchema,
		`CREATE INDEX IF NOT EXISTS lane_inbox_surfaces_lane ON lane_inbox_surfaces(lane,delivered_at)`,
		`PRAGMA journal_mode=WAL`, `PRAGMA synchronous=FULL`,
		`CREATE TABLE IF NOT EXISTS lane_inbox (
   id INTEGER PRIMARY KEY, event_key TEXT NOT NULL UNIQUE, lane TEXT NOT NULL,
   kind TEXT NOT NULL, class TEXT NOT NULL CHECK(class IN ('inbox','interrupt')),
   payload TEXT NOT NULL, created_at INTEGER NOT NULL, read_at INTEGER NOT NULL DEFAULT 0,
   acked_at INTEGER NOT NULL DEFAULT 0, due_at INTEGER NOT NULL DEFAULT 0,
   digest_at INTEGER NOT NULL DEFAULT 0, digest_batch TEXT NOT NULL DEFAULT '',
   escalation_batch TEXT NOT NULL DEFAULT '')`,
		`CREATE INDEX IF NOT EXISTS lane_inbox_unread ON lane_inbox(lane) WHERE class='inbox' AND read_at=0`,
		`CREATE INDEX IF NOT EXISTS lane_inbox_due ON lane_inbox(due_at) WHERE class='inbox' AND read_at=0 AND escalation_batch=''`,
		`CREATE INDEX IF NOT EXISTS lane_inbox_digest ON lane_inbox(lane,digest_at) WHERE digest_at>0 AND digest_batch=''`,
		// The batch page counts each pending batch's items through these two
		// claim columns (hk 4889; the Postgres twin is migration 0020). Most
		// items carry neither, so the indexes stay partial.
		`CREATE INDEX IF NOT EXISTS lane_inbox_digest_batch ON lane_inbox(digest_batch) WHERE digest_batch<>''`,
		`CREATE INDEX IF NOT EXISTS lane_inbox_escalation_batch ON lane_inbox(escalation_batch) WHERE escalation_batch<>''`,
		// Pruning must not let SQLite reuse a deleted, publicly ackable ID.
		`CREATE TABLE IF NOT EXISTS lane_inbox_id_floor (singleton INTEGER PRIMARY KEY CHECK(singleton=1), floor INTEGER NOT NULL)`,
		`INSERT OR IGNORE INTO lane_inbox_id_floor(singleton,floor) VALUES(1,0)`,
		`CREATE TABLE IF NOT EXISTS lane_inbox_batches (id TEXT PRIMARY KEY, lane TEXT NOT NULL, text TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS lane_inbox_batch_quarantine (batch_id TEXT PRIMARY KEY, reason TEXT NOT NULL)`,
		// Stores that quarantined a batch before sent=2 existed: make it terminal
		// (hk 7117). Idempotent; the Postgres and MySQL twin is migration 0047/0044.
		`UPDATE lane_inbox_batches SET sent=2 WHERE sent=0 AND id IN (SELECT batch_id FROM lane_inbox_batch_quarantine)`,
		`CREATE TABLE IF NOT EXISTS drain_wake_lanes (lane TEXT PRIMARY KEY, pending INTEGER NOT NULL DEFAULT 0, last_sent INTEGER NOT NULL DEFAULT 0)`,
		`CREATE TABLE IF NOT EXISTS hub_stop_nodes (machine_id TEXT PRIMARY KEY, last_seen INTEGER NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS hub_running_instance (slot VARCHAR(16) PRIMARY KEY, instance_id VARCHAR(36) NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS hub_stop_checkpoints (instance_id VARCHAR(36) PRIMARY KEY, cohort TEXT NOT NULL)`,
		`CREATE TABLE IF NOT EXISTS hub_deploy_operations (operation_id VARCHAR(16) PRIMARY KEY, instance_id VARCHAR(36) NOT NULL, pinned BIGINT NOT NULL)`,
		artifactRolloutSchema,
		artifactLaneHeadSchema,
		poolActionSchema,
		`CREATE INDEX IF NOT EXISTS pool_actions_job ON pool_actions(job, phase)`,
		`CREATE INDEX IF NOT EXISTS pool_actions_phase ON pool_actions(phase, id)`,
		accountCreditMarkSchema,
		oneTimeActionSchema,
		supersedeFenceSchema,
		`INSERT OR IGNORE INTO supersede_fence(singleton,generation) VALUES(1,1)`,
		supersedeLandingSchema,
		`CREATE INDEX IF NOT EXISTS supersede_landings_pending ON supersede_landings(state, tried_ms, created_ms)`,
		quotaSettlementSchema,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			db.Close()
			return nil, err
		}
	}
	if _, err := addLaneInboxColumn(ctx, db, "hold_until", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		db.Close()
		return nil, err
	}
	if _, err := addLaneInboxColumn(ctx, db, "delivered_at", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		db.Close()
		return nil, err
	}
	stageAdded, err := addLaneInboxColumn(ctx, db, "delivery_stage", "TEXT NOT NULL DEFAULT ''")
	if err != nil {
		db.Close()
		return nil, err
	}
	for _, column := range []struct{ name, definition string }{
		{"delivery_reason", "TEXT NOT NULL DEFAULT ''"},
		{"delivery_machine", "TEXT NOT NULL DEFAULT ''"},
		{"delivery_pane", "TEXT NOT NULL DEFAULT ''"},
		{"delivery_at", "INTEGER NOT NULL DEFAULT 0"},
		{"relay_id", "INTEGER NOT NULL DEFAULT 0"},
		{"undeliverable_job_id", "TEXT NOT NULL DEFAULT ''"},
		{"undeliverable_closed_at", "INTEGER NOT NULL DEFAULT 0"},
		{"undeliverable_reason", "TEXT NOT NULL DEFAULT ''"},
		{"undeliverable_source_lane", "TEXT NOT NULL DEFAULT ''"},
		{"undeliverable_owner_lane", "TEXT NOT NULL DEFAULT ''"},
		{"undeliverable_no_relay", "INTEGER NOT NULL DEFAULT 0"},
		{"undeliverable_notices_filed", "INTEGER NOT NULL DEFAULT 0"},
		{"undeliverable_relay_retired", "INTEGER NOT NULL DEFAULT 0"},
	} {
		if _, err := addLaneInboxColumn(ctx, db, column.name, column.definition); err != nil {
			db.Close()
			return nil, err
		}
	}
	if stageAdded {
		if err := backfillLaneInboxDeliveryStage(ctx, db); err != nil {
			db.Close()
			return nil, err
		}
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS lane_inbox_relay_id ON lane_inbox(relay_id) WHERE relay_id<>0`); err != nil {
		db.Close()
		return nil, err
	}
	for _, column := range []struct{ name, definition string }{{"cause", "TEXT"}, {"superseded_at", "INTEGER NOT NULL DEFAULT 0"}, {"superseded_by", "INTEGER NOT NULL DEFAULT 0"}} {
		if _, err := addLaneInboxColumn(ctx, db, column.name, column.definition); err != nil {
			db.Close()
			return nil, err
		}
	}
	if err := addLaneInboxAckState(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if err := addLaneInboxMustAck(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	// Stores from before hk 5250 lack the wait columns on
	// one_time_action_notices; fresh stores already have them in
	// oneTimeActionSchema.
	for _, column := range []struct{ name, definition string }{
		{"wait_task_id", "BIGINT NOT NULL DEFAULT 0"},
		{"wait_id", "BIGINT NOT NULL DEFAULT 0"},
		{"confirmed_ms", "BIGINT NOT NULL DEFAULT 0"},
		{"anchor_ref", "TEXT NOT NULL DEFAULT ''"},
		{"sighted_ms", "BIGINT NOT NULL DEFAULT 0"},
	} {
		if _, err := addTableColumn(ctx, db, "one_time_action_notices", column.name, column.definition); err != nil {
			db.Close()
			return nil, err
		}
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS lane_inbox_hold ON lane_inbox(lane,hold_until) WHERE hold_until>0 AND digest_batch='' AND acked_at=0`); err != nil {
		db.Close()
		return nil, err
	}
	// The held and digest passes (hk 6081) scan these predicates in id order.
	// Each index is partial on the pass's own predicate and holds only the
	// rows the pass can claim; the Postgres twin is migration 0038 and MySQL's
	// is 0031, which cannot be partial. The indexes are additive: an older
	// binary never names them.
	for _, q := range []string{
		`CREATE INDEX IF NOT EXISTS lane_inbox_hold_pending ON lane_inbox(id) WHERE hold_until>0 AND digest_batch='' AND acked_at=0 AND superseded_at=0`,
		`CREATE INDEX IF NOT EXISTS lane_inbox_digest_pending ON lane_inbox(id) WHERE class='interrupt' AND acked_at=0 AND superseded_at=0 AND digest_at>0 AND digest_batch='' AND hold_until=0`,
	} {
		if _, err := db.ExecContext(ctx, q); err != nil {
			db.Close()
			return nil, err
		}
	}
	for _, q := range deliveryObligationSchema {
		if _, err := db.ExecContext(ctx, q); err != nil {
			db.Close()
			return nil, err
		}
	}
	for _, q := range relayStaleNoticeSchema {
		if _, err := db.ExecContext(ctx, q); err != nil {
			db.Close()
			return nil, err
		}
	}
	if err := addDeliveryNoticeColumns(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	if err := addStaleReplayJobVia(ctx, db); err != nil {
		db.Close()
		return nil, err
	}
	store := newLaneInboxStore(db, dialectSQLite)
	if err := store.migrateStaleReplayBindingKey(ctx); err != nil {
		store.close()
		return nil, err
	}
	if err := store.seedDeliveryReconcilerState(ctx); err != nil {
		store.close()
		return nil, err
	}
	return store, nil
}

// laneInboxOpTimeout bounds every store call, including one makeBatches
// transaction. SQLite's own busy_timeout is 5s. laneInboxStartupTimeout
// bounds the startup scans, which read every unread item once: a backlog
// slower than one ordinary call must not disable digests at start.
const (
	laneInboxOpTimeout      = 10 * time.Second
	laneInboxStartupTimeout = 2 * time.Minute
)

// laneInboxClaimChunk is how many item ids one claim UPDATE names, so a
// backlog costs one statement per chunk, not one per item.
const laneInboxClaimChunk = 500

func newLaneInboxStore(db *sql.DB, dialect sqlDialect) *laneInboxStore {
	life, abort := context.WithCancel(context.Background())
	s := &laneInboxStore{db: db, dialect: dialect, life: life, abort: abort, notify: make(chan struct{})}
	for k := range s.reads {
		s.reads[k].init(readKindNames[k])
	}
	return s
}

// op returns the context for one store call: parent's deadline capped at
// laneInboxOpTimeout, and cancelled by abort. Every database call in this
// store takes one (TestLaneInboxStoreCallsTakeAContext).
func (s *laneInboxStore) op(parent context.Context) (context.Context, context.CancelFunc) {
	return s.opWithin(parent, laneInboxOpTimeout)
}

func (s *laneInboxStore) opWithin(parent context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithTimeout(parent, timeout)
	stop := context.AfterFunc(s.life, cancel)
	if s.life.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel() }
}

// q rebinds the store's ?-placeholders for the backend.
func (s *laneInboxStore) q(query string) string {
	return s.dialect.rebind(query)
}

// beginTx opens a transaction at the isolation level the dialect names. Every
// store transaction starts here.
func (s *laneInboxStore) beginTx(ctx context.Context) (*sql.Tx, error) {
	return s.dialect.begin(ctx, s.db)
}

// storedKey is the event_key column's form of key (sqlDialect.storedKey).
func (s *laneInboxStore) storedKey(key string) any {
	return s.dialect.storedKey(key)
}

// eventKeyPredicate matches both representations found after a MySQL
// copy-back, while preserving the original PostgreSQL form for older rows.
func (s *laneInboxStore) eventKeyPredicate(key string) (string, []any) {
	keys := s.dialect.storedKeys(key)
	if len(keys) > 1 {
		return "event_key IN (?,?)", keys
	}
	return "event_key=?", keys
}

// close ends every in-flight call, then closes the database.
func (s *laneInboxStore) close() error {
	s.abort()
	return s.db.Close()
}

// loggable returns err fit for a log line (sqlDialect.loggable).
func (s *laneInboxStore) loggable(step string, err error) error {
	return s.dialect.loggable(step, err)
}

// markBatchSent records that handoffkeep now owns a batch's identity. A row
// removed from the pending page opens the gate for its next page (hk 4910).
func (s *laneInboxStore) markBatchSent(id string) error {
	ctx, done := s.op(s.life)
	defer done()
	result, err := s.db.ExecContext(ctx, s.q(`UPDATE lane_inbox_batches SET sent=1 WHERE id=? AND sent=0`), id)
	if err != nil {
		return err
	}
	removed, err := s.dialect.rowsMatched(result)
	if err != nil {
		return err
	}
	if removed > 0 {
		s.noteBatchesChanged()
	}
	return nil
}

// noteBatchesChanged marks the pending batch page stale: the flush owes it a
// read on its next pass. Every writer that can change which batches are
// pending, what they count, or whether they are retired calls it.
func (s *laneInboxStore) noteBatchesChanged() { s.batchesGen.Add(1) }

// noteWorkChanged marks batch work stale: the next flush tick builds held and
// digest batches. Every writer that can create or change that work calls it
// after its commit; the list is in docs/quiet-delivery.md.
func (s *laneInboxStore) noteWorkChanged() { s.workGen.Add(1) }

// workVersion is the batch-work change counter; the flush keeps the value
// its last pass started at and compares.
func (s *laneInboxStore) workVersion() uint64 { return s.workGen.Load() }

// batchesVersion is the pending batch page's change counter. The flush keeps
// the value it last read at and compares.
func (s *laneInboxStore) batchesVersion() uint64 { return s.batchesGen.Load() }

// addLaneInboxColumn adds a state column to pre-feature SQLite stores. added
// is true only when this call created it, so a caller can backfill once.
func addLaneInboxColumn(ctx context.Context, db *sql.DB, column, definition string) (added bool, err error) {
	return addTableColumn(ctx, db, "lane_inbox", column, definition)
}

// addTableColumn is addLaneInboxColumn for any hub-store table.
func addTableColumn(ctx context.Context, db *sql.DB, table, column, definition string) (added bool, err error) {
	rows, err := db.QueryContext(ctx, `PRAGMA table_info(`+table+`)`)
	if err != nil {
		return false, err
	}
	found := false
	for rows.Next() {
		var cid, notNull, pk int
		var name, typ string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &typ, &notNull, &dflt, &pk); err != nil {
			rows.Close()
			return false, err
		}
		found = found || name == column
	}
	err = rows.Err()
	rows.Close()
	if err != nil || found {
		return false, err
	}
	// A second hub opening the same store may add the column first.
	if _, err := db.ExecContext(ctx, `ALTER TABLE `+table+` ADD COLUMN `+column+` `+definition); err != nil {
		return false, ignoreDuplicateColumn(err)
	}
	return true, nil
}

func ignoreDuplicateColumn(err error) error {
	if strings.Contains(err.Error(), "duplicate column name") {
		return nil
	}
	return err
}

// addLaneInboxAckState adds the columns the ack-state lookup reads: the machine
// that relayed the row and the producer's event id. A store from before the
// columns gets event_id backfilled from the stored payload; sender stays empty
// for those rows, so only the operator and scoped services can see them.
func addLaneInboxAckState(ctx context.Context, db *sql.DB) error {
	if _, err := addLaneInboxColumn(ctx, db, "sender", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if _, err := addLaneInboxColumn(ctx, db, "event_id", "TEXT NOT NULL DEFAULT ''"); err != nil {
		return err
	}
	if err := backfillLaneInboxEventIDs(db); err != nil {
		return err
	}
	var err error
	_, err = db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS lane_inbox_event_id ON lane_inbox(event_id) WHERE event_id<>''`)
	return err
}

// backfillLaneInboxEventIDs fills event_id from the payload of rows stored
// before the column, once per store. The marker row and the UPDATE commit
// together, so a hub that stops half way (or two that open one file) redoes
// the backfill rather than skipping it, and a finished one is never rescanned:
// rows whose payload names no id would otherwise be read again on every start.
// The marker insert is the transaction's first statement, so it takes the
// write lock up front. A large store gets the startup timeout, not one call's.
func backfillLaneInboxEventIDs(db *sql.DB) error {
	ctx, cancel := context.WithTimeout(context.Background(), laneInboxStartupTimeout)
	defer cancel()
	tx, err := dialectSQLite.begin(ctx, db)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS lane_inbox_event_id_backfill (singleton INTEGER PRIMARY KEY CHECK(singleton=1))`); err != nil {
		return err
	}
	marked, err := tx.ExecContext(ctx, `INSERT OR IGNORE INTO lane_inbox_event_id_backfill(singleton) VALUES(1)`)
	if err != nil {
		return err
	}
	if n, _ := dialectSQLite.rowsMatched(marked); n == 1 {
		if _, err := tx.ExecContext(ctx, `UPDATE lane_inbox SET event_id=json_extract(payload,'$.event_id') WHERE event_id='' AND json_valid(payload) AND json_type(payload,'$.event_id')='text' AND json_extract(payload,'$.event_id')<>''`); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// backfillLaneInboxDeliveryStage gives rows stored before the stage columns
// the stage their other columns already prove: a confirmed delivery, or an
// inbox item the lane reads rather than receives in its pane. Every other old
// row stays empty and reads as queued.
func backfillLaneInboxDeliveryStage(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `UPDATE lane_inbox SET delivery_stage='delivered',delivery_at=delivered_at WHERE delivered_at>0 AND delivery_stage=''`); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `UPDATE lane_inbox SET delivery_stage='inbox_only' WHERE delivery_stage='' AND class='inbox'`)
	return err
}

func addLaneInboxMustAck(ctx context.Context, db *sql.DB) error {
	if _, err := addLaneInboxColumn(ctx, db, "must_ack", "INTEGER NOT NULL DEFAULT 0"); err != nil {
		return err
	}
	_, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS lane_inbox_must_ack ON lane_inbox(lane) WHERE must_ack=1 AND acked_at=0`)
	return err
}

// quarantineBatch refuses a batch for good. The batch turns terminal (sent=2)
// in the same transaction as its quarantine row, so the pending page's sent=0
// predicate never reaches it (hk 7117). A batch already sent keeps sent=1.
func (s *laneInboxStore) quarantineBatch(id, reason string) error {
	ctx, done := s.op(s.life)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, s.q(s.dialect.insertIgnore(`INSERT INTO lane_inbox_batch_quarantine(batch_id,reason) VALUES(?,?)`, "batch_id")), id, reason); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, s.q(`UPDATE lane_inbox_batches SET sent=2 WHERE id=? AND sent=0`), id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.noteBatchesChanged()
	return nil
}

func (s *laneInboxStore) quarantineInvalidBatches() error {
	invalid, err := s.invalidBatches()
	if err != nil {
		return err
	}
	for _, b := range invalid {
		if err := s.quarantineBatch(b.ID, b.invalidReason()); err != nil {
			return err
		}
	}
	return nil
}

func (s *laneInboxStore) invalidBatches() ([]laneInboxBatch, error) {
	ctx, done := s.opWithin(s.life, laneInboxStartupTimeout)
	defer done()
	rows, err := s.db.QueryContext(ctx, `SELECT id,lane,text FROM lane_inbox_batches b WHERE sent=0 AND NOT EXISTS (SELECT 1 FROM lane_inbox_batch_quarantine q WHERE q.batch_id=b.id)`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var invalid []laneInboxBatch
	for rows.Next() {
		var b laneInboxBatch
		if err := rows.Scan(&b.ID, &b.Lane, &b.Text); err != nil {
			return nil, err
		}
		if b.invalidReason() != "" {
			invalid = append(invalid, b)
		}
	}
	return invalid, rows.Err()
}

// recoverMustAct scans all unread originals at startup, including rows without
// a deadline and unsent, invalid legacy claims. A sent or externally owned
// claim stays intact, so restart cannot escalate an item twice.
func (s *laneInboxStore) recoverMustAct(policy *deliveryPolicy, now time.Time) error {
	unclaimed, err := s.unclaimedUnread()
	if err != nil {
		return err
	}
	var ids []int64
	for _, i := range unclaimed {
		// A design lane never escalates unread items, even a misfiled must-act
		// original; it can still read them with `inbox list` (hk 3410). Nor
		// does any other inbox-only lane: its wake is the line (hk 3602).
		if policy.inboxOnlyClass(i.Lane, now) != "" {
			continue
		}
		if !(i.Kind == "job.completed" && i.Event.Late) && policy.mustAct(i.Lane, i.Event) {
			ids = append(ids, i.ID)
		}
	}
	ctx, done := s.opWithin(s.life, laneInboxStartupTimeout)
	defer done()
	// Any positive timestamp in the past makes it immediately eligible.
	return s.updateIDs(ctx, s.db, `UPDATE lane_inbox SET due_at=1,escalation_batch=CASE WHEN escalation_batch IN (SELECT q.batch_id FROM lane_inbox_batch_quarantine q JOIN lane_inbox_batches b ON b.id=q.batch_id WHERE b.sent IN (0,2) AND q.reason<>'external scheduler owns lane digest') THEN '' ELSE escalation_batch END`, nil, ids)
}

type laneInboxExecer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// insertOnce runs a single-row INSERT and reports whether this call stored the
// row: false when a row with the same key was already there. It is for the
// callers that act on the difference (a fresh event, a claimed reservation);
// where the count is not read, the statement is insertIgnore. The dialect
// decides how a duplicate shows (sqlDialect.insertOnce).
func (s *laneInboxStore) insertOnce(ctx context.Context, db laneInboxExecer, insert, target string, args ...any) (bool, error) {
	result, err := db.ExecContext(ctx, s.q(s.dialect.insertOnce(insert, target)), args...)
	if err != nil {
		if s.dialect.duplicateKey(err) {
			return false, nil
		}
		return false, err
	}
	n, err := s.dialect.rowsMatched(result)
	return n == 1, err
}

// updateIDs runs update (a SET clause, its args first) on the rows named by
// ids, laneInboxClaimChunk ids per statement.
func (s *laneInboxStore) updateIDs(ctx context.Context, db laneInboxExecer, update string, args []any, ids []int64) error {
	for start := 0; start < len(ids); start += laneInboxClaimChunk {
		chunk := ids[start:min(start+laneInboxClaimChunk, len(ids))]
		values := append([]any{}, args...)
		for _, id := range chunk {
			values = append(values, id)
		}
		marks := strings.TrimSuffix(strings.Repeat("?,", len(chunk)), ",")
		if _, err := db.ExecContext(ctx, s.q(update+` WHERE id IN (`+marks+`)`), values...); err != nil {
			return err
		}
	}
	return nil
}

func (s *laneInboxStore) unclaimedUnread() ([]laneInboxItem, error) {
	ctx, done := s.opWithin(s.life, laneInboxStartupTimeout)
	defer done()
	rows, err := s.db.QueryContext(ctx, `SELECT `+laneInboxColumns+` FROM lane_inbox WHERE class='inbox' AND read_at=0 AND acked_at=0 AND superseded_at=0 AND (escalation_batch='' OR escalation_batch IN (SELECT q.batch_id FROM lane_inbox_batch_quarantine q JOIN lane_inbox_batches b ON b.id=q.batch_id WHERE b.sent IN (0,2) AND q.reason<>'external scheduler owns lane digest'))`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var items []laneInboxItem
	for rows.Next() {
		i, err := scanLaneInbox(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}

const laneInboxColumns = `id,lane,kind,class,payload,created_at,read_at,acked_at,due_at,digest_at,digest_batch,escalation_batch,must_ack,hold_until,delivered_at,superseded_at,superseded_by`

type inboxScanner interface{ Scan(...any) error }

func scanLaneInbox(row inboxScanner) (laneInboxItem, error) {
	var i laneInboxItem
	var payload string
	err := row.Scan(&i.ID, &i.Lane, &i.Kind, &i.Class, &payload, &i.CreatedAt, &i.ReadAt, &i.AckedAt, &i.DueAt, &i.DigestAt, &i.DigestBatch, &i.EscalationBatch, &i.MustAck, &i.HoldUntil, &i.DeliveredAt, &i.SupersededAt, &i.SupersededBy)
	if err == nil {
		err = json.Unmarshal([]byte(payload), &i.Event)
	}
	return i, err
}

// put is first-writer-wins, including the class. A policy edit or source retry
// cannot turn a previously accepted inbox item into a prompt after restart.
// An interrupt is stored read — injection is its delivery — unless its
// declared type must be acked: then it stays unread until `inbox ack`.
func (s *laneInboxStore) put(key, lane, kind, class string, e hubJobEventPayload, now time.Time, deadline, window time.Duration, hold ...time.Duration) (laneInboxItem, error) {
	return s.putFrom("", key, lane, kind, class, e, now, deadline, window, hold...)
}

// putFrom is put recording which node or service relayed the event. sender is
// first-writer-wins with the row; it is empty for a row the hub itself wrote
// (replay, HTTP ingress, its own digests) and is never part of the item JSON.
func (s *laneInboxStore) putFrom(sender, key, lane, kind, class string, e hubJobEventPayload, now time.Time, deadline, window time.Duration, hold ...time.Duration) (laneInboxItem, error) {
	raw, err := json.Marshal(e)
	if err != nil {
		return laneInboxItem{}, err
	}
	due, digest, read := int64(0), int64(0), int64(0)
	mustAck := mustAckNotifyTypes[e.NotifyType]
	// must_ack is an INTEGER column on both backends; Postgres takes no bool.
	mustAckColumn := 0
	if mustAck {
		mustAckColumn = 1
	}
	if deadline > 0 {
		due = now.Add(deadline).UnixMilli()
	}
	if class == "interrupt" {
		if !mustAck {
			read = now.UnixMilli()
		}
		// A must-ack item is injected on its own and acked by the receiver; a
		// digest would fold it into a summary that is not must-ack. put holds
		// this for every caller, not only receiveInbox.
		if window > 0 && !mustAck {
			digest = now.Add(window).UnixMilli()
		}
	}
	holdUntil := int64(0)
	if len(hold) > 0 && hold[0] > 0 {
		holdUntil = now.Add(hold[0]).UnixMilli()
		due = 0
		digest = 0
	}
	ctx, done := s.op(s.life)
	defer done()
	s.mu.Lock()
	defer s.mu.Unlock()
	// Only an id the lookup route would accept is stored, so a producer id
	// Postgres text cannot hold never fails the insert.
	eventID := e.EventID
	if !validLaneEventID(eventID) {
		eventID = ""
	}
	// The stage a sender may soon ask about: an inbox-class row is delivered
	// through the lane's inbox, every other row is queued for the pane.
	stage := laneInboxStageQueued
	if class == "inbox" {
		stage = laneInboxStageInboxOnly
	}
	tx, err := s.beginTx(ctx)
	if err != nil {
		return laneInboxItem{}, err
	}
	defer tx.Rollback()
	if e.Cause != "" {
		if err := s.dialect.lockLaneCause(ctx, tx, lane, e.Cause); err != nil {
			return laneInboxItem{}, err
		}
	}
	// MySQL stores oversized keys as digests. A copied-back PostgreSQL
	// store may therefore contain the digest while older PostgreSQL rows
	// retain their original hex-encoded keys. See docs/hub-mysql.md.
	keys := s.dialect.storedKeys(key)
	if len(keys) > 1 {
		digest := keys[1]
		item, err := scanLaneInbox(tx.QueryRowContext(ctx, s.q(`SELECT `+laneInboxColumns+` FROM lane_inbox WHERE event_key=?`), digest))
		if err == nil {
			return item, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return laneInboxItem{}, err
		}
	}
	fresh, err := s.insertOnce(ctx, tx, s.dialect.laneInboxInsert(), "event_key", s.storedKey(key), lane, kind, class, string(raw), now.UnixMilli(), read, due, digest, mustAckColumn, holdUntil, sender, eventID, nullableCause(e.Cause), stage, now.UnixMilli())
	if err != nil {
		return laneInboxItem{}, err
	}
	item, err := scanLaneInbox(tx.QueryRowContext(ctx, s.q(`SELECT `+laneInboxColumns+` FROM lane_inbox WHERE event_key=?`), s.storedKey(key)))
	item.Fresh = fresh
	if err != nil {
		return item, err
	}
	var superseded int
	if item.Fresh && e.Cause != "" {
		if superseded, err = s.supersede(ctx, tx, item, item.ID, now); err != nil {
			return laneInboxItem{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return laneInboxItem{}, err
	}
	if superseded > 0 {
		// A superseded item leaves its batch's active count, which can retire
		// that batch; note it only after the commit the page can see.
		s.noteBatchesChanged()
	}
	if fresh {
		// A new row can carry a hold, a digest window or a deadline, and it
		// is a new unread item (or, through a supersede, ends one).
		s.noteWorkChanged()
		s.noteInboxChanged(lane)
	}
	if fresh && (class == "inbox" || mustAck) {
		close(s.notify)
		s.notify = make(chan struct{})
	}
	return item, err
}

// waitChan returns the channel closed by the next unread insert. A waiter
// must take it before re-checking unread state so an insert that lands between
// the check and the select still wakes it.
func (s *laneInboxStore) waitChan() chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.notify
}

// firstUnread returns the oldest still-unread item for one lane (an inbox item
// not yet read, or a must-ack item not yet acked), or nil when it has none.
func (s *laneInboxStore) firstUnread(parent context.Context, lane string) (*laneInboxItem, error) {
	ctx, done := s.op(parent)
	defer done()
	item, err := scanLaneInbox(s.db.QueryRowContext(ctx, s.q(`SELECT `+laneInboxColumns+` FROM lane_inbox WHERE lane=? AND `+laneInboxUnread+` ORDER BY id LIMIT 1`), lane))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &item, nil
}

// newestOrderAcked reports whether the newest order across lanes is
// acknowledged. For each lane it reads the 50 newest rows by id (descending)
// and takes the first one that is a lane.event whose notify type is not info
// and whose event id starts with neither stall: nor stall-info:. Among those
// per-lane newest orders it keeps the one with the greatest id; its
// acknowledgement answers true, even when the ack predates the row's delivery.
// No such row in any lane means no.
func (s *laneInboxStore) newestOrderAcked(lanes ...string) (bool, error) {
	found := false
	var newestID int64
	acked := false
	for _, lane := range lanes {
		if lane == "" {
			continue
		}
		item, ok, err := s.newestOrder(lane)
		if err != nil {
			return false, err
		}
		if !ok {
			continue
		}
		if !found || item.ID > newestID {
			found = true
			newestID = item.ID
			acked = item.AckedAt > 0
		}
	}
	return acked, nil
}

func (s *laneInboxStore) newestOrder(lane string) (laneInboxItem, bool, error) {
	ctx, done := s.op(s.life)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT `+laneInboxColumns+` FROM lane_inbox WHERE lane=? ORDER BY id DESC LIMIT 50`), lane)
	if err != nil {
		return laneInboxItem{}, false, err
	}
	defer rows.Close()
	for rows.Next() {
		item, err := scanLaneInbox(rows)
		if err != nil {
			return laneInboxItem{}, false, err
		}
		if item.Kind != "lane.event" || item.Event.NotifyType == "info" {
			continue
		}
		if strings.HasPrefix(item.Event.EventID, stallNoticeEventIDPrefix) || strings.HasPrefix(item.Event.EventID, "stall-info:") {
			continue
		}
		return item, true, nil
	}
	if err := rows.Err(); err != nil {
		return laneInboxItem{}, false, err
	}
	return laneInboxItem{}, false, nil
}

// list returns up to 500 items, newest first, each with SurfacedAt filled. It
// reads the items once and the surfaced summaries of their lanes once, however
// many items the page holds (hk 6080): a correlated subquery per item read
// lane_inbox_surfaces once per row. Both reads share one transaction, so they
// see one snapshot on SQLite.
func (s *laneInboxStore) list(lane string, unread bool) ([]laneInboxItem, error) {
	q := `SELECT ` + laneInboxColumns + ` FROM lane_inbox`
	var args []any
	if lane != "" {
		q += ` WHERE lane=?`
		args = append(args, lane)
		if unread {
			q += ` AND ` + laneInboxUnread
		}
	} else if unread {
		q += ` WHERE ` + laneInboxUnread
	}
	q += ` ORDER BY id DESC LIMIT 500`
	ctx, done := s.op(s.life)
	defer done()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	items, err := s.listItems(ctx, tx, q, args...)
	if err != nil {
		return nil, err
	}
	if err := s.fillSurfacedAt(ctx, tx, items); err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return items, nil
}

// listItems runs one item query and reads every row before it returns, so the
// connection is free for the next statement.
func (s *laneInboxStore) listItems(ctx context.Context, tx *sql.Tx, q string, args ...any) ([]laneInboxItem, error) {
	rows, err := tx.QueryContext(ctx, s.q(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := []laneInboxItem{}
	for rows.Next() {
		i, err := scanLaneInbox(rows)
		if err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	return items, rows.Err()
}

// surfacedRun is one lane's surfaced summaries in descending through_id order:
// through[k] is the k-th row's through_id and max[k] the largest delivered_at
// among rows 0..k.
type surfacedRun struct {
	through []int64
	max     []int64
}

// fillSurfacedAt sets each item's SurfacedAt to the largest delivered_at among
// its lane's surfaced summaries whose through_id is at least the item's id, or
// 0 when there is none. Rows with delivered_at=0 are not surfaced and are left
// out, which changes no maximum. The rows come from one read of the lanes on
// the page. Rows with through_id >= id form a prefix of a lane's descending
// order, so the running maximum at that prefix's end is the answer.
func (s *laneInboxStore) fillSurfacedAt(ctx context.Context, tx *sql.Tx, items []laneInboxItem) error {
	if len(items) == 0 {
		return nil
	}
	var lanes []any
	marks := []string{}
	seen := map[string]bool{}
	for _, i := range items {
		if !seen[i.Lane] {
			seen[i.Lane] = true
			lanes = append(lanes, i.Lane)
			marks = append(marks, "?")
		}
	}
	runs, err := s.surfacedRuns(ctx, tx, strings.Join(marks, ","), lanes)
	if err != nil {
		return err
	}
	for k := range items {
		run := runs[items[k].Lane]
		// Rows with through_id < id are the suffix, so the prefix length n is
		// the first index whose through_id falls below the item's id.
		n := sort.Search(len(run.through), func(j int) bool { return run.through[j] < items[k].ID })
		if n > 0 {
			items[k].SurfacedAt = run.max[n-1]
		}
	}
	return nil
}

// surfacedRuns reads the surfaced summaries of the given lanes, one statement,
// and returns each lane's running maxima.
func (s *laneInboxStore) surfacedRuns(ctx context.Context, tx *sql.Tx, marks string, lanes []any) (map[string]surfacedRun, error) {
	rows, err := tx.QueryContext(ctx, s.q(`SELECT lane,through_id,delivered_at FROM lane_inbox_surfaces WHERE lane IN (`+marks+`) AND delivered_at>0 ORDER BY lane,through_id DESC`), lanes...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	runs := map[string]surfacedRun{}
	for rows.Next() {
		var lane string
		var through, delivered int64
		if err := rows.Scan(&lane, &through, &delivered); err != nil {
			return nil, err
		}
		run := runs[lane]
		m := delivered
		if n := len(run.max); n > 0 && run.max[n-1] > m {
			m = run.max[n-1]
		}
		run.through = append(run.through, through)
		run.max = append(run.max, m)
		runs[lane] = run
	}
	return runs, rows.Err()
}

// laneInboxAckState is what the ack-state lookup may say about an event: the
// lane it targets, the delivery stage its latest row change reached, and
// whether, and when, its inbox row was acked or superseded. It carries no
// kind or body.
type laneInboxAckState struct {
	EventID string `json:"event_id"`
	Lane    string `json:"lane,omitempty"`
	Stage   string `json:"stage"`
	Reason  string `json:"reason,omitempty"`
	Machine string `json:"machine,omitempty"`
	Pane    string `json:"pane,omitempty"`
	At      string `json:"at,omitempty"`
	Acked   bool   `json:"acked"`
	AckedAt string `json:"acked_at,omitempty"`
	// Obligation is the state of the delivery obligation on the row the
	// delivery fields name; fault is what the agent told it, settle the
	// reason it closed with.
	Obligation string `json:"obligation,omitempty"`
	Fault      string `json:"fault,omitempty"`
	Settle     string `json:"settle,omitempty"`
}

// laneInboxAckRow is one visible row behind an event id, before the answer is
// aggregated across the lanes the same event reached.
type laneInboxAckRow struct {
	key                                string
	lane, stage, reason, machine, pane string
	deliveryAt, deliveredAt            int64
	ackedAt, supersededAt              int64
}

// ackStates answers for each event id the rows the caller may see: every row
// when sender is "", otherwise only rows that sender relayed. An id with
// several visible rows (the same event relayed to several lanes) is acked
// once all are acked or superseded, at the latest resolution time, and its
// delivery is the row whose stage last changed. An id with no visible row is
// absent from the result, so a hidden row and a missing one look the same.
func (s *laneInboxStore) ackStates(eventIDs []string, sender string) (map[string]laneInboxAckState, error) {
	args := make([]any, 0, len(eventIDs)+1)
	marks := make([]string, len(eventIDs))
	for i, id := range eventIDs {
		marks[i] = "?"
		args = append(args, id)
	}
	q := `SELECT event_key,event_id,lane,delivery_stage,delivery_reason,delivery_machine,delivery_pane,delivery_at,delivered_at,acked_at,superseded_at FROM lane_inbox WHERE event_id IN (` + strings.Join(marks, ",") + `)`
	if sender != "" {
		q += ` AND sender=?`
		args = append(args, sender)
	}
	q += ` ORDER BY event_id,id`
	ctx, done := s.op(s.life)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type aggregate struct {
		state   laneInboxAckState
		key     string
		total   int64
		settled int64
		latest  int64
		at      int64
		rank    int
		have    bool
	}
	aggregates := map[string]*aggregate{}
	for rows.Next() {
		var eventID string
		var row laneInboxAckRow
		if err := rows.Scan(&row.key, &eventID, &row.lane, &row.stage, &row.reason, &row.machine, &row.pane, &row.deliveryAt, &row.deliveredAt, &row.ackedAt, &row.supersededAt); err != nil {
			return nil, err
		}
		agg := aggregates[eventID]
		if agg == nil {
			agg = &aggregate{}
			aggregates[eventID] = agg
		}
		agg.total++
		settledAt := row.ackedAt
		if row.supersededAt > settledAt {
			settledAt = row.supersededAt
		}
		if settledAt > 0 {
			agg.settled++
			if settledAt > agg.latest {
				agg.latest = settledAt
			}
		}
		stage := laneInboxStageFor(row.stage, row.deliveredAt)
		at := row.deliveryAt
		if at == 0 {
			at = row.deliveredAt
		}
		rank := laneInboxStageRank(stage)
		if !agg.have || at > agg.at || (at == agg.at && rank > agg.rank) {
			agg.have, agg.at, agg.rank = true, at, rank
			agg.key = row.key
			agg.state.Lane, agg.state.Stage, agg.state.Reason = row.lane, stage, row.reason
			agg.state.Machine, agg.state.Pane = row.machine, row.pane
			agg.state.At = ""
			if at > 0 {
				agg.state.At = time.UnixMilli(at).UTC().Format(time.RFC3339)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	keys := make([]string, 0, len(aggregates))
	for _, agg := range aggregates {
		keys = append(keys, agg.key)
	}
	surfaces, err := s.obligationSurfaces(ctx, keys)
	if err != nil {
		return nil, err
	}
	states := map[string]laneInboxAckState{}
	for id, agg := range aggregates {
		state := agg.state
		state.EventID = id
		state.Acked = agg.settled == agg.total
		if state.Acked {
			state.AckedAt = time.UnixMilli(agg.latest).UTC().Format(time.RFC3339)
		}
		if o, ok := surfaces[agg.key]; ok {
			state.Obligation, state.Fault, state.Settle = o.state, o.fault, o.settleReason
		}
		states[id] = state
	}
	return states, nil
}

func (s *laneInboxStore) read(id int64, lane string, now time.Time) (laneInboxItem, error) {
	ctx, done := s.op(s.life)
	defer done()
	updateQ := `UPDATE lane_inbox SET read_at=CASE WHEN read_at=0 THEN ? ELSE read_at END WHERE id=?`
	selectQ := `SELECT ` + laneInboxColumns + ` FROM lane_inbox WHERE id=?`
	args := []any{id}
	if lane != "" {
		updateQ += ` AND lane=?`
		selectQ += ` AND lane=?`
		args = append(args, lane)
	}
	updateArgs := append([]any{now.UnixMilli()}, args...)
	updated, err := s.db.ExecContext(ctx, s.q(updateQ), updateArgs...)
	if err != nil {
		return laneInboxItem{}, err
	}
	item, scanErr := scanLaneInbox(s.db.QueryRowContext(ctx, s.q(selectQ), args...))
	if n, _ := s.dialect.rowsMatched(updated); n > 0 {
		s.noteBatchesChanged()
		s.noteWorkChanged()
		// The row's lane is the caller's, or the row's own; a row that cannot
		// be read back leaves the lane unknown.
		changed := lane
		if changed == "" && scanErr == nil {
			changed = item.Lane
		}
		s.noteInboxChanged(changed)
	}
	return item, scanErr
}

// itemLane is the lane that owns item id; sql.ErrNoRows when there is none.
func (s *laneInboxStore) itemLane(id int64) (string, error) {
	ctx, done := s.op(s.life)
	defer done()
	var lane string
	err := s.db.QueryRowContext(ctx, s.q(`SELECT lane FROM lane_inbox WHERE id=?`), id).Scan(&lane)
	return lane, err
}

func (s *laneInboxStore) ack(id int64, lane string, all bool, now time.Time) (int64, error) {
	ctx, done := s.op(s.life)
	defer done()
	q := `UPDATE lane_inbox SET acked_at=?,read_at=CASE WHEN read_at=0 THEN ? ELSE read_at END WHERE acked_at=0 AND superseded_at=0`
	args := []any{now.UnixMilli(), now.UnixMilli()}
	if all {
		if lane != "" {
			q += ` AND lane=?`
			args = append(args, lane)
		}
	} else {
		q += ` AND id=?`
		args = append(args, id)
		if lane != "" {
			q += ` AND lane=?`
			args = append(args, lane)
		}
	}
	result, err := s.db.ExecContext(ctx, s.q(q), args...)
	if err != nil {
		return 0, err
	}
	acked, err := s.dialect.rowsMatched(result)
	if err != nil {
		return 0, err
	}
	if acked > 0 {
		s.noteBatchesChanged()
		s.noteWorkChanged()
		// Without a lane the ack reached an unknown one (all lanes, or an
		// item named by id alone).
		s.noteInboxChanged(lane)
	}
	return acked, nil
}

// laneNames lists the lanes with stored items so a policy sweep can cover a
// lane the policy's lanes: block never names (a globbed class, for example).
func (s *laneInboxStore) laneNames() ([]string, error) {
	ctx, done := s.op(s.life)
	defer done()
	rows, err := s.db.QueryContext(ctx, s.q(`SELECT DISTINCT lane FROM lane_inbox ORDER BY lane`))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var lanes []string
	for rows.Next() {
		var lane string
		if err := rows.Scan(&lane); err != nil {
			return nil, err
		}
		lanes = append(lanes, lane)
	}
	return lanes, rows.Err()
}

func (s *laneInboxStore) counts(lane string) (map[string]int, error) {
	ctx, done := s.op(s.life)
	defer done()
	q := `SELECT lane,count(*) FROM lane_inbox WHERE ` + laneInboxUnread
	var args []any
	if lane != "" {
		q += ` AND lane=?`
		args = append(args, lane)
	}
	q += ` GROUP BY lane`
	rows, err := s.db.QueryContext(ctx, s.q(q), args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[string]int{}
	if lane != "" {
		counts[lane] = 0
	}
	for rows.Next() {
		var l string
		var n int
		if err := rows.Scan(&l, &n); err != nil {
			return nil, err
		}
		counts[l] = n
	}
	return counts, rows.Err()
}

// makeBatches atomically saves a stable outgoing digest and claims its source
// items. A crash before sending leaves a pending batch; a crash after sending
// retries the same relay event ID. Escalations never claim an item twice.
func (s *laneInboxStore) makeBatches(now time.Time) error {
	_, err := s.makeBatchesDue(now)
	return err
}

// laneInboxDigestDueQuery is the digest half of makeBatchesDue's scan. Its
// predicate is what the partial index lane_inbox_digest_pending (hk 6081)
// covers.
const laneInboxDigestDueQuery = `SELECT ` + laneInboxColumns + ` FROM lane_inbox WHERE class='interrupt' AND acked_at=0 AND superseded_at=0 AND digest_at>0 AND digest_batch='' AND hold_until=0 AND delivery_stage<>'undeliverable' ORDER BY id`

// makeBatchesDue is makeBatches that also returns the earliest time (unix
// ms) a digest or escalation not yet claimed falls due, or 0 for none. A
// value at or before now means unclaimed work is left for the next pass.
func (s *laneInboxStore) makeBatchesDue(now time.Time) (int64, error) {
	ctx, done := s.op(s.life)
	defer done()
	s.mu.Lock()
	defer s.mu.Unlock()
	tx, err := s.beginTx(ctx)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	created := false
	var due int64
	for _, escalation := range []bool{false, true} {
		query := laneInboxDigestDueQuery
		args := []any{}
		if escalation {
			query = `SELECT ` + laneInboxColumns + ` FROM lane_inbox WHERE class='inbox' AND read_at=0 AND acked_at=0 AND superseded_at=0 AND due_at>0 AND due_at<=? AND escalation_batch='' AND delivery_stage<>'undeliverable' ORDER BY id`
			args = append(args, now.UnixMilli())
		}
		rows, err := tx.QueryContext(ctx, s.q(query), args...)
		if err != nil {
			return 0, err
		}
		groups := map[string][]laneInboxItem{}
		for rows.Next() {
			i, e := scanLaneInbox(rows)
			if e != nil {
				rows.Close()
				return 0, e
			}
			groups[i.Lane] = append(groups[i.Lane], i)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return 0, err
		}
		lanes := make([]string, 0, len(groups))
		for lane := range groups {
			lanes = append(lanes, lane)
		}
		sort.Strings(lanes)
		for _, lane := range lanes {
			items := groups[lane]
			if !escalation {
				if items[0].DigestAt > now.UnixMilli() {
					// The lane makes progress only when its first item's
					// window ends, whatever later items carry.
					due = earliestDue(due, items[0].DigestAt)
					continue
				}
				// A late flush must not widen the configured arrival window.
				cutoff := items[0].DigestAt
				end := 1
				for end < len(items) && items[end].CreatedAt <= cutoff {
					end++
				}
				// Items past the cutoff stay unclaimed; the first of them is
				// the lane's next progress.
				if end < len(items) {
					due = earliestDue(due, items[end].DigestAt)
				}
				items = items[:end]
			}
			id := quietDigestBatchPrefix + uuid.NewString()
			// The digest is one line — a count and the inbox pointer — so it
			// always satisfies the lane.event text contract (no control
			// bytes, far under the length cap) and never breaks receivers.
			// Full originals stay in the store, readable by `inbox list`.
			text := fmt.Sprintf("%d interrupt events | lane %s | panewire inbox list --lane %s --unread", len(items), lane, lane)
			column := "digest_batch"
			if escalation {
				text = fmt.Sprintf("%d unread inbox items | lane %s | panewire inbox list --lane %s --unread", len(items), lane, lane)
				column = "escalation_batch"
			}
			if _, err := tx.ExecContext(ctx, s.q(`INSERT INTO lane_inbox_batches(id,lane,text) VALUES(?,?,?)`), id, lane, text); err != nil {
				return 0, err
			}
			created = true
			ids := make([]int64, len(items))
			for n, i := range items {
				ids[n] = i.ID
			}
			if err := s.updateIDs(ctx, tx, `UPDATE lane_inbox SET `+column+`=?`, []any{id}, ids); err != nil {
				return 0, err
			}
		}
	}
	// Escalations are selected only once due, so the next one is a separate
	// read: the earliest deadline of an unread inbox item no batch claims.
	var next sql.NullInt64
	if err := tx.QueryRowContext(ctx, s.q(`SELECT min(due_at) FROM lane_inbox WHERE class='inbox' AND read_at=0 AND acked_at=0 AND superseded_at=0 AND due_at>? AND escalation_batch='' AND delivery_stage<>'undeliverable'`), now.UnixMilli()).Scan(&next); err != nil {
		return 0, err
	}
	if next.Valid {
		due = earliestDue(due, next.Int64)
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	if created {
		s.noteBatchesChanged()
	}
	return due, nil
}

// earliestDue is the smaller positive of two due times (unix ms); 0 is none.
func earliestDue(a, b int64) int64 {
	if a <= 0 || (b > 0 && b < a) {
		return b
	}
	return a
}

// laneInboxBatchPageLimit is how many pending batches one page read returns.
const laneInboxBatchPageLimit = 100

// laneInboxPendingBatchesQuery is the batch page without its order (SQLite's
// rowid or Postgres's seq) and LIMIT. Each count is the old OR over the two
// claim columns split into two disjoint sums: a correlated OR cannot use an
// index on either column, so every pending batch used to re-read the whole of
// lane_inbox (hk 4889). A row claimed through digest_batch counts in the first
// sum; one claimed through escalation_batch counts in the second unless
// digest_batch names the same batch, so a row carrying both names still counts
// once, as the OR did. The active rule is unchanged: an escalation claim is
// active only while the item is unread; a digest claim needs no read check.
// Both claim columns' indexes are partial on a non-empty value (migration
// 0020, and the SQLite schema), so the statements repeat that predicate for
// the planner.
const laneInboxPendingBatchesQuery = `SELECT id,lane,text,
 (SELECT count(*) FROM lane_inbox i WHERE i.digest_batch<>'' AND i.digest_batch=b.id)
 +(SELECT count(*) FROM lane_inbox i WHERE i.escalation_batch<>'' AND i.escalation_batch=b.id AND i.digest_batch<>b.id),
 (SELECT count(*) FROM lane_inbox i WHERE i.digest_batch<>'' AND i.digest_batch=b.id AND i.acked_at=0 AND i.superseded_at=0 AND i.delivery_stage<>'undeliverable' AND (i.escalation_batch<>b.id OR i.read_at=0))
 +(SELECT count(*) FROM lane_inbox i WHERE i.escalation_batch<>'' AND i.escalation_batch=b.id AND i.digest_batch<>b.id AND i.acked_at=0 AND i.superseded_at=0 AND i.read_at=0 AND i.delivery_stage<>'undeliverable')
 FROM lane_inbox_batches b WHERE sent=0 AND NOT EXISTS (SELECT 1 FROM lane_inbox_batch_quarantine q WHERE q.batch_id=b.id) ORDER BY `

func (s *laneInboxStore) pendingBatches() ([]laneInboxBatch, error) {
	return s.pendingBatchesForContext(s.life)
}

func (s *laneInboxStore) pendingBatchesForContext(parent context.Context) ([]laneInboxBatch, error) {
	ctx, done := s.op(parent)
	defer done()
	rows, err := s.db.QueryContext(ctx, laneInboxPendingBatchesQuery+s.dialect.batchOrder()+` LIMIT `+strconv.Itoa(laneInboxBatchPageLimit))
	if err != nil {
		return nil, err
	}
	batches := []laneInboxBatch{}
	var retired []string
	for rows.Next() {
		var b laneInboxBatch
		var total, active int
		if err := rows.Scan(&b.ID, &b.Lane, &b.Text, &total, &active); err != nil {
			rows.Close()
			return nil, err
		}
		if total > 0 && active == 0 {
			retired = append(retired, b.ID)
			continue
		}
		if total > active && !strings.HasPrefix(b.ID, "held-") {
			if strings.Contains(b.Text, " unread inbox items | ") {
				b.Text = fmt.Sprintf("%d unread inbox items | lane %s | panewire inbox list --lane %s --unread", active, b.Lane, b.Lane)
			} else {
				b.Text = fmt.Sprintf("%d interrupt events | lane %s | panewire inbox list --lane %s --unread", active, b.Lane, b.Lane)
			}
		}
		batches = append(batches, b)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	for _, id := range retired {
		if err := s.markBatchSent(id); err != nil {
			return nil, err
		}
	}
	return batches, nil
}
