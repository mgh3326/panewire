package panewire

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"flag"
	"fmt"
	"hash"
	"io"
	"net/url"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
)

// storeCopyTables is the portable hub state, in primary-key order. The
// migration ledger is target-specific and is rebuilt by target migrations.
type storeCopyTable struct{ name, key string }

var storeCopyTables = []storeCopyTable{
	{"lane_inbox", "id"}, {"lane_inbox_batches", "id"}, {"lane_inbox_batch_quarantine", "batch_id"},
	{"lane_inbox_surfaces", "delivery_key"}, {"spawn_operations", "request_id"},
	{"spawn_reservations", "job"}, {"spawn_notifications", "event_id"}, {"drain_wake_lanes", "lane"},
	{"spawn_placement_snapshots", "request_id,attempt"}, {"spawn_attempt_grants", "node_id"},
	{"quota_refresh_attempts", "machine,pool"}, {"consult_requests", "id"},
	{"spawn_attempt_start_by", "node_id"}, {"pool_actions", "id"}, {"account_credit_marks", "account_key"},
	{"supersede_fence", "singleton"}, {"supersede_landings", "request_id"},
	{"one_time_action_notices", "machine,kind,need"}, {"placement_record_outbox", "request_id,attempt"},
	{"spawn_notice_outbox", "event_id"}, {"spawn_queue", "request_id"},
	{"task_fail_notice_outbox", "request_id"}, {"owner_notice_decisions", "event_key"},
	{"supersede_lane_cause", "lock_key"}, {"delivery_obligations", "id"}, {"delivery_incidents", "id"},
	{"delivery_notice_slots", "design_lane,machine,fault"}, {"delivery_reconciler_state", "singleton"},
	{"relay_stale_notice_rows", "relay_id"}, {"relay_stale_notice_lanes", "worker_lane,first_ms"},
	{"launch_fault_episodes", "machine,reason,generation"}, {"launch_fault_episode_locks", "machine"},
	{"hub_stop_nodes", "machine_id"},
	{"hub_running_instance", "slot"}, {"hub_stop_checkpoints", "instance_id"}, {"hub_deploy_operations", "operation_id"},
	{"quota_settlements", "job,node,epoch"},
	{"artifact_rollouts", "artifact,head"}, {"artifact_lane_heads", "artifact,lane"},
}

// storeCopyHubKeyTables hold a hub key in event_key, which each backend stores
// in its own form (sqlDialect.storedKey), so a copy converts it. Other tables'
// event_key columns are plain text.
var storeCopyHubKeyTables = map[string]bool{"lane_inbox": true, "delivery_obligations": true}

// storeCopyNumericKeys names, for a table whose key columns include BIGINTs that
// the application (not a sequence) supplies, those columns. They order as numbers
// on every backend: Postgres rejects COLLATE on a bigint (SQLSTATE 42804).
var storeCopyNumericKeys = map[string][]string{
	"relay_stale_notice_rows":  {"relay_id"},
	"relay_stale_notice_lanes": {"first_ms"},
	"launch_fault_episodes":    {"generation"},
	"quota_settlements":        {"epoch"},
}

// storeCopyOlderSourceTables are tables an older source may lack: a store
// written before the table's release has no such table, so no rows to copy.
// The copier reads a missing one as empty. supersede_lane_cause is the MySQL
// lock-row table that old PostgreSQL and SQLite stores predate; the delivery
// tables came with hk 6384, quota_settlements with hk 9734.
// The artifact rollout tables came with hk 9735.
var storeCopyOlderSourceTables = map[string]bool{
	"supersede_lane_cause": true, "delivery_obligations": true, "delivery_incidents": true,
	"delivery_notice_slots": true, "delivery_reconciler_state": true, "relay_stale_notice_rows": true,
	"relay_stale_notice_lanes": true, "launch_fault_episodes": true, "launch_fault_episode_locks": true,
	"hub_stop_nodes": true, "hub_running_instance": true, "hub_stop_checkpoints": true, "hub_deploy_operations": true,
	"quota_settlements": true,
	"artifact_rollouts": true, "artifact_lane_heads": true,
}

// storeCopyOlderSourceColumns are columns a source's table may lack: a store
// written before them has no value to copy, and the target keeps the column's
// default. The notice columns came with hk 6821; job_via, the stale-replay
// notice's job source, came with hk 7098; the spawn queue columns came with hk
// 7125 and default to -1, not recorded; the park reason set's start came with
// hk 7319 and defaults to 0, no park.
var storeCopyOlderSourceColumns = map[string][]string{
	"lane_inbox":              {"undeliverable_job_id", "undeliverable_closed_at", "undeliverable_reason", "undeliverable_source_lane", "undeliverable_owner_lane", "undeliverable_no_relay", "undeliverable_notices_filed", "undeliverable_relay_retired"},
	"delivery_obligations":    {"notice_due_at", "told_at"},
	"relay_stale_notice_rows": {"job_via"},
	"spawn_operations":        {"open_dispatches", "queued_spawns", "park_reason_since_ms", "park_desk_notice_reason"},
}

// storeCopyColumnsFrom is the target's columns of table less the ones an older
// source lacks. Any other difference stays, and refuses the copy.
func storeCopyColumnsFrom(table string, target, source []string) []string {
	return slices.DeleteFunc(slices.Clone(target), func(column string) bool {
		return slices.Contains(storeCopyOlderSourceColumns[table], column) && !slices.Contains(source, column)
	})
}

// storeCopySequenceColumns names, for each table whose ids the database hands
// out, that column: it orders as a number, and the target's sequence must pass
// the copied and the source's high-water ids.
var storeCopySequenceColumns = map[string]string{
	"lane_inbox": "id", "lane_inbox_batches": "seq", "delivery_obligations": "id", "delivery_incidents": "id",
}

const storeCopyBatchSize = 256

type storeCopyDB struct {
	db      *sql.DB
	dialect sqlDialect
	sqlite  bool
}

func openStoreCopyDB(ctx context.Context, raw string, source bool) (*storeCopyDB, error) {
	if strings.HasPrefix(raw, "sqlite://") {
		if !source {
			return nil, errors.New("SQLite is supported only as a source")
		}
		u, err := url.Parse(raw)
		if err != nil || u.Host != "" || u.Path == "" || u.RawQuery != "" {
			return nil, errHubDatabaseURL
		}
		u.Scheme = "file"
		u.RawQuery = "mode=ro"
		db, err := sql.Open("sqlite", u.String())
		if err != nil {
			return nil, hubDatabaseError("open source", err)
		}
		db.SetMaxOpenConns(1)
		if err = db.PingContext(ctx); err != nil {
			db.Close()
			return nil, hubDatabaseError("open source", err)
		}
		return &storeCopyDB{db: db, dialect: dialectSQLite, sqlite: true}, nil
	}
	if strings.HasPrefix(strings.ToLower(raw), "mysql://") {
		cfg, err := hubMySQLConfig(raw)
		if err != nil {
			return nil, err
		}
		if source {
			// Disable cached information_schema statistics on every connection,
			// including reconnects, so sequence high-water marks are current.
			cfg.Params["information_schema_stats_expiry"] = "0"
		}
		db, err := openHubMySQL(ctx, cfg)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(1)
		return &storeCopyDB{db: db, dialect: dialectMySQL}, nil
	}
	cfg, err := pgx.ParseConfig(raw)
	if err != nil {
		return nil, errHubDatabaseURL
	}
	db, err := openHubPostgres(ctx, cfg)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	return &storeCopyDB{db: db, dialect: dialectPostgres}, nil
}

func runHubStoreCopyCLI(args []string, out, stderr io.Writer) int {
	fs := flag.NewFlagSet("hub store-copy", flag.ContinueOnError)
	fs.SetOutput(stderr)
	from := fs.String("from", "", "source URL")
	to := fs.String("to", "", "target URL")
	fromEnv := fs.String("from-env", "", "environment variable containing the source URL")
	toEnv := fs.String("to-env", "", "environment variable containing the target URL")
	tables := fs.String("tables", "", "comma-separated tables")
	verify := fs.Bool("verify-only", false, "compare without copying")
	replace := fs.Bool("replace", false, "replace target rows")
	if fs.Parse(args) != nil || fs.NArg() != 0 || (*verify && *replace) || (*from != "" && *fromEnv != "") || (*to != "" && *toEnv != "") {
		fmt.Fprintln(stderr, "store-copy: invalid arguments")
		return ExitConditionInvalid
	}
	if *fromEnv != "" {
		*from = os.Getenv(*fromEnv)
	}
	if *toEnv != "" {
		*to = os.Getenv(*toEnv)
	}
	if *from == "" || *to == "" {
		fmt.Fprintln(stderr, "store-copy: source and target URLs are required")
		return ExitConditionInvalid
	}
	if err := copyHubStore(context.Background(), *from, *to, *tables, *verify, *replace, out); err != nil {
		fmt.Fprintln(stderr, "store-copy:", err)
		return ExitInternal
	}
	return 0
}

func copyHubStore(ctx context.Context, from, to, selection string, verify, replace bool, out io.Writer) error {
	selected := make(map[string]bool)
	if selection != "" {
		for _, s := range strings.Split(selection, ",") {
			selected[strings.TrimSpace(s)] = true
		}
	}
	var tables []storeCopyTable
	for _, table := range storeCopyTables {
		if selection == "" || selected[table.name] {
			tables = append(tables, table)
			delete(selected, table.name)
		}
	}
	if len(selected) != 0 || len(tables) == 0 {
		return errors.New("unknown or empty table selection")
	}
	src, err := openStoreCopyDB(ctx, from, true)
	if err != nil {
		return err
	}
	defer src.db.Close()
	dst, err := openStoreCopyDB(ctx, to, false)
	if err != nil {
		return err
	}
	defer dst.db.Close()
	if src.dialect == dialectPostgres && dst.dialect == dialectPostgres || src.dialect == dialectMySQL && dst.dialect == dialectMySQL {
		return errors.New("source and target must use different backends")
	}
	// Before the target is migrated or written: a refusal leaves it untouched.
	backfilled, err := storeCopySourceBackfilled(ctx, src)
	if err != nil {
		return err
	}
	if !backfilled {
		return errStoreCopySourceNotBackfilled
	}
	backfilled, err = storeCopySourceSpawnBoundBackfilled(ctx, src)
	if err != nil {
		return err
	}
	if !backfilled {
		return errStoreCopySourceSpawnBoundNotBackfilled
	}
	earlierCopiesMarked, err := storeCopySourceEarlierCopiesMarked(ctx, src)
	if err != nil {
		return err
	}
	var fenceExists bool
	if dst.dialect == dialectPostgres {
		err = dst.db.QueryRowContext(ctx, `SELECT to_regclass('supersede_fence') IS NOT NULL`).Scan(&fenceExists)
	} else {
		err = dst.db.QueryRowContext(ctx, `SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='supersede_fence'`).Scan(&fenceExists)
	}
	if err != nil {
		return hubDatabaseError("inspect target schema", err)
	}
	if dst.dialect == dialectPostgres {
		_, err = migrateHubPostgres(ctx, dst.db)
	} else {
		_, err = migrateHubMySQL(ctx, dst.db)
	}
	if err != nil {
		return hubDatabaseError("migrate target", err)
	}
	source, err := src.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return hubDatabaseError("begin source snapshot", err)
	}
	defer source.Rollback()
	target, err := dst.db.BeginTx(ctx, nil)
	if err != nil {
		return hubDatabaseError("begin target", err)
	}
	defer target.Rollback()
	// Check every selected table before touching any of them.
	if !verify {
		for _, table := range tables {
			var count int64
			if err = target.QueryRowContext(ctx, "SELECT COUNT(*) FROM "+table.name).Scan(&count); err != nil {
				return hubDatabaseError("inspect "+table.name, err)
			}
			// Both schema migrations seed the initial fence. It is initialization, not
			// an existing hub's state, only when it still has its initial value.
			if table.name == "supersede_fence" && count == 1 && !fenceExists {
				var generation int64
				if err = target.QueryRowContext(ctx, "SELECT generation FROM supersede_fence WHERE singleton=1").Scan(&generation); err != nil {
					return hubDatabaseError("inspect fence", err)
				}
				if generation == 1 {
					count = 0
				}
			}
			if count != 0 && !replace {
				return fmt.Errorf("target table %s is non-empty (use --replace)", table.name)
			}
		}
	}
	for _, table := range tables {
		columns, err := storeCopyColumns(ctx, target, table.name)
		if err != nil {
			return hubDatabaseError("columns "+table.name, err)
		}
		// Physical column order differs across migrations and dialects.
		// Canonical rows always encode columns in the same name order.
		sort.Strings(columns)
		sourceColumns, err := storeCopySourceColumns(ctx, source, src, table)
		if err != nil {
			return hubDatabaseError("source columns "+table.name, err)
		}
		if sourceColumns != nil {
			columns = storeCopyColumnsFrom(table.name, columns, sourceColumns)
			if !storeCopySameColumns(columns, sourceColumns) {
				return fmt.Errorf("%s: source and target columns differ", table.name)
			}
		}
		if !verify {
			if _, err = target.ExecContext(ctx, "DELETE FROM "+table.name); err != nil {
				return hubDatabaseError("clear "+table.name, err)
			}
		}
		sourceResult, err := storeCopyScan(ctx, source, src, dst, target, table, columns, !verify)
		if err != nil {
			return fmt.Errorf("%s: %w", table.name, err)
		}
		targetResult, err := storeCopyScan(ctx, target, dst, dst, nil, table, columns, false)
		if err != nil {
			return fmt.Errorf("%s: %w", table.name, err)
		}
		fmt.Fprintf(out, "%s source=%d sha256=%x target=%d sha256=%x oversized_keys=%d\n", table.name, sourceResult.count, sourceResult.sum, targetResult.count, targetResult.sum, sourceResult.oversized)
		if sourceResult.count != targetResult.count || sourceResult.sum != targetResult.sum {
			return fmt.Errorf("%s checksum or count mismatch", table.name)
		}
	}
	if verify {
		return nil
	}
	// Copied obligations bring the source's record of that marking (hk 6820).
	if slices.ContainsFunc(tables, func(table storeCopyTable) bool { return table.name == "delivery_obligations" }) {
		if err = copyEarlierObligationCopiesRecord(ctx, target, earlierCopiesMarked); err != nil {
			return hubDatabaseError("copy the obligation marking record", err)
		}
	}
	highWater, err := storeCopyHighWater(ctx, source, src, tables)
	if err != nil {
		return err
	}
	if err = target.Commit(); err != nil {
		return hubDatabaseError("commit target", err)
	}
	return resetStoreCopySequences(ctx, dst, tables, highWater)
}

func storeCopyColumns(ctx context.Context, tx *sql.Tx, table string) ([]string, error) {
	rows, err := tx.QueryContext(ctx, "SELECT * FROM "+table+" WHERE 1=0")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return rows.Columns()
}

// storeCopySourceHasTable reports whether the source holds table.
func storeCopySourceHasTable(ctx context.Context, tx *sql.Tx, source *storeCopyDB, table string) (bool, error) {
	var exists bool
	var err error
	switch {
	case source.sqlite:
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) > 0 FROM sqlite_master WHERE type='table' AND name=?`, table).Scan(&exists)
	case source.dialect == dialectPostgres:
		err = tx.QueryRowContext(ctx, `SELECT to_regclass($1) IS NOT NULL`, table).Scan(&exists)
	default:
		err = tx.QueryRowContext(ctx, `SELECT COUNT(*) > 0 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?`, table).Scan(&exists)
	}
	return exists, err
}

// Older stores predate some tables (storeCopyOlderSourceTables). A table's
// absence means there are no rows to copy, not an incomplete schema.
func storeCopySourceColumns(ctx context.Context, tx *sql.Tx, source *storeCopyDB, table storeCopyTable) ([]string, error) {
	if storeCopyOlderSourceTables[table.name] {
		exists, err := storeCopySourceHasTable(ctx, tx, source, table.name)
		if err != nil || !exists {
			return nil, err
		}
	}
	cols, err := storeCopyColumns(ctx, tx, table.name)
	if err == nil && source.sqlite && table.name == "lane_inbox_batches" {
		cols = append(cols, "seq")
	}
	return cols, err
}
func storeCopySameColumns(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]bool, len(a))
	for _, c := range a {
		set[c] = true
	}
	for _, c := range b {
		if !set[c] {
			return false
		}
		delete(set, c)
	}
	return len(set) == 0
}

type storeCopyResult struct {
	count, oversized int64
	sum              [32]byte
}

// storeCopyOrderBy is the key order a source is read in: text keys collate as
// the byte order the digest uses (C on Postgres, BINARY on MySQL). A numeric key
// is ordered as itself, since Postgres refuses COLLATE on a bigint (SQLSTATE
// 42804).
func storeCopyOrderBy(dialect sqlDialect, table storeCopyTable) string {
	parts := strings.Split(table.key, ",")
	for i, p := range parts {
		numeric := p == "attempt" || p == "singleton" || storeCopySequenceColumns[table.name] == p || slices.Contains(storeCopyNumericKeys[table.name], p)
		if !numeric && dialect == dialectPostgres {
			parts[i] = p + ` COLLATE "C"`
		} else if !numeric && dialect == dialectMySQL {
			parts[i] = "BINARY " + p
		}
	}
	return strings.Join(parts, ",")
}

func storeCopyScan(ctx context.Context, tx *sql.Tx, source, target *storeCopyDB, writer *sql.Tx, table storeCopyTable, cols []string, copyRows bool) (storeCopyResult, error) {
	var result storeCopyResult
	h := sha256.New()
	if storeCopyOlderSourceTables[table.name] {
		exists, err := storeCopySourceHasTable(ctx, tx, source, table.name)
		if err != nil {
			return result, hubDatabaseError("inspect "+table.name, err)
		}
		if !exists {
			copy(result.sum[:], h.Sum(nil))
			return result, nil
		}
	}
	queryCols := append([]string(nil), cols...)
	if source.sqlite && table.name == "lane_inbox_batches" {
		for i, c := range queryCols {
			if c == "seq" {
				queryCols[i] = "rowid"
			}
		}
	}
	order := storeCopyOrderBy(source.dialect, table)
	query := "SELECT " + strings.Join(queryCols, ",") + " FROM " + table.name + " ORDER BY " + order + " LIMIT ? OFFSET ?"
	insert := "INSERT INTO " + table.name + " (" + strings.Join(cols, ",") + ") "
	if target.dialect == dialectPostgres && table.name == "lane_inbox_batches" {
		insert += "OVERRIDING SYSTEM VALUE "
	}
	insert += "VALUES (" + strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",") + ")"
	for offset := 0; ; offset += storeCopyBatchSize {
		rows, err := tx.QueryContext(ctx, source.dialect.rebind(query), storeCopyBatchSize, offset)
		if err != nil {
			return result, hubDatabaseError("read", err)
		}
		batch := make([][]any, 0, storeCopyBatchSize)
		for rows.Next() {
			vals := make([]any, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			if err := rows.Scan(ptr...); err != nil {
				rows.Close()
				return result, hubDatabaseError("scan", err)
			}
			for i, v := range vals {
				vals[i] = storeCopyValue(v)
			}
			batch = append(batch, vals)
		}
		err = rows.Err()
		rows.Close()
		if err != nil {
			return result, hubDatabaseError("read", err)
		}
		for _, vals := range batch {
			for i, col := range cols {
				if storeCopyHubKeyTables[table.name] && col == "event_key" {
					raw := storeCopyBytes(vals[i])
					if source.dialect == dialectPostgres {
						raw, err = hex.DecodeString(string(raw))
						if err != nil {
							return result, errors.New("invalid PostgreSQL event key")
						}
					}
					if len(raw) > mysqlEventKeyMax {
						raw = dialectMySQL.storedKey(string(raw)).([]byte)
					}
					if strings.HasPrefix(string(raw), mysqlHashedKeyPrefix) {
						result.oversized++
					}
					if target.dialect == dialectPostgres {
						vals[i] = hex.EncodeToString(raw)
					} else {
						vals[i] = raw
					}
				}
			}
			storeCopyHashRow(h, vals, table, cols, target)
			if copyRows {
				if _, err := writer.ExecContext(ctx, target.dialect.rebind(insert), vals...); err != nil {
					return result, hubDatabaseError("insert", err)
				}
			}
			result.count++
		}
		if len(batch) < storeCopyBatchSize {
			break
		}
	}
	copy(result.sum[:], h.Sum(nil))
	return result, nil
}

// storeCopyValue returns a private copy of a scanned []byte. An empty value
// stays a non-nil empty slice: append([]byte(nil), b...) turns it into nil,
// and pgx writes a nil []byte as SQL NULL, which breaks NOT NULL columns. A
// real SQL NULL scans as an untyped nil and passes through unchanged.
func storeCopyValue(v any) any {
	b, ok := v.([]byte)
	if !ok {
		return v
	}
	c := make([]byte, len(b))
	copy(c, b)
	return c
}

func storeCopyBytes(v any) []byte {
	switch v := v.(type) {
	case []byte:
		return v
	case string:
		return []byte(v)
	default:
		return []byte(fmt.Sprint(v))
	}
}
func storeCopyHashRow(h hash.Hash, vals []any, table storeCopyTable, cols []string, dialect *storeCopyDB) {
	for i, v := range vals {
		// A nil []byte is a NULL to pgx, so it hashes as NULL, not as an empty value.
		if b, ok := v.([]byte); v == nil || ok && b == nil {
			h.Write([]byte{0})
			continue
		}
		h.Write([]byte{1})
		b := storeCopyBytes(v)
		if storeCopyHubKeyTables[table.name] && cols[i] == "event_key" && dialect.dialect == dialectPostgres {
			b, _ = hex.DecodeString(string(b))
		}
		var size [8]byte
		binary.BigEndian.PutUint64(size[:], uint64(len(b)))
		h.Write(size[:])
		h.Write(b)
	}
}
func storeCopyHighWater(ctx context.Context, tx *sql.Tx, source *storeCopyDB, tables []storeCopyTable) (map[string]int64, error) {
	result := make(map[string]int64)
	for _, t := range tables {
		col, sequenced := storeCopySequenceColumns[t.name]
		if !sequenced {
			continue
		}
		if storeCopyOlderSourceTables[t.name] {
			exists, err := storeCopySourceHasTable(ctx, tx, source, t.name)
			if err != nil {
				return nil, hubDatabaseError("inspect "+t.name, err)
			}
			if !exists {
				continue
			}
		}
		var n sql.NullInt64
		var err error
		switch {
		case source.sqlite && t.name == "lane_inbox":
			err = tx.QueryRowContext(ctx, `SELECT floor FROM lane_inbox_id_floor WHERE singleton=1`).Scan(&n)
		case source.sqlite:
			// Only lane_inbox keeps an id floor: the target passes the copied ids.
			continue
		case source.dialect == dialectPostgres:
			err = tx.QueryRowContext(ctx, `SELECT pg_sequence_last_value(pg_get_serial_sequence($1,$2)::regclass)`, t.name, col).Scan(&n)
		default:
			err = tx.QueryRowContext(ctx, `SELECT AUTO_INCREMENT-1 FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name=?`, t.name).Scan(&n)
		}
		if err != nil {
			return nil, hubDatabaseError("read sequence "+t.name, err)
		}
		if n.Valid {
			result[t.name] = n.Int64
		}
	}
	return result, nil
}

func resetStoreCopySequences(ctx context.Context, dst *storeCopyDB, tables []storeCopyTable, highWater map[string]int64) error {
	for _, t := range tables {
		col, sequenced := storeCopySequenceColumns[t.name]
		if !sequenced {
			continue
		}
		if dst.dialect == dialectPostgres {
			q := "SELECT setval(pg_get_serial_sequence('" + t.name + "','" + col + "'), GREATEST(COALESCE(MAX(" + col + "),0)," + strconv.FormatInt(highWater[t.name], 10) + ",1), GREATEST(COALESCE(MAX(" + col + "),0)," + strconv.FormatInt(highWater[t.name], 10) + ")>0) FROM " + t.name
			if _, err := dst.db.ExecContext(ctx, q); err != nil {
				return hubDatabaseError("reset "+t.name, err)
			}
		} else {
			var next int64
			if err := dst.db.QueryRowContext(ctx, "SELECT COALESCE(MAX("+col+"),0)+1 FROM "+t.name).Scan(&next); err != nil {
				return hubDatabaseError("reset "+t.name, err)
			}
			if next <= highWater[t.name] {
				next = highWater[t.name] + 1
			}
			if _, err := dst.db.ExecContext(ctx, "ALTER TABLE "+t.name+" AUTO_INCREMENT="+strconv.FormatInt(next, 10)); err != nil {
				return hubDatabaseError("reset "+t.name, err)
			}
		}
	}
	return nil
}
