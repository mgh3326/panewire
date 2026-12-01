package panewire

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"fmt"
	"io/fs"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

func TestHubStoreCopyTableInventory(t *testing.T) {
	want := copyFixtureTables(t)
	if len(want) != len(storeCopyTables) {
		t.Fatalf("portable table count %d, want %d", len(storeCopyTables), len(want))
	}
	for i, name := range want {
		if storeCopyTables[i].name != name {
			t.Fatalf("table %d is %q, want %q", i, storeCopyTables[i].name, name)
		}
	}
}

func TestHubStoreCopySchemaMismatch(t *testing.T) {
	if !storeCopySameColumns([]string{"id", "value"}, []string{"value", "id"}) {
		t.Fatal("column order should not matter")
	}
	if storeCopySameColumns([]string{"id", "value"}, []string{"id", "other"}) {
		t.Fatal("different columns accepted")
	}
	if storeCopySameColumns([]string{"id"}, []string{"id", "extra"}) {
		t.Fatal("extra source column accepted")
	}
}

func TestHubStoreCopyAcceptsOlderLaneInboxSchema(t *testing.T) {
	target := []string{
		"delivery_stage", "event_key", "id", "undeliverable_closed_at", "undeliverable_job_id",
		"undeliverable_no_relay", "undeliverable_notices_filed", "undeliverable_owner_lane",
		"undeliverable_reason", "undeliverable_relay_retired", "undeliverable_source_lane",
	}
	source := []string{"delivery_stage", "event_key", "id"}
	got := storeCopyColumnsFrom("lane_inbox", target, source)
	if !storeCopySameColumns(got, source) {
		t.Fatalf("columns for older lane_inbox source = %v, want %v", got, source)
	}
}

func TestHubStoreCopyOrderAndColumns(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err = db.Exec(`CREATE TABLE sample (id TEXT PRIMARY KEY, value TEXT); INSERT INTO sample VALUES ('b','two'),('a','one')`); err != nil {
		t.Fatal(err)
	}
	tx, err := db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	backend := &storeCopyDB{db: db, dialect: dialectSQLite, sqlite: true}
	got, err := storeCopyScan(t.Context(), tx, backend, backend, nil, storeCopyTable{"sample", "id"}, []string{"id", "value"}, false)
	if err != nil {
		t.Fatal(err)
	}
	// The encoding is length-delimited values, in primary-key order. This fixed
	// digest catches both a skipped column and an order-by removed from the scan.
	const expected = "591280cc4903beeae1aca3cbdbf66f2d97560bceae6d94588af49e915e2ef330"
	if fmt.Sprintf("%x", got.sum) != expected || got.count != 2 {
		t.Fatalf("ordered checksum %x (%d rows)", got.sum, got.count)
	}
}

func TestHubStoreCopyLaunchFaultEpisodeOrderKeepsGenerationNumeric(t *testing.T) {
	table, ok := storeCopyTableNamed("launch_fault_episodes")
	if !ok {
		t.Fatal("launch_fault_episodes is not a portable table")
	}
	if got, want := storeCopyOrderBy(dialectPostgres, table), `machine COLLATE "C",reason COLLATE "C",generation`; got != want {
		t.Fatalf("Postgres order by %q, want %q", got, want)
	}
	if got, want := storeCopyOrderBy(dialectMySQL, table), "BINARY machine,BINARY reason,generation"; got != want {
		t.Fatalf("MySQL order by %q, want %q", got, want)
	}
}

func TestHubStoreCopyRoundTrips(t *testing.T) {
	mysqlConfig, mysqlURL := hubMySQLTestDatabase(t)
	pgConfig, pgURL := hubPostgresTestSchema(t)
	_, mysqlTargetURL := hubMySQLTestDatabase(t)
	source, err := openLaneInboxStoreMySQLConfig(t.Context(), mysqlConfig)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = source.close() })
	recordSpawnBoundBackfill(t, source)
	names := copyFixtureTables(t)
	seedCopyFixture(t, source.db, names)
	// Prime the server's cached statistics before advancing the sequence.
	var cachedNext int64
	if err := source.db.QueryRow(`SELECT AUTO_INCREMENT FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='lane_inbox'`).Scan(&cachedNext); err != nil {
		t.Fatal(err)
	}
	if _, err := source.db.Exec(`ALTER TABLE lane_inbox AUTO_INCREMENT=100`); err != nil {
		t.Fatal(err)
	}
	if _, err := source.db.Exec(`INSERT INTO lane_inbox(event_key,lane,kind,class,payload,created_at) VALUES ('temporary','lane','lane.event','inbox','{}',1)`); err != nil {
		t.Fatal(err)
	}
	if _, err := source.db.Exec(`DELETE FROM lane_inbox WHERE event_key='temporary'`); err != nil {
		t.Fatal(err)
	}
	var report bytes.Buffer
	if err := copyHubStore(t.Context(), mysqlURL, pgURL, "", false, false, &report); err != nil {
		t.Fatalf("mysql to postgres: %v\n%s", err, report.String())
	}
	assertCopyReport(t, report.String(), names)
	firstReport := report.String()
	pgStore, err := openLaneInboxStorePostgresConfig(t.Context(), pgConfig.Copy())
	if err != nil {
		t.Fatal(err)
	}
	var nextID int64
	if err := pgStore.db.QueryRow(`SELECT nextval(pg_get_serial_sequence('lane_inbox','id'))`).Scan(&nextID); err != nil || nextID < 100 {
		t.Fatalf("postgres sequence: %d, %v", nextID, err)
	}
	longKey := "long" + strings.Repeat("x", mysqlEventKeyMax)
	again, err := pgStore.put(longKey, "lane", "lane.event", "inbox", quietEvent("replay", "test"), time.Now(), 0, 0)
	if err != nil || again.Fresh || again.ID != 2 {
		t.Fatalf("copied-back replay: id=%d fresh=%v err=%v", again.ID, again.Fresh, err)
	}
	assertCopiedObligations(t, pgStore)
	// The target's ledger is its own: its hub's start records the backfill
	// before it can be copied back.
	recordSpawnBoundBackfill(t, pgStore)
	_ = pgStore.close()
	report.Reset()
	if err := copyHubStore(t.Context(), pgURL, mysqlTargetURL, "", false, false, &report); err != nil {
		t.Fatalf("postgres to mysql: %v\n%s", err, report.String())
	}
	assertCopyReport(t, report.String(), names)
	assertCopyChecksumsEqual(t, firstReport, report.String(), names)
	report.Reset()
	if err := copyHubStore(t.Context(), pgURL, mysqlTargetURL, "", false, false, &report); err == nil || !strings.Contains(err.Error(), "non-empty") {
		t.Fatalf("non-empty target: %v", err)
	}
	// A changed column must fail verification and identify its table.
	targetConfig, err := hubMySQLConfig(mysqlTargetURL)
	if err != nil {
		t.Fatal(err)
	}
	target, err := openHubMySQL(t.Context(), targetConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	var mysqlNext int64
	if err := target.QueryRow(`SELECT AUTO_INCREMENT FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='lane_inbox'`).Scan(&mysqlNext); err != nil || mysqlNext <= nextID {
		t.Fatalf("mysql sequence: %d, %v", mysqlNext, err)
	}
	if _, err = target.Exec(`UPDATE lane_inbox SET payload='changed' WHERE id=1`); err != nil {
		t.Fatal(err)
	}
	report.Reset()
	if err = copyHubStore(t.Context(), pgURL, mysqlTargetURL, "", true, false, &report); err == nil || !strings.Contains(err.Error(), "lane_inbox") {
		t.Fatalf("altered target: %v", err)
	}
	report.Reset()
	if err = copyHubStore(t.Context(), pgURL, mysqlTargetURL, "hub_stop_nodes", true, false, &report); err != nil {
		t.Fatalf("verify copied stop checkpoint: %v\n%s", err, report.String())
	}
	if _, err = target.Exec(`UPDATE hub_stop_nodes SET last_seen = 0 WHERE machine_id = ''`); err != nil {
		t.Fatal(err)
	}
	report.Reset()
	if err = copyHubStore(t.Context(), pgURL, mysqlTargetURL, "hub_stop_nodes", true, false, &report); err == nil ||
		!strings.Contains(err.Error(), "hub_stop_nodes checksum or count mismatch") {
		t.Fatalf("verify altered stop checkpoint: %v\n%s", err, report.String())
	}
	// Build a SQLite fixture independently of the copier's table inventory.
	sqlitePath := filepath.Join(t.TempDir(), "source.sqlite")
	makeCopySQLiteFixture(t, source.db, sqlitePath, names)
	_, sqliteTargetURL := hubMySQLTestDatabase(t)
	report.Reset()
	if err = copyHubStore(t.Context(), "sqlite://"+sqlitePath, sqliteTargetURL, "", false, false, &report); err != nil {
		t.Fatalf("sqlite to mysql: %v\n%s", err, report.String())
	}
	assertCopyReport(t, report.String(), names)
	assertCopyChecksumsEqual(t, firstReport, report.String(), names)
	sqliteTargetConfig, err := hubMySQLConfig(sqliteTargetURL)
	if err != nil {
		t.Fatal(err)
	}
	sqliteTarget, err := openHubMySQL(t.Context(), sqliteTargetConfig)
	if err != nil {
		t.Fatal(err)
	}
	defer sqliteTarget.Close()
	if err := sqliteTarget.QueryRow(`SELECT AUTO_INCREMENT FROM information_schema.tables WHERE table_schema=DATABASE() AND table_name='lane_inbox'`).Scan(&mysqlNext); err != nil || mysqlNext <= 50 {
		t.Fatalf("sqlite floor: %d, %v", mysqlNext, err)
	}
}

// assertCopiedObligations checks the MySQL-to-Postgres copy of the delivery
// tables (hk 6384): the copied event keys still dedupe their events, and the
// next ids pass the copied ones. It leaves the copied rows as they were.
func assertCopiedObligations(t *testing.T, s *laneInboxStore) {
	t.Helper()
	for _, table := range []string{"delivery_obligations", "delivery_incidents"} {
		var next int64
		if err := s.db.QueryRow(`SELECT nextval(pg_get_serial_sequence('` + table + `','id'))`).Scan(&next); err != nil || next <= 2 {
			t.Fatalf("postgres %s sequence: %d, %v", table, next, err)
		}
	}
	for _, key := range []string{"key-one", "long" + strings.Repeat("x", mysqlEventKeyMax)} {
		if err := s.createObligation(t.Context(), newDeliveryObligation{key: key, relayID: 9, kind: "lane.event", lane: "lane"}, time.Now(), time.Now()); err != nil {
			t.Fatal(err)
		}
	}
	var rows int
	if err := s.db.QueryRow(`SELECT count(*) FROM delivery_obligations`).Scan(&rows); err != nil || rows != 2 {
		t.Fatalf("copied event keys did not dedupe: %d obligations, %v", rows, err)
	}
}

// copySingleRow is true for a table that holds one row by constraint.
func copySingleRow(name string) bool {
	return name == "supersede_fence" || name == "delivery_reconciler_state"
}

func copyFixtureTables(t *testing.T) []string {
	t.Helper()
	paths, err := fs.Glob(hubMySQLMigrations, "hub_mysql_migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	re := regexp.MustCompile(`(?i)CREATE TABLE ([a-z_]+)\s*\(`)
	var names []string
	for _, path := range paths {
		b, err := hubMySQLMigrations.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		m := re.FindSubmatch(b)
		if m != nil {
			names = append(names, string(m[1]))
		}
	}
	// The readiness migration uses CREATE TABLE IF NOT EXISTS, so its
	// checkpoint table is outside the unguarded CREATE TABLE matches above.
	return append(names, "hub_stop_nodes")
}
func assertCopyChecksumsEqual(t *testing.T, first, second string, names []string) {
	t.Helper()
	extract := func(report, name string) string {
		for _, line := range strings.Split(report, "\n") {
			fields := strings.Fields(line)
			if len(fields) > 2 && fields[0] == name {
				return fields[2]
			}
		}
		return ""
	}
	for _, name := range names {
		a, b := extract(first, name), extract(second, name)
		if a == "" || a != b {
			t.Errorf("%s checksum differs across directions: %q != %q", name, a, b)
		}
	}
}

func assertCopyReport(t *testing.T, report string, names []string) {
	t.Helper()
	for _, name := range names {
		count := "source=2 "
		if copySingleRow(name) {
			count = "source=1 "
		}
		if !strings.Contains(report, name+" "+count) {
			t.Errorf("missing seeded table %s in report:\n%s", name, report)
		}
	}
}
func seedCopyFixture(t *testing.T, db *sql.DB, names []string) {
	t.Helper()
	ctx := context.Background()
	for _, name := range names {
		rows, err := db.QueryContext(ctx, `SELECT COLUMN_NAME, DATA_TYPE, IS_NULLABLE FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name=? ORDER BY ORDINAL_POSITION`, name)
		if err != nil {
			t.Fatal(err)
		}
		var cols, types []string
		var emptyOK []bool
		for rows.Next() {
			var col, typ, nullable string
			if err := rows.Scan(&col, &typ, &nullable); err != nil {
				t.Fatal(err)
			}
			cols = append(cols, col)
			types = append(types, typ)
			// Second rows carry "" in every NOT NULL text column, the value
			// that a nil-for-empty copy turned into NULL (hk 5493).
			emptyOK = append(emptyOK, nullable == "NO" && (strings.Contains(typ, "char") || strings.HasSuffix(typ, "text")))
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if copySingleRow(name) {
			if _, err := db.ExecContext(ctx, "DELETE FROM "+name); err != nil {
				t.Fatal(err)
			}
		}
		count := 2
		if copySingleRow(name) {
			count = 1
		}
		for n := 1; n <= count; n++ {
			vals := make([]any, len(cols))
			for i, col := range cols {
				switch {
				case col == "must_ack":
					vals[i] = n % 2
				case col == "payload" && name == "lane_inbox":
					vals[i] = "{}"
				case col == "class":
					vals[i] = "inbox"
				case col == "phase":
					vals[i] = "pending"
				case col == "state" && name == "supersede_landings":
					vals[i] = "armed"
				case col == "event_key" && storeCopyHubKeyTables[name]:
					if n == 2 {
						vals[i] = dialectMySQL.storedKey("long" + strings.Repeat("x", mysqlEventKeyMax))
					} else {
						vals[i] = []byte("key-one")
					}
				case n == 1 && (col == "cause" && name == "lane_inbox" || col == "result_id" || col == "open_slot"):
					// The real SQL NULLs: the nullable columns.
					vals[i] = nil
				case emptyOK[i] && n == 2:
					vals[i] = ""
				case strings.Contains(types[i], "int"):
					vals[i] = n
				default:
					vals[i] = fmt.Sprintf("%s_%d", col, n)
				}
			}
			q := "INSERT INTO " + name + " (" + strings.Join(cols, ",") + ") VALUES (" + strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",") + ")"
			if _, err := db.ExecContext(ctx, q, vals...); err != nil {
				t.Fatalf("seed %s: %v", name, err)
			}
		}
	}
}
func makeCopySQLiteFixture(t *testing.T, mysql *sql.DB, path string, names []string) {
	t.Helper()
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range names {
		rows, err := mysql.Query("SELECT * FROM " + name)
		if err != nil {
			t.Fatal(err)
		}
		cols, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		createCols := append([]string(nil), cols...)
		if name == "lane_inbox_batches" {
			for i, c := range createCols {
				if c == "seq" {
					createCols = append(createCols[:i], createCols[i+1:]...)
					break
				}
			}
		}
		if _, err = db.Exec("CREATE TABLE " + name + " (" + strings.Join(createCols, ",") + ")"); err != nil {
			t.Fatal(err)
		}
		insertCols := append([]string(nil), cols...)
		if name == "lane_inbox_batches" {
			for i, c := range insertCols {
				if c == "seq" {
					insertCols[i] = "rowid"
				}
			}
		}
		q := "INSERT INTO " + name + " (" + strings.Join(insertCols, ",") + ") VALUES (" + strings.TrimSuffix(strings.Repeat("?,", len(cols)), ",") + ")"
		for rows.Next() {
			vals := make([]any, len(cols))
			ptr := make([]any, len(cols))
			for i := range vals {
				ptr[i] = &vals[i]
			}
			if err = rows.Scan(ptr...); err != nil {
				t.Fatal(err)
			}
			if _, err = db.Exec(q, vals...); err != nil {
				t.Fatalf("sqlite seed %s: %v", name, err)
			}
		}
		if err = rows.Err(); err != nil {
			t.Fatal(err)
		}
		rows.Close()
	}
	if _, err = db.Exec(`CREATE TABLE lane_inbox_id_floor (singleton INTEGER, floor INTEGER); INSERT INTO lane_inbox_id_floor VALUES (1, 50)`); err != nil {
		t.Fatal(err)
	}
	// The rows come from a migrated MySQL source, so its start-up backfills
	// have run (hk 6283, hk 6433); the copier refuses a SQLite source without
	// them.
	if _, err = db.Exec(`PRAGMA user_version=2`); err != nil {
		t.Fatal(err)
	}
}

func TestHubStoreCopySQLiteReadOnly(t *testing.T) {
	path := filepath.Join(t.TempDir(), "store.sqlite")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = db.Exec(`CREATE TABLE sample (id INTEGER)`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	source, err := openStoreCopyDB(t.Context(), "sqlite://"+path, true)
	if err != nil {
		t.Fatal(err)
	}
	defer source.db.Close()
	tx, err := source.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec(`INSERT INTO sample VALUES(1)`); err == nil {
		t.Fatal("source allowed a write")
	}
}

// TestHubStoreCopyEmptyStaysNonNULL covers the nil-for-empty loss that broke the
// MySQL-to-Postgres copy (hk 5493): an empty scanned value must stay a non-nil
// empty slice, and a real NULL must stay NULL. Restoring
// append([]byte(nil), b...) makes the empty case come back nil.
func TestHubStoreCopyEmptyStaysNonNULL(t *testing.T) {
	empty := storeCopyValue([]byte{})
	if b, ok := empty.([]byte); !ok || b == nil || len(b) != 0 {
		t.Fatalf("empty value copied to %#v, want a non-nil empty []byte", empty)
	}
	if storeCopyValue(nil) != nil {
		t.Fatal("a real NULL stopped being an untyped nil")
	}
	src := []byte("kept")
	copied := storeCopyValue(src).([]byte)
	src[0] = 'X'
	if string(copied) != "kept" {
		t.Fatal("copy shares its backing array with the scanned buffer")
	}
}

// TestHubStoreCopyChecksumSeparatesNULLFromEmpty checks that the row digest
// tells NULL, typed nil []byte and an empty value apart. A typed nil is what
// pgx writes as NULL, so it must not hash like an empty string.
func TestHubStoreCopyChecksumSeparatesNULLFromEmpty(t *testing.T) {
	table := storeCopyTable{"sample", "id"}
	cols := []string{"value"}
	target := &storeCopyDB{dialect: dialectSQLite, sqlite: true}
	sum := func(v any) string {
		h := sha256.New()
		storeCopyHashRow(h, []any{v}, table, cols, target)
		return fmt.Sprintf("%x", h.Sum(nil))
	}
	null, typedNil, empty := sum(nil), sum([]byte(nil)), sum([]byte{})
	if null != typedNil {
		t.Fatal("untyped NULL and typed nil []byte hash differently")
	}
	if null == empty {
		t.Fatal("NULL and an empty value hash the same")
	}
}

func TestHubStoreCopyCLIEnvironmentURLs(t *testing.T) {
	t.Setenv("PANEWIRE_COPY_TEST_SOURCE", "sqlite:///nonexistent/secret-source")
	t.Setenv("PANEWIRE_COPY_TEST_TARGET", "mysql://secret-user:secret-password@127.0.0.1:1/db")
	var out, stderr bytes.Buffer
	rc := runHubStoreCopyCLI([]string{"--from-env", "PANEWIRE_COPY_TEST_SOURCE", "--to-env", "PANEWIRE_COPY_TEST_TARGET"}, &out, &stderr)
	if rc == 0 || !strings.Contains(stderr.String(), "open source failed") || strings.Contains(stderr.String(), "secret") {
		t.Fatalf("rc=%d stderr=%q", rc, stderr.String())
	}
	stderr.Reset()
	rc = runHubStoreCopyCLI([]string{"--from", "sqlite:///x", "--from-env", "PANEWIRE_COPY_TEST_SOURCE", "--to-env", "PANEWIRE_COPY_TEST_TARGET"}, &out, &stderr)
	if rc != ExitConditionInvalid {
		t.Fatalf("conflicting source options: rc=%d", rc)
	}
}

func TestHubStoreCopyMySQLFreshStats(t *testing.T) {
	_, sourceURL := hubMySQLTestDatabase(t)
	source, err := openStoreCopyDB(t.Context(), sourceURL, true)
	if err != nil {
		t.Fatal(err)
	}
	defer source.db.Close()
	var expiry int64
	if err := source.db.QueryRowContext(t.Context(), `SELECT @@SESSION.information_schema_stats_expiry`).Scan(&expiry); err != nil || expiry != 0 {
		t.Fatalf("source statistics expiry=%d: %v", expiry, err)
	}
}
