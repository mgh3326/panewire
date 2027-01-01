package panewire

import (
	"database/sql"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// hubSchemaIntendedDifference is one table.column name that only one of the
// two hub schemas holds, on purpose. onlyIn is the side that holds it, and
// reason says why in words.
type hubSchemaIntendedDifference struct {
	name   string
	onlyIn string
	reason string
}

// hubSchemaIntendedDifferences is the one list of intended differences
// between the SQLite schema and the MySQL migrations. A row whose difference
// no longer holds fails TestHubSchemaNamesMySQLMatchSQLite, so the list
// cannot rot. Names owned by the tools, the MySQL migration ledger and SQLite's
// own tables, are left out by exact name in the query, not listed here.
var hubSchemaIntendedDifferences = []hubSchemaIntendedDifference{
	{name: "lane_inbox_batches.seq", onlyIn: "MySQL", reason: "MySQL sends digest batches in AUTO_INCREMENT seq order; SQLite sends them in rowid order (dialect batchOrder)"},
	{name: "lane_inbox_id_floor.floor", onlyIn: "SQLite", reason: "SQLite keeps the highest pruned id in a floor row, so a pruned id is never reused; MySQL's AUTO_INCREMENT id does that without a table"},
	{name: "lane_inbox_id_floor.singleton", onlyIn: "SQLite", reason: "the singleton row of the SQLite id floor (see lane_inbox_id_floor.floor)"},
	{name: "lane_inbox_event_id_backfill.singleton", onlyIn: "SQLite", reason: "the marker of SQLite's one-time event_id backfill at open; the MySQL store was created with event_id and has no such backfill"},
	{name: "spawn_task_fail_backfill.singleton", onlyIn: "SQLite", reason: "the marker of SQLite's one-time stamp of failed spawn rows as judged (ensureSpawnTasks); the MySQL branch of ensureSpawnTasks does not run that stamp"},
	{name: "supersede_lane_cause.lock_key", onlyIn: "MySQL", reason: "the row lock of one (lane, cause) supersede on MySQL (lockLaneCause); the SQLite writer lock already serializes supersedes, so SQLite needs no table"},
}

// compareSchemaNames returns, sorted, the problems between two sets of
// table.column names: a name that one side holds and the other does not
// unless intended lists it for that side, and an intended row that no longer
// describes a difference. Every message names the table and the column.
func compareSchemaNames(sqliteNames, mysqlNames map[string]bool, intended []hubSchemaIntendedDifference) []string {
	held := map[string]string{} // name -> the one side that holds it
	for name := range sqliteNames {
		if !mysqlNames[name] {
			held[name] = "SQLite"
		}
	}
	for name := range mysqlNames {
		if !sqliteNames[name] {
			held[name] = "MySQL"
		}
	}
	var problems []string
	declared := map[string]bool{}
	for _, row := range intended {
		if row.reason == "" {
			problems = append(problems, fmt.Sprintf("intended difference %s (only in %s) has no reason", row.name, row.onlyIn))
		}
		if held[row.name] != row.onlyIn {
			problems = append(problems, fmt.Sprintf("intended difference %s (only in %s) no longer holds; remove its row", row.name, row.onlyIn))
			continue
		}
		declared[row.name] = true
	}
	for name, side := range held {
		if declared[name] {
			continue
		}
		table, column, _ := strings.Cut(name, ".")
		other, otherNames := "MySQL", mysqlNames
		if side == "MySQL" {
			other, otherNames = "SQLite", sqliteNames
		}
		msg := fmt.Sprintf("table %s column %s is in %s and not in %s", table, column, side, other)
		if !hasSchemaTable(otherNames, table) {
			msg += fmt.Sprintf(" (the table is missing from %s)", other)
		}
		problems = append(problems, msg)
	}
	slices.Sort(problems)
	return problems
}

// hasSchemaTable reports whether names holds a column of table.
func hasSchemaTable(names map[string]bool, table string) bool {
	for name := range names {
		if strings.HasPrefix(name, table+".") {
			return true
		}
	}
	return false
}

// schemaTableCount is the number of distinct tables in names.
func schemaTableCount(names map[string]bool) int {
	tables := map[string]bool{}
	for name := range names {
		table, _, _ := strings.Cut(name, ".")
		tables[table] = true
	}
	return len(tables)
}

// hubSchemaNames reads the table.column names a database holds. query selects
// one (table, column) row per column.
func hubSchemaNames(t *testing.T, db *sql.DB, query string) map[string]bool {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	names := map[string]bool{}
	for rows.Next() {
		var table, column string
		if err := rows.Scan(&table, &column); err != nil {
			t.Fatal(err)
		}
		names[table+"."+column] = true
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

func TestHubSchemaNamesCompareReportsEachKindOfDifference(t *testing.T) {
	sqliteNames := map[string]bool{
		"lane_inbox.id": true, "lane_inbox.shared": true, "lane_inbox.payload": true,
		"kept.c": true, "only_sqlite.id": true, "only_sqlite.x": true, "both.a": true,
	}
	mysqlNames := map[string]bool{
		"lane_inbox.id": true, "lane_inbox.shared": true, "lane_inbox.extra": true,
		"only_mysql.id": true, "both.a": true,
	}
	intended := []hubSchemaIntendedDifference{
		{name: "kept.c", onlyIn: "SQLite", reason: "held by SQLite alone, on purpose"},
		{name: "both.a", onlyIn: "SQLite", reason: "was SQLite alone before MySQL added it"},
	}
	// A column missing on the MySQL side, one missing on the SQLite side, a
	// whole table missing on each side, and an intended row that is stale.
	want := []string{
		"intended difference both.a (only in SQLite) no longer holds; remove its row",
		"table lane_inbox column extra is in MySQL and not in SQLite",
		"table lane_inbox column payload is in SQLite and not in MySQL",
		"table only_mysql column id is in MySQL and not in SQLite (the table is missing from SQLite)",
		"table only_sqlite column id is in SQLite and not in MySQL (the table is missing from MySQL)",
		"table only_sqlite column x is in SQLite and not in MySQL (the table is missing from MySQL)",
	}
	if got := compareSchemaNames(sqliteNames, mysqlNames, intended); !slices.Equal(got, want) {
		t.Errorf("problems:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
	}
	// A row that holds still needs its reason.
	got := compareSchemaNames(map[string]bool{"a.b": true}, map[string]bool{}, []hubSchemaIntendedDifference{{name: "a.b", onlyIn: "SQLite"}})
	if want := []string{"intended difference a.b (only in SQLite) has no reason"}; !slices.Equal(got, want) {
		t.Errorf("problems = %v, want %v", got, want)
	}
	if got := compareSchemaNames(map[string]bool{"a.b": true}, map[string]bool{"a.b": true}, nil); len(got) != 0 {
		t.Errorf("identical names gave problems %v", got)
	}
}

// The SQLite schema and the MySQL migrations name the same tables and columns,
// apart from the rows of hubSchemaIntendedDifferences. Only names are compared:
// not types, defaults or indexes. Both sides open through newHubInbox, the
// hub's own start-up path, so every schema builder runs on each: the SQLite
// tables that ensureSpawnTasks and ensureConsults create are counted too. It
// runs in the mysql CI job and skips where the MySQL test database is unset.
func TestHubSchemaNamesMySQLMatchSQLite(t *testing.T) {
	_, databaseURL := hubMySQLTestDatabase(t)
	sqliteInbox, err := newHubInbox("default", filepath.Join(t.TempDir(), "hub.sqlite3"), "")
	if err != nil {
		t.Fatal(err)
	}
	defer sqliteInbox.store.close()
	mysqlInbox, err := newHubInbox("default", "", databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer mysqlInbox.store.close()
	sqliteNames := hubSchemaNames(t, sqliteInbox.store.db, `SELECT m.name, p.name FROM sqlite_master AS m, pragma_table_info(m.name) AS p WHERE m.type = 'table' AND m.name NOT IN ('sqlite_sequence', 'sqlite_stat1')`)
	mysqlNames := hubSchemaNames(t, mysqlInbox.store.db, `SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name <> 'panewire_schema_migrations'`)
	if len(sqliteNames) == 0 || len(mysqlNames) == 0 {
		t.Fatalf("read %d SQLite and %d MySQL columns; the schema queries no longer find them", len(sqliteNames), len(mysqlNames))
	}
	for _, problem := range compareSchemaNames(sqliteNames, mysqlNames, hubSchemaIntendedDifferences) {
		t.Error(problem)
	}
	t.Logf("compared %d tables and %d columns on each side; %d intended differences", schemaTableCount(sqliteNames), len(sqliteNames), len(hubSchemaIntendedDifferences))
}
