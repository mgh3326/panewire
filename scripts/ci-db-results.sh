#!/bin/sh
# Check the go test -v log of one database job's store step.
#
#   ci-db-results.sh <postgres|mysql> <log> <file of discovered tests>
#
# A skip is allowed below a subtest named for the other database (as
# laneInboxBackends names it), and for the one-database tests listed below.
# Every discovered test must have passed or failed its subtest for this
# database; the script prints how many did.
set -eu

[ $# -eq 3 ] || { echo "usage: ci-db-results.sh <postgres|mysql> <log> <tests file>" >&2; exit 2; }
database=$1 log=$2 tests=$3

# Tests made for one database only that the fixed names in ci-db-tests.sh also
# select in the other database's job, where they skip as a whole. Nothing else
# belongs here.
allowed=''
allow() { allowed="$allowed $1"; }
case "$database" in
	postgres)
		other=mysql label=Postgres
		# MySQL only, selected here by LaneInboxStore.
		allow TestLaneInboxStoreMySQLConcurrentStartsMigrateOnce          # MySQL's migration lock between hubs
		allow TestLaneInboxStoreMySQLMigrationWidensStopCheckpoint        # a MySQL column type migration
		allow TestLaneInboxStoreMySQLMigrationsTwiceChangeNothing         # the MySQL migration set
		allow TestLaneInboxStoreMySQLPoolAndLockLimits                    # MySQL pool and lock settings
		allow TestLaneInboxStoreMySQLRefusesARelaxedServer                # MySQL server settings
		allow TestLaneInboxStoreMySQLRerunAfterAStoppedMigrationIsANoOp   # MySQL DDL commits on its own
		allow TestLaneInboxStoreMySQLSessionIsStrict                      # MySQL session sql_mode
		allow TestLaneInboxStoreMySQLSpawnNoticeBackfillRunsInBatches_t6283 # MySQL's batched backfill
		;;
	mysql)
		other=postgres label=MySQL
		# Postgres only, selected here by LaneInboxStore.
		allow TestLaneInboxStorePostgresConcurrentStartsMigrateOnce       # Postgres's migration lock between hubs
		allow TestLaneInboxStorePostgresCopyBackLongKey                   # copying a long key back out of Postgres
		allow TestLaneInboxStorePostgresForcesSynchronousCommit           # Postgres synchronous_commit
		allow TestLaneInboxStorePostgresMigrationsTwiceChangeNothing      # the Postgres migration set
		allow TestLaneInboxStorePostgresUpgradeAfterOlder0011AddsStartBy_t4612 # an older Postgres schema
		allow TestLaneInboxStorePostgresUpgradeBackfillsReplacedFrom_t5300     # an older Postgres schema
		# Postgres only, selected here by ObligationStoreContract.
		allow TestObligationStoreContractSettlesDigestItem_t6486          # rewrites a Postgres row by hand
		;;
	*) echo "unknown database: $database" >&2; exit 2 ;;
esac

awk -v db="$database" -v other="$other" -v label="$label" -v allowed="$allowed" '
BEGIN {
	count = split(allowed, list, " ")
	for (i = 1; i <= count; i++) oneDatabase[list[i]] = 1
}
FILENAME == ARGV[1] {
	if ($1 != "" && !($1 in want)) { want[$1] = 1; order[++wanted] = $1 }
	next
}
index($0, "--- SKIP") {
	path = $0
	if (!sub(/^.*--- SKIP: /, "", path)) { bad[++skipped] = $0; next }
	sub(/ .*/, "", path)
	depth = split(path, part, "/")
	excused = (path in oneDatabase)
	for (i = 2; i <= depth; i++) if (part[i] == other) excused = 1
	if (!excused) bad[++skipped] = path
	next
}
/^ *--- (PASS|FAIL): / {
	path = $0
	sub(/^ *--- (PASS|FAIL): /, "", path)
	sub(/ .*/, "", path)
	depth = split(path, part, "/")
	if (depth > 1 && part[depth] == db && (part[1] in want)) ran[part[1]] = 1
}
END {
	if (!wanted) { print "no discovered backend tests to check"; exit 1 }
	for (i = 1; i <= wanted; i++) if (order[i] in ran) total++
	printf "backend tests run on %s: %d\n", db, total
	for (i = 1; i <= skipped; i++) { print "a " label " test skipped: " bad[i]; failed = 1 }
	for (i = 1; i <= wanted; i++) if (!(order[i] in ran)) { print "not run on " label ": " order[i]; failed = 1 }
	exit failed
}
' "$tests" "$log"
