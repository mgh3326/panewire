#!/bin/sh
# Check the go test -v log of the database job's store step.
#
#   ci-db-results.sh mysql <log> <file of discovered tests>
#
# No test may skip: MySQL is the only server database, and this job has it.
# Every discovered test must have passed or failed its subtest for this
# database; the script prints how many did.
set -eu

[ $# -eq 3 ] || { echo "usage: ci-db-results.sh mysql <log> <tests file>" >&2; exit 2; }
database=$1 log=$2 tests=$3
case "$database" in
	mysql) label=MySQL ;;
	*) echo "unknown database: $database" >&2; exit 2 ;;
esac

awk -v db="$database" -v label="$label" '
FILENAME == ARGV[1] {
	if ($1 != "" && !($1 in want)) { want[$1] = 1; order[++wanted] = $1 }
	next
}
index($0, "--- SKIP") {
	path = $0
	if (!sub(/^.*--- SKIP: /, "", path)) { bad[++skipped] = $0; next }
	sub(/ .*/, "", path)
	bad[++skipped] = path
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
