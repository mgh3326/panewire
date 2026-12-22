#!/bin/sh
# Discover the Go tests that reach a backend helper: forEachLaneInboxBackend,
# laneInboxBackends or forEachHubInboxStorage. A database job's pattern also has
# fixed names, for tests of one database that reach none of them.
#
#   ci-db-tests.sh postgres|mysql [race]  the -run pattern for that database job
#   ci-db-tests.sh names [race]           the discovered tests, one a line
#   ci-db-tests.sh files [race]           the files that declare them
#
# "race" is the build tag of a step that runs go test -race. names and files
# read PANEWIRE_DBTESTS_DIR (an absolute path) instead of this tree when set.
set -eu

mode=${1:-}
tags=${2:-}
case "$mode" in
	postgres)
		legacy='LaneInboxStore|ObligationStoreContract|MustAck|IdleWakeKeepsRead|HubServerOpensPostgresInbox|HubDatabaseURL|^TestPostgresAckStateMigrationBackfillsExistingRows$|^TestHubStoreRetentionPostgresMigrationAddsClocks_t5297$'
		;;
	mysql)
		legacy='LaneInboxStore|ObligationStoreContract|MustAck|IdleWakeKeepsRead|HubServerOpensMySQLInbox|HubDatabaseURL|MySQL|^TestHubStoreCopyHighWaterSkipsMissingOlderSourceTables_t6507$'
		;;
	names | files) ;;
	*) echo "usage: ci-db-tests.sh <postgres|mysql|names|files> [race]" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
if ! output=$(PANEWIRE_DBTESTS_TAGS="$tags" go test -p 2 -count=1 -v -run '^TestDBTestsPrintBackendPattern$' ci_db_tests_discovery_test.go); then
	printf '%s\n' "$output" >&2
	exit 1
fi
found=$(printf '%s\n' "$output" | sed -n 's/^backend-test: //p')
if [ "$mode" = files ]; then
	# A tree may hold no backend test at all, so an empty answer is fine here.
	# Assigned first: a pipeline would report only its last command's status.
	files=$(printf '%s\n' "$found" | awk 'NF == 2 { print $2 }')
	printf '%s\n' "$files" | sort -u
	exit 0
fi
if [ -z "$found" ]; then
	echo "no backend tests discovered" >&2
	exit 1
fi
names=$(printf '%s\n' "$found" | awk '{ print $1 }')
if [ "$mode" = names ]; then
	printf '%s\n' "$names"
	exit 0
fi
joined=$(printf '%s\n' "$names" | paste -sd '|' -)
printf '%s|^(%s)$\n' "$legacy" "$joined"
