#!/bin/sh
# Print the Go test -run pattern for one database job.
set -eu

case "${1:-}" in
	postgres)
		legacy='LaneInboxStore|ObligationStoreContract|MustAck|IdleWakeKeepsRead|HubServerOpensPostgresInbox|HubDatabaseURL'
		;;
	mysql)
		legacy='LaneInboxStore|ObligationStoreContract|MustAck|IdleWakeKeepsRead|HubServerOpensMySQLInbox|HubDatabaseURL|MySQL'
		;;
	*) echo "usage: ci-db-tests.sh <postgres|mysql>" >&2; exit 2 ;;
esac

cd "$(dirname "$0")/.."
if ! output=$(go test -p 2 -count=1 -v -run '^TestDBTestsPrintBackendPattern$' ci_db_tests_discovery_test.go); then
	printf '%s\n' "$output" >&2
	exit 1
fi
backend=$(printf '%s\n' "$output" | sed -n 's/^backend-pattern: //p')
if [ -z "$backend" ]; then
	echo "no backend tests discovered" >&2
	exit 1
fi
printf '%s|%s\n' "$legacy" "$backend"
