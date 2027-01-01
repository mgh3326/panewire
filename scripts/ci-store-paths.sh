#!/bin/sh
# Print true when the change from <base> to HEAD calls for the postgres and
# mysql jobs, false when it does not. Any failure exits non-zero, and the
# caller then runs both jobs. A 'false' also lets the push to main skip them
# (scripts/ci-reuse-tree.py), so what the jobs run on counts as well as the
# store's code: the dependencies, the database images, the toolchain setup, the
# workflow, the jobs' scripts and this one.
#
#   ci-store-paths.sh <base commit>
set -eu

base=${1:?usage: ci-store-paths.sh <base commit>}
cd "$(dirname "$0")/.."

merge_base=$(git merge-base "$base" HEAD)
# --no-renames: a rename is a deletion, judged by its old content, and an addition.
changed=$(git -c core.quotepath=false diff --no-renames --name-only "$merge_base" HEAD)

# matches <grep arguments>: only status 1 means no match; any other failure ends
# the script. Call it with a here-document, not a pipe, which would keep the
# exit in a subshell.
matches() {
	status=0
	grep -q "$@" || status=$?
	case "$status" in
		0) return 0 ;;
		1) return 1 ;;
		*) exit "$status" ;;
	esac
}

if matches -E '^(lane_inbox|delivery_obligation|delivery_incident|inbox_|hub_inbox|hub_postgres|hub_mysql|hub_database|hub_sql|hub_unconfirmed|hub_spawn_task_store|hub_store|store)[^/]*\.go$|^hub\.go$|^ci_db_tests_discovery_test\.go$|^scripts/ci-(db-tests|db-results|start-db|store-paths|store-copy-key-mutant)\.sh$|^hub_(postgres|mysql)_migrations/|^go\.(mod|sum)$|^\.github/workflows/ci\.yml$|^\.github/actions/setup-go-cached/' <<EOT
$changed
EOT
then
	echo true
	exit 0
fi

# uses_sql <commit> <path>: the file there imports database/sql or calls the
# store's q( rewriter. A path the commit does not have does not.
uses_sql() {
	status=0
	git grep -q -E -e '"database/sql"' -e '\.q\(' "$1" -- ":(literal)$2" || status=$?
	case "$status" in
		0) return 0 ;;
		1) return 1 ;;
		*) exit "$status" ;;
	esac
}

test_files=''
while IFS= read -r path; do
	case "$path" in
		*/*) continue ;;
		*.go) ;;
		*) continue ;;
	esac
	if uses_sql "$merge_base" "$path" || uses_sql HEAD "$path"; then
		echo true
		exit 0
	fi
	case "$path" in
		*_test.go) test_files="$test_files$path
" ;;
	esac
done <<EOT
$changed
EOT

if [ -z "$test_files" ]; then
	echo false
	exit 0
fi

# Does a changed test file hold a backend test, after the change or before it?
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
git archive -o "$scratch/base.tar" "$merge_base"
mkdir "$scratch/base"
tar -x -f "$scratch/base.tar" -C "$scratch/base"
after=$(scripts/ci-db-tests.sh files race)
before=$(PANEWIRE_DBTESTS_DIR="$scratch/base" scripts/ci-db-tests.sh files race)
holders=$(printf '%s\n%s\n' "$after" "$before")
while IFS= read -r path; do
	[ -n "$path" ] || continue
	if matches -xF -e "$path" <<HOLDERS
$holders
HOLDERS
	then
		echo true
		exit 0
	fi
done <<EOT
$test_files
EOT
echo false
