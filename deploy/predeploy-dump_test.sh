#!/usr/bin/env bash

set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd)/predeploy-dump.sh
test_home=$(mktemp -d)
trap 'rm -rf -- "$test_home"' EXIT
export HOME="$test_home"
export PATH="$HOME/fakes:$PATH"
mkdir -p "$HOME/fakes" "$HOME/panewire-hub/var"
cd "$HOME/panewire-hub"

cat > "$HOME/fakes/hk-infisical" <<'FAKE'
#!/usr/bin/env bash
[[ $# -eq 6 && $1 == run && $2 == /panewire-hub && $3 == -- && $4 == bash ]] || exit 90
shift 3
export MYSQL_PWD=secret-fixture-do-not-print
printf '%s\n' 'Injecting Infisical secrets' >&2
exec "$@"
FAKE
cat > "$HOME/fakes/pw-hub-mysqldump.sh" <<'FAKE'
#!/usr/bin/env bash
[[ -n $MYSQL_PWD && $1 == var/pre-v1.2.3.mysql.sql.gz.* ]] || exit 91
printf 'MYSQL_PWD=%s\n' "$MYSQL_PWD" >&2
printf '%s' "${FAKE_DUMP_BYTES:-}" > "$1"
FAKE
chmod +x "$HOME/fakes/"*

check() {
    local expected=$1 tag=$2 rc=0
    "$script" "$tag" > output 2>&1 || rc=$?
    if [[ $rc != "$expected" ]] || grep -Eq 'secret-fixture-do-not-print|Injecting' output; then
        printf 'predeploy-dump test failed for %s (exit %s, expected %s)\n' "$tag" "$rc" "$expected" >&2
        exit 1
    fi
}

printf 'inbox' > var/hub-inbox.sqlite3
FAKE_DUMP_BYTES=first check 0 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == first ]]
cmp var/hub-inbox.sqlite3 var/hub-inbox.sqlite3.pre-v1.2.3
FAKE_DUMP_BYTES=second check 0 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
check 1 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
mkdir "$HOME/copy-failure"
cat > "$HOME/copy-failure/cp" <<'FAKE'
#!/usr/bin/env bash
[[ $1 == -- && $2 == var/hub-inbox.sqlite3 ]] || exit 90
printf 'partial copy' > "$3"
exit 91
FAKE
chmod +x "$HOME/copy-failure/cp"
printf 'updated inbox' > var/hub-inbox.sqlite3
PATH="$HOME/copy-failure:$PATH" FAKE_DUMP_BYTES=third check 1 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
[[ $(cat var/hub-inbox.sqlite3.pre-v1.2.3) == inbox ]]
check 2 '../v1.2.3'
[[ $(find var -type f | wc -l) -eq 3 ]]
printf '%s\n' 'predeploy-dump tests passed'
