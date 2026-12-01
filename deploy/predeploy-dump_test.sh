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
[[ $1 == run && $2 == /panewire-hub && $3 == -- ]] || exit 90
shift 3
export MYSQL_PWD=secret-fixture-do-not-print
printf '%s\n' 'Injecting Infisical secrets' >&2
exec "$@"
FAKE
cat > "$HOME/fakes/pw-hub-mysqldump.sh" <<'FAKE'
#!/usr/bin/env bash
[[ -n $MYSQL_PWD && $1 == var/*mysql.sql.gz ]] || exit 91
printf 'MYSQL_PWD=%s\n' "$MYSQL_PWD" >&2
printf '%s' "${FAKE_DUMP_BYTES:-}" > "$1"
FAKE
cat > "$HOME/fakes/panewire" <<'FAKE'
#!/usr/bin/env bash
[[ $# == 6 && $1 == hub && $2 == pin-stop && $3 == --operation && $4 =~ ^[a-f0-9]{16}$ &&
   $5 == --inbox-store && $6 == var/hub-inbox.sqlite3 ]] || exit 90
printf '%s\n' "$4" >> "$HOME/pins"
[[ $4 != ffffffffffffffff ]]
FAKE
chmod +x "$HOME/fakes/"*

check() {
    local expected=$1 rc=0
    shift
    "$script" "$@" > output 2>&1 || rc=$?
    if [[ $rc != "$expected" ]] || grep -Eq 'secret-fixture-do-not-print|Injecting' output; then
        printf 'predeploy-dump test failed for %s (exit %s, expected %s)\n' "$*" "$rc" "$expected" >&2
        exit 1
    fi
}

sqlite3 var/hub-inbox.sqlite3 "CREATE TABLE inbox (message TEXT); INSERT INTO inbox VALUES ('inbox');"
FAKE_DUMP_BYTES=first check 0 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == first ]]
[[ $(sqlite3 var/hub-inbox.sqlite3.pre-v1.2.3 'SELECT message FROM inbox') == inbox ]]
first=var/pre-v1.2.3.first.mysql.sql.gz
if [[ ! -f $first || $(cat "$first") != first ]]; then
    printf '%s\n' 'first validated dump was not preserved' >&2
    exit 1
fi
FAKE_DUMP_BYTES=second check 0 v1.2.3
[[ $(cat "$first") == first ]]
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
check 1 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
mkdir "$HOME/copy-failure"
cat > "$HOME/copy-failure/sqlite3" <<'FAKE'
#!/usr/bin/env bash
[[ $1 == -batch && $2 == -bail && $3 == -readonly && $4 == var/hub-inbox.sqlite3 && $5 == '.backup '* ]] || exit 90
printf 'partial copy' > "${5#'.backup '}"
exit 91
FAKE
chmod +x "$HOME/copy-failure/sqlite3"
sqlite3 var/hub-inbox.sqlite3 "UPDATE inbox SET message='updated inbox';"
PATH="$HOME/copy-failure:$PATH" FAKE_DUMP_BYTES=third check 1 v1.2.3
[[ $(cat var/pre-v1.2.3.mysql.sql.gz) == second ]]
[[ $(sqlite3 var/hub-inbox.sqlite3.pre-v1.2.3 'SELECT message FROM inbox') == inbox ]]
check 2 '../v1.2.3'
[[ $(find var -type f | wc -l) -eq 4 ]]
python3 - "$script" <<'PYWAL'
import os
import pathlib
import sqlite3
import subprocess
import sys

with sqlite3.connect("var/hub-inbox.sqlite3") as db:
    assert db.execute("PRAGMA journal_mode=WAL").fetchone() == ("wal",)
    db.execute("PRAGMA wal_autocheckpoint=0")
    db.execute("INSERT INTO inbox VALUES ('committed in WAL only')")
    db.commit()
    assert pathlib.Path("var/hub-inbox.sqlite3-wal").stat().st_size > 32
    result = subprocess.run([sys.argv[1], "v1.2.3"], capture_output=True,
                            env={**os.environ, "FAKE_DUMP_BYTES": "wal"})
    assert result.returncode == 0, result.stderr
    with sqlite3.connect("var/hub-inbox.sqlite3.pre-v1.2.3") as backup:
        assert backup.execute("SELECT count(*) FROM inbox WHERE message='committed in WAL only'").fetchone() == (1,)
PYWAL
# Force only the final directory sync to fail on macOS and Linux.
mkdir "$HOME/sync-failure"
export REAL_SYNC REAL_PERL
REAL_SYNC=$(command -v sync)
REAL_PERL=$(command -v perl || true)
for tool in sync perl; do
    cat > "$HOME/sync-failure/$tool" <<'FAKE'
#!/usr/bin/env bash
for last; do :; done
if [[ $last == var && -z ${FAIL_SYNC_PATH:-} || -n ${FAIL_SYNC_PATH:-} && $last == "$FAIL_SYNC_PATH"* && -d $last ]]; then
    : > "$HOME/directory-sync-attempted"
    exit 91
fi
case ${0##*/} in
    sync) exec "$REAL_SYNC" "$@" ;;
    perl) exec "$REAL_PERL" "$@" ;;
esac
FAKE
    chmod +x "$HOME/sync-failure/$tool"
done
PATH="$HOME/sync-failure:$PATH" FAKE_DUMP_BYTES=sync-failed check 1 v1.2.3
[[ -f $HOME/directory-sync-attempted ]]
op=0123456789abcdef
other=0123456789abcdee
tag=v1.2.3
first_set="var/pre-op-$op"
other_set="var/pre-op-$other"
FAKE_DUMP_BYTES=operation-first check 0 "$tag" "$op"
[[ $(cat "$first_set/mysql.sql.gz") == operation-first ]]
[[ $(sqlite3 "$first_set/inbox.sqlite3" 'SELECT message FROM inbox ORDER BY rowid LIMIT 1') == 'updated inbox' ]]
grep -Fxq "operation=$op" "$first_set/manifest"
grep -Fxq "tag=$tag" "$first_set/manifest"
grep -Fxq 'inbox=present' "$first_set/manifest"
sqlite3 var/hub-inbox.sqlite3 "UPDATE inbox SET message='new contents';"
FAKE_DUMP_BYTES=replay-must-not-replace check 0 "$tag" "$op"
if [[ $(cat "$first_set/mysql.sql.gz") != operation-first ]]; then
    printf '%s\n' 'replay overwrote the operation recovery set' >&2
    exit 1
fi
[[ $(sqlite3 "$first_set/inbox.sqlite3" 'SELECT message FROM inbox ORDER BY rowid LIMIT 1') == 'updated inbox' ]]
check 1 v1.2.4 "$op"
FAKE_DUMP_BYTES=fresh-same-tag check 0 "$tag" "$other"
[[ $(cat "$other_set/mysql.sql.gz") == fresh-same-tag ]]
[[ $(cat "$first_set/mysql.sql.gz") == operation-first ]]
[[ $(sqlite3 "$other_set/inbox.sqlite3" 'SELECT message FROM inbox ORDER BY rowid LIMIT 1') == 'new contents' ]]

check 2 "$tag" ''
check 2 "$tag" '../bad'
FAKE_DUMP_BYTES=no-checkpoint check 1 "$tag" ffffffffffffffff
[[ ! -e var/pre-op-ffffffffffffffff ]]
rm "$HOME/directory-sync-attempted"
stage_failed=0123456789abcdeb
# Inject the staged directory sync failure regardless of mktemp suffix.
FAIL_SYNC_PATH="var/.pre-op-$stage_failed." PATH="$HOME/sync-failure:$PATH" FAKE_DUMP_BYTES=staged-only check 1 "$tag" "$stage_failed"
[[ ! -e var/pre-op-$stage_failed ]]
failed=0123456789abcded
PATH="$HOME/sync-failure:$PATH" FAKE_DUMP_BYTES=unsynced-set check 1 "$tag" "$failed"
[[ -f $HOME/directory-sync-attempted ]]
# The renamed set already exists after the sync failure. Replay re-syncs var.
PATH="$HOME/sync-failure:$PATH" check 1 "$tag" "$failed"
check 0 "$tag" "$failed"
[[ $(cat "var/pre-op-$failed/mysql.sql.gz") == unsynced-set ]]
printf 'corrupt' > "$other_set/mysql.sql.gz"
check 1 "$tag" "$other"
rm -f var/hub-inbox.sqlite3
FAKE_DUMP_BYTES=absent-inbox check 0 "$tag" 0123456789abcdec
grep -Fxq 'inbox=absent' var/pre-op-0123456789abcdec/manifest
[[ ! -e var/pre-op-0123456789abcdec/inbox.sqlite3 ]]
printf '%s\n' 'predeploy-dump tests passed'
