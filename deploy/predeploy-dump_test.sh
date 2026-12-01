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
[[ -n $MYSQL_PWD && $1 == var/*mysql.sql.gz ]] || exit 91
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
if [[ $last == var ]]; then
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
printf '%s\n' 'predeploy-dump tests passed'
