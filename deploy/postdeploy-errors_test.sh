#!/usr/bin/env bash

set -euo pipefail
script=$(cd "$(dirname "$0")" && pwd)/postdeploy-errors.sh
test_home=$(mktemp -d)
trap 'rm -rf -- "$test_home"' EXIT
export HOME="$test_home"
export PATH="$HOME/fakes:$PATH"
mkdir -p "$HOME/fakes" "$HOME/panewire-hub/var"
cd "$HOME/panewire-hub"

cat > "$HOME/fakes/systemctl" <<'FAKE'
#!/usr/bin/env bash
[[ $* == 'show -p ActiveEnterTimestamp --value panewire-hub' ]] || exit 90
[[ ${FAKE_START_FAIL:-0} == 0 ]] || exit 91
printf '%s\n' 'Tue 2026-12-01 01:00:00 UTC'
FAKE
cat > "$HOME/fakes/sleep" <<'FAKE'
#!/usr/bin/env bash
[[ $# == 1 && $1 == 20 ]] || exit 90
: > "$HOME/waited"
FAKE
cat > "$HOME/fakes/journalctl" <<'FAKE'
#!/usr/bin/env bash
[[ $# == 6 && $1 == -u && $2 == panewire-hub && $3 == --since &&
   $4 == 'Tue 2026-12-01 01:00:00 UTC' && $5 == -o && $6 == cat ]] || exit 90
[[ -f $HOME/waited ]] || exit 91
[[ ${FAKE_JOURNAL_FAIL:-0} == 0 ]] || exit 92
printf '%s\n' "${FAKE_JOURNAL:-}"
FAKE
chmod +x "$HOME/fakes/"*

check() {
    local expected=$1 tag=$2 rc=0
    "$script" "$tag" > output 2>&1 || rc=$?
    if [[ $rc != "$expected" ]] || grep -q 'secret-fixture-do-not-print' output; then
        printf 'postdeploy-errors test failed for %s (exit %s, expected %s)\n' "$tag" "$rc" "$expected" >&2
        exit 1
    fi
}

log=var/postdeploy-errors.log
FAKE_JOURNAL=$'first ERROR secret-fixture-do-not-print\nsecond ERROR line\nno ERROR-counter match' check 0 v1.2.3
grep -Eq '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z v1\.2\.3 errors=2$' "$log"
FAKE_JOURNAL=' INFO no failures' check 0 v1.2.4
grep -Eq ' v1\.2\.4 errors=0$' "$log"
FAKE_JOURNAL_FAIL=1 check 1 v1.2.5
FAKE_START_FAIL=1 check 1 v1.2.5
check 2 '../v1.2.5'
[[ $(wc -l < "$log") -eq 2 ]]
mv "$log" "$log.saved"
mkdir "$log"
check 1 v1.2.5
printf '%s\n' 'postdeploy-errors tests passed'
