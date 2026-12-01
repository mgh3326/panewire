#!/usr/bin/env bash

if [[ $# != 1 || ! $1 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf '%s\n' 'Usage: postdeploy-errors.sh vMAJOR.MINOR.PATCH' >&2
    exit 2
fi

umask 077
export LC_ALL=C
started=$(systemctl show -p ActiveEnterTimestamp --value panewire-hub 2>/dev/null) || started=
if [[ -z $started || $started == n/a ]]; then
    printf '%s\n' 'postdeploy-errors: could not read hub start time' >&2
    exit 1
fi
sleep 20 || exit 1
if ! journal=$(journalctl -u panewire-hub --since "$started" -o cat 2>/dev/null); then
    printf '%s\n' 'postdeploy-errors: could not read hub journal' >&2
    exit 1
fi

# grep prints 0 and exits 1 when the journal has no matching lines.
count=$(grep -cE ' ERROR ' <<<"$journal") || [[ $? == 1 ]] || exit 1
observed=$(date -u '+%Y-%m-%dT%H:%M:%SZ') || exit 1
log="$HOME/panewire-hub/var/postdeploy-errors.log"
tmp=$(mktemp "$log.XXXXXXXX") || exit 1
trap 'rm -f -- "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
if [[ -e $log ]]; then
    [[ -f $log ]] && cat -- "$log" > "$tmp" || exit 1
fi
printf '%s %s errors=%s\n' "$observed" "$1" "$count" >> "$tmp" || exit 1
if [[ $(uname -s) == Darwin ]]; then
    perl -MIO::Handle -e 'open my $fh, "+<", $ARGV[0] or die $!; defined($fh->sync) or die $!;' "$tmp" || exit 1
else
    sync -- "$tmp" || exit 1
fi
mv -f -- "$tmp" "$log"
