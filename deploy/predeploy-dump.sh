#!/usr/bin/env bash

if [[ $# -lt 1 || $# -gt 2 || ! $1 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ||
    ( $# == 2 && ! $2 =~ ^[a-f0-9]{16}$ ) ]]; then
    printf '%s\n' 'Usage: predeploy-dump.sh vMAJOR.MINOR.PATCH [OPERATION_ID]' >&2
    exit 2
fi

umask 077
cd "$HOME/panewire-hub" || exit 1
tag=$1
operation=${2:-}
inbox="var/hub-inbox.sqlite3"

sync_file() {
    if [[ $(uname -s) == Darwin ]]; then
        # macOS sync(8) has no per-file mode. IO::Handle::sync calls fsync(2).
        perl -MIO::Handle -MFcntl=O_RDONLY -e 'sysopen my $fh, $ARGV[0], O_RDONLY or die $!; defined($fh->sync) or die $!;' "$1"
    else
        sync -- "$1"
    fi
}

make_dump() {
    local dump_script="$PWD/bin/pw-hub-mysqldump.sh"
    if [[ ! -f $dump_script ]]; then
        dump_script=$(command -v pw-hub-mysqldump.sh) || return 1
    fi
    # Suppress output from the secret-bearing command.
    if ! hk-infisical run /panewire-hub -- bash "$dump_script" "$1" >/dev/null 2>&1 ||
        [[ ! -s $1 ]]; then
        printf '%s\n' 'predeploy-dump: failed to produce a non-empty MySQL dump' >&2
        return 1
    fi
}

backup_inbox() {
    # SQLite includes committed WAL frames in this standalone backup.
    sqlite3 -batch -bail -readonly "$inbox" ".backup $1" && [[ -s $1 ]] && sync_file "$1"
}

recovery_manifest() (
    cd "$1" || exit 1
    [[ -f mysql.sql.gz && ! -L mysql.sql.gz && -s mysql.sql.gz ]] || exit 1
    printf 'operation=%s\ntag=%s\n' "$operation" "$tag"
    if [[ -e inbox.sqlite3 || -L inbox.sqlite3 ]]; then
        [[ -f inbox.sqlite3 && ! -L inbox.sqlite3 && -s inbox.sqlite3 ]] || exit 1
        printf 'inbox=present\n'
        shasum -a 256 -- inbox.sqlite3 || exit 1
    else
        printf 'inbox=absent\n'
    fi
    shasum -a 256 -- mysql.sql.gz
)

if [[ -n $operation ]]; then
    # Shiftgate holds the host lock across the gate, stop and this hook.
    # Persist the pin before dumping so rollback can still verify if a
    # later backup step fails. The injected DB URL must match the hub's.
    pin_cli=$(command -v panewire) || exit 1
    if ! hk-infisical run /panewire-hub -- "$pin_cli" hub pin-stop --operation "$operation" \
        --inbox-store "$inbox" >/dev/null 2>&1; then
        printf '%s\n' 'predeploy-dump: matching stop checkpoint unavailable' >&2
        exit 1
    fi

    recovery="var/pre-op-$operation"
    if [[ -e $recovery || -L $recovery ]]; then
        [[ -d $recovery && ! -L $recovery && -f $recovery/manifest && ! -L $recovery/manifest ]] || exit 1
        manifest=$(recovery_manifest "$recovery") || exit 1
        printf '%s\n' "$manifest" | cmp -s - "$recovery/manifest" || exit 1
        sync_file var || exit 1
        exit 0
    fi

    tmp_dir=$(mktemp -d "var/.pre-op-$operation.XXXXXXXX") || exit 1
    trap 'if [[ -d $tmp_dir ]]; then rm -f -- "$tmp_dir/mysql.sql.gz" "$tmp_dir/inbox.sqlite3" "$tmp_dir/manifest"; rmdir -- "$tmp_dir"; fi' EXIT
    trap 'exit 1' HUP INT TERM
    make_dump "$tmp_dir/mysql.sql.gz" && sync_file "$tmp_dir/mysql.sql.gz" || exit 1
    if [[ -e $inbox || -L $inbox ]]; then
        [[ -f $inbox ]] && backup_inbox "$tmp_dir/inbox.sqlite3" || exit 1
    fi
    recovery_manifest "$tmp_dir" > "$tmp_dir/manifest" &&
        sync_file "$tmp_dir/manifest" && sync_file "$tmp_dir" || exit 1

    # Under the host lock there is no writer between the check and rename.
    # Keep the no-clobber option as a second guard and verify mv moved the set.
    [[ ! -e $recovery && ! -L $recovery ]] || exit 1
    if [[ $(uname -s) == Darwin ]]; then
        mv -n -- "$tmp_dir" "$recovery" || exit 1
    else
        mv -nT -- "$tmp_dir" "$recovery" || exit 1
    fi
    [[ ! -e $tmp_dir ]] && sync_file var || exit 1
    exit 0
fi

dump="var/pre-$tag.mysql.sql.gz"
first="var/pre-$tag.first.mysql.sql.gz"
[[ ! -d $dump && ! -d $inbox.pre-$tag ]] || exit 1
tmp_dir=$(mktemp -d "var/.pre-$tag.XXXXXXXX") || exit 1
dump_tmp="$tmp_dir/${first##*/}"
inbox_tmp="$tmp_dir/inbox.sqlite3"
trap 'rm -f -- "$dump_tmp" "$inbox_tmp"; rmdir -- "$tmp_dir"' EXIT
trap 'exit 1' HUP INT TERM
make_dump "$dump_tmp" || exit 1

sync_file "$dump_tmp" || exit 1
if [[ -f $inbox ]]; then
    backup_inbox "$inbox_tmp" || exit 1
fi

# Publish the staged inode without clobbering another run's first snapshot.
# The directory form of ln uses the staged basename as the destination name.
if ! ln -- "$dump_tmp" var 2>/dev/null; then
    [[ -f $first && ! -L $first && -s $first ]] || exit 1
fi
if [[ -f $inbox_tmp ]]; then
    mv -f -- "$inbox_tmp" "$inbox.pre-$tag" || exit 1
fi
mv -f -- "$dump_tmp" "$dump" && [[ -f $dump && -s $dump ]] && sync_file var || exit 1
