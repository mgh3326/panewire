#!/usr/bin/env bash

if [[ $# != 1 || ! $1 =~ ^v[0-9]+\.[0-9]+\.[0-9]+$ ]]; then
    printf '%s\n' 'Usage: predeploy-dump.sh vMAJOR.MINOR.PATCH' >&2
    exit 2
fi

umask 077
cd "$HOME/panewire-hub" || exit 1
tag=$1
dump="var/pre-$tag.mysql.sql.gz"
first="var/pre-$tag.first.mysql.sql.gz"
inbox="var/hub-inbox.sqlite3"
[[ ! -d $dump && ! -d $inbox.pre-$tag ]] || exit 1
tmp_dir=$(mktemp -d "var/.pre-$tag.XXXXXXXX") || exit 1
dump_tmp="$tmp_dir/${first##*/}"
inbox_tmp="$tmp_dir/inbox.sqlite3"
trap 'rm -f -- "$dump_tmp" "$inbox_tmp"; rmdir -- "$tmp_dir"' EXIT
trap 'exit 1' HUP INT TERM

sync_file() {
    if [[ $(uname -s) == Darwin ]]; then
        # macOS sync(8) has no per-file mode. IO::Handle::sync calls fsync(2).
        perl -MIO::Handle -MFcntl=O_RDONLY -e 'sysopen my $fh, $ARGV[0], O_RDONLY or die $!; defined($fh->sync) or die $!;' "$1"
    else
        sync -- "$1"
    fi
}

dump_script="$PWD/bin/pw-hub-mysqldump.sh"
if [[ ! -f $dump_script ]]; then
    dump_script=$(command -v pw-hub-mysqldump.sh) || exit 1
fi
# Suppress the injector banner and all output from the secret-bearing command.
if ! hk-infisical run /panewire-hub -- bash "$dump_script" "$dump_tmp" >/dev/null 2>&1 ||
    [[ ! -s $dump_tmp ]]; then
    printf '%s\n' 'predeploy-dump: failed to produce a non-empty MySQL dump' >&2
    exit 1
fi

sync_file "$dump_tmp" || exit 1
if [[ -f $inbox ]]; then
    # SQLite includes committed WAL frames in this standalone backup.
    sqlite3 -batch -bail -readonly "$inbox" ".backup $inbox_tmp" && [[ -s $inbox_tmp ]] &&
        sync_file "$inbox_tmp" || exit 1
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
