# Host disk record

Each node reports how much disk its host has left, the hub keeps one handoffkeep
document per UTC date, and a fall below the floor sends one notice to the owning
lanes (hk 10915, operator decision 643). Nothing is deleted, and placement and
acceptance do not look at free space.

## Field

The heartbeat carries an optional object for the file system that holds the
node's inbox root (the home directory when the node has none):

```json
"host_disk": {"free_bytes": 18253611008, "total_bytes": 1000555581440}
```

`free_bytes` is what an unprivileged user can use (`statfs` `f_bavail` ×
`f_bsize`); `total_bytes` is `f_blocks` × `f_bsize`.

- A node sends it only to a hub that lists `host_disk` in `hub.features`: the
  heartbeat is a closed payload, and an older hub refuses an unknown field.
  Hub and nodes deploy in either order.
- A failed read omits the field and the heartbeat goes out. So does a reading
  outside the rules below. A read that does not answer in 500 ms omits the
  field, and no second read starts while it is stuck.
- The hub requires two integers with `total_bytes` > 0 and
  0 ≤ `free_bytes` ≤ `total_bytes`. Anything else (`null` and an unknown inner
  name included) refuses the heartbeat.
- An absent field is "not reported". It never reads as 0.

Two nodes on one host, one machine id each, are two rows and may give two
notices. That is accepted.

## Floor

`min(25 GiB, 10 % of total_bytes)` per host (`hostDiskFloorBytes`). The check
seat of the smallest-margin Mac closes itself at 15 GiB free, so 25 leaves time
to act; a small disk gets a share instead. A reading exactly at the floor is not
below it.

## Daily record

The hub writes `ops/host-disk/<YYYY-MM-DD>`, kind `note`, through the writer the
[loop ledger's daily row](loops.md#daily-row) uses:

```json
{"v":1,"at":"2026-11-18T12:02:00Z","hosts":[
  {"machine":"node-a","free_bytes":42949672960,"total_bytes":1000727379968,
   "sampled_at":"2026-11-18T12:02:00Z","min_free_bytes":21474836480,
   "min_at":"2026-11-18T12:01:00Z","floor_bytes":26843545600,"below_floor":false}]}
```

Hosts sort by machine. `free_bytes`, `total_bytes` and `sampled_at` are the
latest reading; `min_free_bytes` and `min_at` are the day's lowest.
`below_floor` judges the latest reading. Times are the hub's clock at receipt,
so a reading counts in the UTC date it arrived.

- The hub writes a date at most once per clock hour, only when a reading has
  arrived since its last write, and once more after the date ended.
- Before its first write of a date in a process, the hub reads that document and
  merges it: the lower minimum wins, the later sample is the latest reading, and
  hosts that have not reported to this process stay. If the read fails, or the
  body is not a `v` 1 record, the hub writes nothing and tries again at the next
  hourly turn.
- A failed write is logged once per failure streak and retried at the next
  hourly turn.

The record lives in memory between writes. A hub that stops loses the readings
since its last write, a new minimum among them; what an earlier write holds is
kept by the merge.

## Notice

A reading below the floor sends a `lane.event` with `notify_type` `findings` to
every lane of `--host-disk-notice-lanes`. The hub sends owed notices and writes
every 10 seconds, apart from the maintenance tick.

- Event id: `host-disk:<machine>:<YYYY-MM-DD>:<lane>` (UTC date). Each lane gets
  at most one per host and day, a hub restart included.
- A notice that does not persist is not marked sent, and the next reading below
  the floor owes it again.
- Text, one line:
  `host disk low: <machine> has <x.x> GiB free of <y> (floor <z.z>); lowest today <x.x> at <RFC3339> | hk:doc/ops/host-disk/<date>`

## Flag

`--host-disk-notice-lanes` on `panewire hub` is a comma-separated lane list,
default `panewire-design`. An empty value turns the notice off; the record is
still written.

## Fleet status

[`fleet/status/latest`](fleet-status.md) `hosts` rows carry `disk_free_bytes`
and `disk_total_bytes` when the machine is connected and has reported in its
current session, and omit both otherwise.
