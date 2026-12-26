# CI runner seats (dry run)

Once a minute the hub decides, for each configured self-hosted CI runner and
label, whether its seat is **open** or **closed**, and records what it would do
(hk 10942). It uses the figures the heartbeats already carry. It writes nothing
to GitHub and reads nothing from GitHub.

## Settings

`panewire hub --ci-runner-seats FILE`. Without the flag, or with an empty value,
the feature is off and nothing of it runs. The file is read once, at start:

```json
{"v":1,"mode":"dry-run","repositories":[{"repository":"owner/name",
  "never_touch":["runner-x"],
  "runners":[{"runner":"runner-a","machine":"node-a","labels":["checks","pure"],
    "limits":{"open_swap_pct_at_most":100}}]}]}
```

`machine` is the node's machine id. `limits` is optional, and so is each of its
keys:

| Key | Default |
| --- | --- |
| `close_load_per_core_above` | 3.0 |
| `close_swap_pct_above` | 90 |
| `close_swap_load_per_core_above` | 1.5 |
| `close_free_disk_gib_below` | 15 |
| `open_load_per_core_below` | 1.5 |
| `open_swap_pct_at_most` | 90 |
| `open_free_disk_gib_above` | 20 |

`never_touch` names runners that must not be listed under `runners`. The dry run
does nothing else with it.

The file is refused for:

- an unknown key anywhere (names match exactly, letter case included);
- `v` other than 1, or `mode` other than `dry-run`;
- a repository that is not `owner/name`, or is listed twice (letter case
  ignored; two repositories that would share a record name count as twice);
- a runner listed twice in one repository, or also in its `never_touch`;
- an empty runner list, runner name, machine or label list, or an empty label;
- a repeated label;
- a limit that is not a finite number or is negative.

A file that is refused, cannot be read, is not a regular file or is over 1 MiB
logs one ERROR naming the first fault. The feature stays off, and the hub starts
and serves as usual.

## Figures of a machine

| Figure | From the heartbeat |
| --- | --- |
| load per core | `host_load.load5` / `host_load.ncpu` |
| swap % | `host_memory.swap_used_mb` / `host_memory.swap_total_mb` × 100; 0 when the total is 0 |
| free disk, GiB | `host_disk.free_bytes` / 2^30 ([host disk record](host-disk.md)) |

A machine's figures are usable only when all three can be computed, the machine
is connected, its last heartbeat is at most 2 minutes old and its disk reading
arrived at most 5 minutes ago. `host_load` and `host_memory` are replaced by
every heartbeat, so one that omits them makes the figures unusable. The hub
keeps the last disk reading when a heartbeat omits `host_disk`, so that reading
has its own age.

## Decision

For one runner and label, the first matching row:

| # | Figures and seat | Answer |
| --- | --- | --- |
| 1 | figures not usable | `keep` (reason `no_figures`), hold count cleared |
| 2 | seat open, and: load > close load, or (swap > close swap and load > close swap load), or disk < close disk | `close` |
| 3 | seat closed, load < open load and swap ≤ open swap and disk > open disk | `open` |
| 4 | anything else | `keep`, hold count cleared |

A seat with no recorded state starts open.

**Hold.** A `close` or `open` takes effect in the pass in which the same answer
has come three passes in a row. After an effect the count starts again.

**Floor.** Per repository and label, at least one seat with usable figures stays
open. When the changes of a pass would leave none, one seat stays: the lowest
load per core, then lower swap, more free disk, runner name. It is picked among
the open seats, which is then not closed, even when a closed seat has a lower
load. When no usable seat is open, it is picked among them all and opens at once,
without the hold. Its reason is `floor`. A seat the floor kept open closes in the
first pass the floor allows, if its answer is still `close`. Seats without usable
figures do not count and are not changed; when no runner has usable figures
nothing changes.

Passes are 60 seconds apart on the hub's clock. A pass that comes late counts
once. The rule itself (`decideRunnerSeats`) does no I/O and reads no clock.

## Record

Each change that takes effect logs one INFO line, `ci runner seat changed`, with
`repository`, `runner`, `label`, `seat` (`open` or `closed`), `reason`,
`load_per_core`, `swap_pct`, `free_disk_gib` and `mode=dry-run`.

The hub keeps one handoffkeep document per repository and UTC date,
`ops/runner-seats/<owner>--<name>/<YYYY-MM-DD>`, kind `note`:

```json
{"v":1,"mode":"dry-run","at":"2026-11-18T12:04:00Z","seats":[
  {"runner":"runner-a","machine":"node-a","label":"checks","open":false,
   "since":"2026-11-18T12:04:00Z","reason":"load",
   "figures":{"load_per_core":4,"swap_pct":0,"free_disk_gib":100}}],
 "changes":[
  {"time":"2026-11-18T12:04:00Z","runner":"runner-a","label":"checks","open":false,
   "reason":"load","figures":{"load_per_core":4,"swap_pct":0,"free_disk_gib":100}}],
 "changes_cut":0}
```

- `seats` lists every configured runner and label in the settings' order, as of
  the date's last pass. `since` is when the seat last opened or closed, and
  `figures` is `null` when the machine's figures are not usable.
- `reason` is that pass's answer, so an open seat reads `load` while the hold
  counts. It is `no_figures`, `floor`, `keep`, `recovered` (the open row), or the
  close conditions that hold, joined by commas: `load`, `swap`, `disk`. In a
  change it is the reason of the pass in which the change took effect.
- `changes` are oldest first, at most 500; when more came, the newest 500 stay
  and `changes_cut` counts the rest.

The hub writes a date when a change took effect since its last write, and
otherwise once per clock hour, never more than once a minute. A date that ended
is written once more when it still owes changes. A write runs apart from the
passes, so a slow handoffkeep delays no decision, heartbeat or placement. A
failed write logs one WARN per failure streak of the repository and is tried
again at the next pass; decisions go on.

At start the hub reads today's document, or yesterday's when there is none, and
takes each configured seat's `open` and `since` from it; today's `changes` are
kept and appended to. Until that read has an answer for every repository (found,
or handoffkeep says missing) no pass runs, and a failed read is tried again each
minute. A body that is not a `v` 1 record counts as missing and logs one WARN.

The hold counts are not stored, so they start again after a restart. A restart
also loses changes that no write has carried. The first pass after a start
usually comes before the nodes have reconnected, so the write it makes often has
`null` figures.

## Not decided here

- No label is written, on GitHub or anywhere else.
- The load is the 5-minute one.
