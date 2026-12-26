# Restarting a node daemon without losing work

Applies to `panewire daemon` on a fleet node. Hub restarts are a different
runbook (`docs/hub-postgres.md`). Part of the uninterrupted-deploys work
(hk 4361, slice R3).

## What a stop does

`SIGTERM` (systemd stop, `launchctl kickstart -k`) calls `Daemon.Stop`, which:

1. **Drains.** It refuses new `job.spawn` messages (the hub replays them to the
   restarted node; no journal row is claimed) and waits, up to 30 seconds
   (`defaultStopDrain`), for the work already in flight: a spawn launch with its
   brief and result upload, a relay injection into a pane, a node command such
   as `job.done` that uploads a result, and the queued events for the hub.
2. **Cancels** the node's loops and closes the store, as before.

An idle node stops in microseconds. Work that outlasts the bound is not lost:
see the next section.

## What a start does

A start checks the spawn journal first. If the journal fails to open, which a
loaded host can cause by missing the 5-second SQLite limit, the node retries the
open itself: 5 s, doubling to 60 s. It re-arms watchers, settles rows and dials
the hub only after the open succeeds. The first failure logs the usual WARN with
`; retrying`, later ones at most every 10 minutes, and one INFO records the tries
and elapsed time after a success. The other refusals (a retired `runtug_path`,
no state directory, a legacy journal beside `spawn.json`) still end startup at
once, because they need a person (`hub_spawn_node.go`,
`awaitSpawnJournalAtStart`).

- **Settles `executing` spawn journal rows** (`hub_spawn_settle.go`). A row is
  `executing` while a node process runs the spawn; a restart leaves it behind.
  The new process reads the job's local `job.spawned` record and asks herdr
  for both the agent list and the pane list:
  - the recorded pane is an agent of the spawn's name: the spawn **landed**; the
    row completes with a success result and the job's receipt (including
    `lane_unregistered`), and the hub's replay is answered at once;
  - the recorded pane is in neither list, or its id now names another agent:
    the row completes **lost** (`error: "spawn_failed"`, tail `lost: pane_gone`);
  - no record and no agent or pane bearing the spawn's label: `lost:
    no_pane_launched`. Neither lost answer is retryable;
  - anything unproven stays `executing`, the replay answers `unknown`, and the
    hub's own pane read and orphan rule decide: a pane only in the pane list, a
    label match without a record (labels are not job-unique), herdr or the pane
    list unreadable. The pass repeats every 30 seconds.

  A spawn cut off after `tab create` and before the brief never wrote
  `job.spawned`, but the launch wrote two earlier records (hk 9755):
  `job.pane_opened` right after the create answered with the pane id, and
  `job.brief_submitting` right before the first call that can type the brief,
  each bound to the attempt by its `node_request_id`. With no `job.spawned`
  for this request the settle reads them. A record of another request never
  counts in either direction.
  - Any `job.brief_submitting` of this request, newest or not, means the brief
    may be running (hk 9780): nothing is closed and the label rules above are
    never used. This request's recorded pane gone from both lists ends the row
    **lost** as `pane_gone`; in every other case it stays `executing`;
  - neither record of this request: as without the records, above;
  - `job.pane_opened` alone, and the recorded pane is in neither list: **lost**
    as `pane_gone`, as for a `job.spawned` pane;
  - `job.pane_opened` alone, and the recorded pane is present: the node closes
    it and the row completes **lost** (`tail lost: cut_off_before_brief`), not
    retryable, only when all of these hold:
    - the node clock is less than 10 minutes past the time that event records
      (`created_at`). Later, or with no readable time, or a time ahead of the
      node clock, nothing is closed (hk 9780): someone may have used the pane;
    - the job's ledger read whole: the events directory listed and every event
      file read within the size bound and decoded, since a skipped one could be
      this request's `job.brief_submitting`. A name starting with `.` is the
      ledger writer's unpublished temporary file, not an event file: it is not
      read (hk 9773). Only closing needs this; a
      recorded pane already gone still ends the row `pane_gone`;
    - the pane is proven the spawn's own — the proof a killed agent start
      uses: tab and pane still match, no working agent, the same state on two
      reads across the settle. Here an agent row with an empty name also counts
      when the `job.pane_opened` record's `kind` is `devin` or `cmd`, the row's
      kind is the same and it passes every other check (not focused, cwd,
      status): those panes are named only once the agent is idle (hk 9773). A
      label match alone never proves it.

    The close is `herdr pane close` of that pane, never of its tab, so a pane
    someone added to the tab survives (hk 9780). When any condition fails,
    herdr is unreadable or the close fails, the row stays `executing` for the
    next pass. A pane left open past the 10 minutes is the operator's to close;
    the next pass then ends the row `pane_gone`, as it does when the process
    died between the close and the completion.
- **Re-arms completion watchers** for live jobs, as before.

## The watcher must survive the stop

`panewire _watch JOB` records a job's result. It already starts in its own
session (`Setsid`), which protects it from a signal to the daemon's process
group. The service manager must not kill it either:

| Host | Setting | File |
|---|---|---|
| Linux, systemd | `KillMode=process` (`mixed` is not enough: it SIGKILLs the cgroup's leftovers after the main process exits) | `deploy/panewired.service` |
| macOS, launchd | `AbandonProcessGroup` true | `deploy/dev.panewire.panewired.plist` |

`TimeoutStopSec` / `ExitTimeOut` are 60 seconds, above the 30-second drain.
Install the file, `systemctl daemon-reload` (Linux) or reload the plist
(macOS), and restart once: the first restart after a unit change still runs
under the old settings.

## Rollout wait, before and after

Before: a rollout waited per node for executing spawns (up to 11 minutes) and
for live reviewer jobs (up to 15 minutes since v0.0.295), because a restart
killed the watchers and orphaned the journal rows.

After: a restart needs no wait for live work. Measured on the test harness
(`TestStopDrain*`, `go test -v`): an idle stop is under 10 µs; a stop with a
two-second upload in flight takes two seconds and the upload completes; the
bound is 30 seconds. The rollout step that waits for live jobs can be removed
once the unit or plist above is installed on the host.

What remains outside this slice: hub-side behaviour during its own restart
(R2, hk 4363), callers retrying across it (R1, hk 4362), restarting only the
component that changed (R0, hk 4365), and the rollout tool itself, which is not
in this repository. A spawn cut off past the 30-second bound ends `landed` or
`lost` as above, not delayed to the request deadline.

## The stderr log

On macOS, launchd opens the node's stderr on `~/Library/Logs/panewired.error.log`
(`StandardErrorPath` in `deploy/dev.panewire.panewired.plist`). The node,
its children and its detached `panewire _watch` processes share that file.
Nothing else shortens it, so the node does: at start and then once an hour
(`node_log_bound.go`), it checks its own descriptor 2. When that is a regular
file opened with `O_APPEND` and larger than 64 MiB, the last 64 MiB, starting
at the next line start, are copied to `<path>.1` beside it, and the live file
is truncated to 0. So at most about 128 MiB of stderr stay per node: the live
file and `<path>.1`. A second cut replaces `<path>.1`; there is no `.2`.

- The live file begins with one INFO line, `node log rotated`, with
  `bytes_before`, `bytes_kept` and `name` (the `<base>.1` file).
- A stderr that is not a regular file (a journal, a pipe, a terminal) is never
  touched. A regular file over the ceiling without `O_APPEND` gets one WARN per
  process and is not touched.
- A failed copy (for example a full disk) truncates nothing, removes its
  temporary file, logs one WARN, and the next hourly check tries again. Lines
  another process writes between the copy and the truncate can be lost.
- On Linux the node writes to journald and has no such file; this section does
  not apply there.
