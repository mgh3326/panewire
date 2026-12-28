# Hub drain on SIGTERM

This page is the contract for how the hub stops and how a node comes back.
It is part of operator decision 182 (deploys that do not interrupt work),
slice R2. Callers that retry (R1) and node-side stop and settle (R3) are
separate pages and slices.

## What the hub does on SIGTERM (or SIGINT)

1. **Stop taking new work.** From the signal on, every new HTTP request except
   `GET /healthz` gets `503` with `Retry-After: 1` and this body:

   ```json
   {"error":"hub_draining","retry":true,"fix":"retry in a few seconds; the hub is restarting"}
   ```

   This covers new spawn submissions (`POST /v1/spawns`, `POST /v1/spawn`), new
   long polls (`GET /v1/inbox/wait`) and a new node or event socket
   (`/v1/agent`, `/v1/events`). Nothing is recorded for a refused request, so
   the restarted hub accepts the same request, with the same request id, as a
   first one. `/healthz` keeps its pinned body.
2. **End long polls.** A `GET /v1/inbox/wait` already blocked is answered at once
   with the same `503 hub_draining` body, instead of being held until the
   process exits.
3. **Finish work in flight.** A request that began before the signal runs to its
   answer. So does a spawn dispatch a worker already started: the node's result
   still arrives, because the node socket stays open. The spawn coordinator
   starts no new dispatch; a spawn still queued stays `accepted` in the durable
   store for the next hub.
4. **Bound the wait.** Work still running after `hubDrainTimeout` (20 s,
   `hub_drain.go`) is cut. A spawn dispatch cut here resumes on the next hub from
   its durable row and is replayed to the same node under the same request id
   ([hub-spawn-operations.md](hub-spawn-operations.md)). A second SIGTERM or
   SIGINT ends the process at once.
5. **Tell the nodes.** When the work is done, or the wait is spent, the hub sends
   each connected node `{"type":"redial"}` and closes its socket with status
   1001 (going away). Only then do the listeners close and the process exit.

### systemd

The unit must let the drain finish before systemd sends SIGKILL:

| Setting | Value | Why |
|---|---|---|
| `KillSignal` | `SIGTERM` (the default) | the drain starts on it |
| `TimeoutStopSec` | **45 s** at least | 20 s drain, 1 s node close, 2 s listener close, then the store close and flush (about 20 s of margin) |
| `KillMode` | `mixed` when the main process is a wrapper that forwards SIGTERM and waits for the hub to exit; else the default | see below |
| `Restart` | `always` | unchanged |

The hub must get one SIGTERM. With the default `KillMode=control-group` systemd
signals every process of the unit. When the main process is a wrapper that also
passes signals on (a secrets CLI, for example), the hub gets two, and the second
ends it at once: work in flight is cut and the stop checkpoint is not written.
`panewire hub ready` then answers HTTP 503 for the whole life of the next hub,
because it cannot tell which nodes were connected before the stop.

`KillMode=mixed` signals the main process only, and sends SIGKILL to the rest of
the unit once that process is gone. It is right only for a wrapper that forwards
SIGTERM **and** waits for the hub to exit. A wrapper that does not forward, or
that exits first, gets the hub killed with no drain and no checkpoint. Keep the
default when the wrapper does not forward, when it `exec`s the hub, or when the
unit runs the hub directly. A wrapper that exits first must be fixed: neither
setting is safe with it.

To repair a hub that answers 503 this way, correct the unit first. Then:

- **`hub ready` without an operation:** check that every expected node is
  connected again, then stop and start the hub cleanly once. The new checkpoint
  holds only nodes connected to the hub in the ten minutes before that stop, so
  a node that has not come back is not checked.
- **An operation in progress:** a restart does not repair it. The operation is
  bound to the instance that ended without a checkpoint, so `hub pin-stop` and
  `hub ready --operation` keep failing for that operation ID, and replay and
  recover keep the ID. If the failed dump hook blocked the start, start the
  incumbent by hand. Restart it cleanly once, then deploy again under a new
  operation ID.

## A stale node socket

A node that sends no heartbeat for `StaleAfter` (30 s) is marked `stale` by the
sweep. At that moment the hub also wakes every spawn waiter bound to that
node's socket, as a disconnect does. The spawn operation is requeued at once
and does not wait for its deadline. If the node answers later, the replay
reaches it with the same request id.

## What a node does

- On `{"type":"redial"}` the node ends its session and dials again at once.
- When a session that was up ends for any reason, the node retries on a fast
  schedule for the next two minutes (`hubRedialFastWindow`, `hub_redial.go`):
  the first retry after a random pause of 0 to 250 ms, then a pause of 0.5 to
  1.5 s (the one-second `hubRedialFastDelay`, jittered) between tries. After
  the window the ordinary back-off (1 s doubling to 60 s) applies again.
- A node that has never connected keeps the ordinary back-off.
- A node from before this change drops the unknown `redial` message with its
  usual log line and reconnects on the socket close. A hub from before this
  change never sends it.

## Not covered here

Caller-side retry (R1), the node's own stop, settle and detached watcher (R3)
and a release that names the component that changed (R0). A caller without R1
sees the `503 hub_draining` answer once per attempt.

## shiftgate hooks for the hub

On oci, configure these hooks for the `opc` user with the host's panewire
credentials. Shiftgate replaces `{candidate}` with the absolute path of the
versioned binary, `{tag}` with the release tag, `{op_id}` with the persisted
operation ID, and `{phase}` with `forward` or `rollback`. Replay and recover
keep the original operation ID. In the YAML below, replace
`/<opc-home>` with the absolute home directory of the deployment user before
installing the configuration.

Use these operation arguments once hk 7745 is live and both sides of the
handoff are installed. First bootstrap by hand with a release that supports
operation checkpoints, including on the incumbent Shiftgate would restore.
Install the updated script and the operation-capable hook CLI before enabling
follow. Hand rollouts can continue to invoke the dump with just the tag and
the gate and ready commands without operation arguments.

```yaml
preflight:
  - ["{candidate}", "catalog", "list"]
  - ["{candidate}", "plan", "--grade", "B", "--t", "T2", "--role", "implementer", "--json"]
gate: ["/usr/local/bin/panewire", "hub", "restart-gate", "--json", "--operation", "{op_id}"]
before_start:
  - ["/<opc-home>/panewire-hub/bin/predeploy-dump.sh", "{tag}", "{op_id}"]
ready: ["/usr/local/bin/panewire", "hub", "ready", "--timeout", "3m", "--operation", "{op_id}", "--phase", "{phase}"]
after_ready: ["/<opc-home>/panewire-hub/bin/postdeploy-errors.sh", "{tag}"]
health: ["/usr/bin/curl", "-fsS", "http://127.0.0.1:9377/healthz"]
```

- H2 runs both candidate commands before install.
- H3 and H4 check the current hub's spawn operations and job index before stop.
  Shiftgate currently runs the same `gate` hook from the YAML above for both
  checks, under the host lock, with `{phase}` set to `forward`. The hook
  passes no `--phase`, so both calls use the default `locked` phase and the
  early `go` still captures the incumbent's instance ID. A hub older than this
  change also ignores `phase` and captures on an early call, so the incumbent
  must run a release that reads `phase` before the read-only claim holds.
  Until Shiftgate ships a distinct early-gate hook that runs
  `panewire hub restart-gate --json --operation {op_id} --phase early`
  (tracked in hk 9583), treat both calls as `locked` and do not rely on the
  early check being read-only: a hub restart between the two checks of one
  operation can still make the authoritative check return 503 `cannot capture
  running instance`. Once that hook ships, the early step passes `--phase early`
  and is read-only, while `gate` stays unchanged at its default `locked` phase
  and captures the incumbent's instance ID under the lock; that binding is
  immutable. After a hub restart, the gate returns
  exit 3 with reason `nodes_unreported` until every connected node has
  reported active jobs. Exit 0 returns
  `"decision":"go"`. Exit 3 returns `"decision":"wait"` with
  `executing_spawns` and `live_reviewers`. Spawn entries include request ID,
  job, host, state, and deadline. Reviewer entries include job, host, and age
  in seconds. Reviewer jobs active for more than 15 minutes appear in
  `overdue_reviewer` and permit a restart if there are no other blockers.
  A reviewer without a start timestamp blocks and has a null age. A newly
  accepted spawn or a reviewer first reported after the check can race the
  stop. A node unwinding a spawn past its hub deadline and launches through
  the legacy direct-spawn endpoint are outside this check.
- H5 runs after stop and before start, under the host lock. The successful
  restart gate captures the incumbent's instance ID. The dump hook first pins
  that instance's committed cohort. A missing checkpoint blocks the start,
  and a committed empty cohort is valid. The hook uses the `panewire` binary
  on its PATH for `hub pin-stop` and injects `PANEWIRE_HUB_DATABASE_URL` from
  `/panewire-hub` for a remote store. Use the same store URL as the hub.
  For a SQLite hub, the hook opens the local inbox at
  `~/panewire-hub/var/hub-inbox.sqlite3`.
- Migration `0059` widens the MySQL `hub_stop_checkpoints.cohort` column when
  the new binary starts, which is after H5. An incumbent without `0059` cannot
  store a cohort above 65,535 bytes of JSON (993 machine ids of 63 bytes), so
  on such a hub the pin fails, the hook stops before its dump and the new binary
  never starts. Widen the column first, while the incumbent runs: take a backup
  with the one-argument `predeploy-dump.sh <tag>` and verify it, run the `ALTER`
  statement in `hub_mysql_migrations/0059_hub_stop_checkpoint_cohort_mediumtext.sql`
  on the hub database, then deploy as usual. The incumbent writes the wider
  column unchanged, and `0059` then only records itself. A smaller hub needs no
  extra step.
- For operation `<op_id>`, the immutable recovery set is
  `~/panewire-hub/var/pre-op-<op_id>/`. Its manifest records the operation,
  tag, inbox presence and checksums for `mysql.sql.gz` and, when present,
  `inbox.sqlite3`. Install `sqlite3` and `shasum` on the host. SQLite's
  `.backup` includes committed WAL entries. Replaying the same operation
  validates and reuses its set. A new operation, even for the same tag,
  writes a separate set. Keep the set and pinned checkpoint through
  finalization, rollback verification and recovery. Rollback restores the
  previous binary on the additive schema. Use the set identified by the
  pending operation if an operator needs a store restore.
- With one argument, the dump still writes `var/pre-<tag>.mysql.sql.gz`
  and, when present, `var/hub-inbox.sqlite3.pre-<tag>`. The first validated
  dump is kept at `var/pre-<tag>.first.mysql.sql.gz`.
- H6 restores the installed candidate's SELinux file context with
  `/usr/sbin/restorecon` on the candidate's absolute path.
- H8 and H9 run once after start. The ready hook requires six consecutive
  successful checks of the local health endpoint, spaced five seconds apart,
  an `ADMITTED` placement plan, and current sessions for the nodes connected
  in the ten minutes before the previous stop. Graceful shutdown records that
  cohort in the hub store before it redials the nodes. The inclusive
  ten-minute window measures the last end of a connected interval, capped
  by freshness. Forward and rollback readiness both read the operation's
  pinned cohort and require a readable store at the final session check.
  The no-operation path retains its bootstrap and previous-stop behavior.
  Shiftgate runs the health hook at each interval of the window.
- H10 runs as `after_ready` immediately after `panewire hub ready` passes
  and before the health window begins. The hook waits 20 seconds, then counts
  journal lines containing ` ERROR ` since the current `panewire-hub` activation.
  It appends the count, release tag, and UTC observation time to
  `~/panewire-hub/var/postdeploy-errors.log`. The `opc` user needs
  read access to the unit journal. Any recorded count returns exit 0.
  A journal read or log write failure surfaces as a shiftgate warning.

Both hub commands use `PANEWIRE_HUB_URL`, `PANEWIRE_HUB_TOKEN_ENV`, and
optional `PANEWIRE_HUB_CF_ENV`. The hook binary at `/usr/local/bin/panewire`
must include operation-aware `hub ready`, `hub restart-gate`, and
`hub pin-stop`. The ready command exits 0 on success, 3 on timeout
with missing conditions, 1 on a read failure, and 2 for invalid usage.
Use `--json` to read the `ready` boolean and `missing` array.
