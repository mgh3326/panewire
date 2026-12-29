# Job dir TTL

A job directory under `~/work/herdr-inbox/jobs/<job>` is scratch once hk holds
the job's end and everything the directory recorded. The job dir TTL deletes
such a directory after nothing has written to it for the TTL (72 h by
default). It is the pass in `internal/fleet/job_dir_ttl.go` (hk 3624).

## The contract it keeps: a job dir means a fleet job

mergewake's reap (`internal/reap/reap.go`) and the node's `pane.capture`
(`node_command.go`) treat a pane whose job directory is missing as *not a
fleet job*, and then never close that pane. So the TTL never deletes the
directory of a job whose pane may still exist: condition (c) below waits until
herdr lists no pane of the job, and any doubt about the pane keeps the
directory. With that gate neither mergewake nor the node needs a change.

## Opt-ins

The pass is a dry run unless one of these asks it to delete:

| Where | How | Default |
| --- | --- | --- |
| CLI | `panewire reap --apply --expire-job-dirs [--job ID[,ID]]` | off; a plain `reap --apply` never deletes a dir |
| Node daemon | `[reap] job_dir_ttl = "72h"` in the node's hosts config ([config](config.md#reap)) | unset: the TTL loop deletes nothing |

`panewire reap --expire-job-dirs` without `--apply` is the dry run. The CLI
uses `[reap] job_dir_ttl` when it is set, else 72 h. The node runs the pass
on its own hourly loop — whether or not `--task-pane-sweep-interval` is on —
and only while the key is set, so a deploy changes nothing until
panewire-design sets it. A value under 24 h, or one that does not parse, is a
config error.
`--expire-job-dirs` takes no `--lane` (a usage error): the pass has no lane
filter, so limit it with `--job`.

**Rollout order.** Set `[reap] job_dir_ttl` only after every host that reads
that hosts config runs a binary with this change. An older binary refuses
the unknown `[reap]` table: the whole config fails to load there, and that
node's sweep loop stops.

## Dry-run output

One line per directory, then a summary:

```text
job=j1 action=delete reason=confirmed bytes=1503
job=scratch action=keep reason=not-a-job bytes=13
job-dir-ttl apply=false ttl=72h0m0s delete=1 keep=1 bytes=1503 reasons=confirmed:1,not-a-job:1
```

`bytes` on the summary is what the deletes free (or, in a dry run, would
free). An apply pass prints the same lines; a directory the locked re-check
keeps shows the re-check's reason.

The node's loop prints no lines, so its pass logs one `job dir ttl pass` line
instead, with `keep_reasons` counting the kept dirs per reason (hk 7214):

```text
level=INFO msg="job dir ttl pass" apply=true delete=0 keep=2 bytes=0 keep_reasons=not-a-job:1,too-young:1 archived=0
```

The reasons are the closed set the gate below names, plus `report-refused` from
the upload step, so the field is bounded. `archived` counts the files this pass
uploaded that a read of hk then confirmed.

## Upload before the gate (hk 10971)

Only the node's apply pass uploads. The CLI pass (with or without `--apply`),
the at-end pass and every dry run send nothing.

**Which directories.** One the gate keeps as `report-unconfirmed`,
`report-sha-mismatch` or `result-unconfirmed`. Those come after every earlier
condition, so nothing is sent from a directory that is young, watched,
protected, live, not a job, or whose job has not ended, nor from one kept as
`report-path-unreadable`. Evidence does not decide whether a file is sent: the
evidence gate runs after the upload and still keeps the directory. The
directory is judged once more, with a fresh pane list, right before its files
are read, and each send first looks at the directory again: one that changed
since (a job respawned in it writes there) sends nothing more in this pass.

**What is sent**, each file by its exact bytes:

- every report file the gate checks (below) that hk does not confirm, published
  as `done` publishes it, to `reports/<job>/sha256/<sha256>.md`. A legacy
  basename key that holds other bytes does not stop it; a content-addressed key
  that does is left (`report-sha-mismatch`);
- `findings.json` and `result.json`, when the job record's `result` is empty, to
  `reports/<job>/files/<name>/sha256/<sha256>.json` (`<name>` is the file name),
  kind `report`, with the job and task a report carries. A key that already
  holds a document is never written again.

Only a regular file is sent: no symlink anywhere in its path, at most 32 MiB,
and still the bytes that were hashed. A file that is not UTF-8 is not sent when
it would go inline, because a document body is text and hk would store other
bytes. Any other file keeps the directory and is left as it is.

**Then the gate judges the directory again**, and requires what it required
before. A file is confirmed only by a read of hk after the upload, never by the
upload's answer, and the locked re-check before a delete reads the bytes again.
No lock is held while a file is read and sent; one file that fails does not
stop the others.

**Draft receipt.** A top-level `report.draft.md` of a job with `events/` that no
`job.completed` announced also needs `job.report_published` (`archived: true`).
The pass writes it, after the directory's last send, under the job's operation
lock and after a re-check that the gate still reaches the artifacts, the draft holds the same bytes and hk holds
them. It does not restart the quiet period. A draft that hk already holds gets
the receipt with no second upload. An announced draft needs none, and no other
file gets one: hk's document is the proof. A hub-side or submitter-side
directory and a leftover never gain an event from the upload.

**Refusals and limits.** A 4xx answer to an upload, other than 408 and 429, is
hk refusing the content (the secret guard, the document size bound of 512 KiB
for a result file). A 401 or 403 on the upload counts too, so a credential that
reads but cannot write is remembered until the node restarts. The path and sha256 are remembered while the process lives
and are not sent again, the directory is listed as `report-refused` (for a
result file too), and one WARN names the job, the file name and the status,
never the content or hk's message. A changed file is new bytes and is sent. Any
other failure is tried again in the next pass. A pass makes at most 200
uploads; the rest wait for the next pass, and a cancelled pass stops between
files.

## Kept listing (hk 10937)

Every node TTL pass that runs also lists the folders it kept, so which folder
is kept, why, and how large it is can be read without a dry run on the host.
The pass builds the listing as its last step (`JobDirTTL.Listing`,
`internal/fleet/job_dir_listing.go`); the CLI and the at-end pass build none.

**Where.** The node writes one hk document per host, kind `note`, at the key
`ops/job-dirs/<machine id>`, with no job and no date. Each write replaces the
last. The machine id is the one the node registers with the hub under.

**When.** After an hourly TTL pass has returned, with none of the pass's
locks and not the node's one-acting-command lock held, the node writes when
it has not yet written in this process, or 24 h have passed since its last
successful write, on the node's clock. The write has a 30 s timeout. A failed
write logs one WARN per failure streak (the reason kind only, never the error
text) and the next hourly pass tries again. A failed write never delays,
stops or changes the pass, and the pass's own log line is the same.

**Body.** One JSON object:

```text
{"v":1,"at":"<RFC3339 UTC>","machine":"…","root":"…","ttl":"24h0m0s",
 "kept":N,"kept_bytes":N,"deleted":N,"deleted_bytes":N,
 "reasons":{"<reason>":{"count":N,"bytes":N}},"rows_cut":N,
 "rows":[{"name":"…","reason":"…","bytes":N|null,"newest":"<RFC3339 UTC>"|null,"owner":"<lane>"}]}
```

- `kept`, `kept_bytes` and `reasons` count every kept folder. `kept_bytes`
  and a reason's `bytes` sum only the folders whose shape was read.
- `deleted` and `deleted_bytes` are this pass's own deletes (in a dry run,
  the ones it would make).
- `rows` lists each kept folder, sorted by `bytes` largest first, a null last,
  then by name. At most 2,000 rows are listed; `rows_cut` counts the rest.
- `bytes` and `newest` come from the shape the gate read. A plain folder the
  gate keeps before it reads a shape (`invalid-id`, `tombstone`) is measured
  once with the same read-only helper. A symlink or a folder outside the root
  is never followed or read: both are `null`. A shape that could not be read
  is `null`, never `0`. `newest` is also `null` for a folder with no activity
  time.
- `owner` is the owner lane of the job's own spawn receipt (`job.spawned`
  `owner_lane`) or of its submission (`--owner`) when the gate already read one;
  otherwise `""`. No extra hk, hub or herdr read is made for it.

The listing changes no verdict: the gate's order and reasons are those in the
table above.

## The delete gate

Every condition is required; the first that fails names the reason the
directory is kept. Any read error or doubt keeps it.

| | Condition | Kept as |
| --- | --- | --- |
| path | A plain directory directly under the jobs root, named a valid job id. A symlink whose real path leaves the root, or any other symlink, is never followed. A `.expiring-*` tombstone (below) is listed and never touched. | `outside-root`, `symlink`, `invalid-id`, `unreadable`, `tombstone` |
| kind | It has `events/` (a job that ran here — or a hub-side placement dir, below), or `submission.json` and no `events/` (a submitter-side dir, below), or neither and an hk record for its job (a leftover, below). Anything else — lead scratch, a consult folder — is not a job. | `not-a-job`, `events-unreadable`, `submission-unreadable`, `submission-mismatch` |
| (a) | The job is not `--keep`, and no completion watcher holds it (`watchActive`). | `protected`, `watcher-active` |
| (d) | The newest activity file mtime and event time under it are at least the TTL old. Archived-report receipts and lock mtimes are metadata, not activity. | `too-young` |
| (c) | In the herdr session the receipt recorded, `herdr pane list` (the full inventory, plain shells included) names no pane with the job's recorded pane id or label, and neither does `herdr agent list`. The agent list alone never proves a pane gone: a shell pane whose agent exited is only in the pane list. A job that recorded neither a pane nor a label, a receipt that names no `herdr_session` (one from before it was recorded), or a list that cannot be read keeps it. A pane list answer that carries an error (an `error` member or `"ok":false`), or any row that is not an object with a pane id (`null`, `{}`), cannot be read. Only the pane list is read that strictly; the agent list still vetoes. The agent list is decoded leniently: an `error` member is ignored, and any decoded agent with the job's pane id or label keeps the directory (`pane-live`), even beside an `error` member. `"agents": null`, a `null` row and a `{}` row read as no agent. An agent answer with no `agents` key, or malformed JSON, cannot be decoded and keeps the directory (`pane-unreadable`). A hub-side dir skips this check: the job never ran here, so no pane of it can be in this host's herdr. | `pane-live`, `pane-unknown`, `pane-session-unknown`, `pane-unreadable` |
| (b) | The hk job record is `completed` or `lost` — `failed` or `refused` too for a hub-side dir. `escalated` and every live state keep it. A hub-side dir hk holds no record for goes once it is past the TTL (condition (d) already ran): the placement never became a claimed job. | `hk-not-terminal`, `hk-missing`, `hk-unreadable` |
| (e) | hk confirms every artifact in the directory (below). | `report-…`, `result-unconfirmed`, `hk-unreadable`, `evidence-unconfirmed`, `evidence-unclassified` |
| (f) | The directory holds no git work copy and no work file ([below](#work-copies-and-work-files-hk-11784)). | `work-copy`, `work-files` |

hk confirms an artifact when:

- **a report** — every top-level `report*.md` (the `-rN` rounds included),
  and every report path the spawn receipt (`--report`), a completion
  (`done`/`escalate`) or the submission recorded, when it lies in the
  directory and exists: hk holds a document at the key `done` publishes the
  local bytes to, `reports/<job>/sha256/<sha256>.md`, whose `sha256` equals
  the local bytes', else at the legacy key `reports/<job>/<basename>` (a
  report published before keys were content-addressed). The job record's pin
  does not matter, so a report published but never pinned is confirmed. A
  recorded path outside the directory (a
  parent job's) is not this pass's to delete and is skipped. A recorded
  path is judged by the file it really names: one that is not a string,
  not absolute, or not clean (`filepath.Clean` would change it: `..`, `.`,
  a doubled separator), and one whose symlinks resolve it to another path,
  keep the directory (`report-path-unreadable`). A missing file is resolved
  through its nearest existing parent. `link/../summary.md`, for one, names
  the file `..` reaches from where `link` points, not the cleaned
  `summary.md`. Only the resolved path is tested against the directory. A
  path recorded through the jobs root's own alias is read under the real
  root, which the pass resolves itself. A report `done` deleted after the pin
  (hk 3685) is not there to confirm and not a reason to keep: the check covers
  the files the directory still holds. An unannounced `report.draft.md` also
  requires its matching `job.report_published` receipt, so an interrupted
  archive whose document reached hk but whose receipt did not is retried;
- **`findings.json` or `result.json`**: the record's `result` is not empty, or
  hk holds a document at the file's own key,
  `reports/<job>/files/<name>/sha256/<sha256>.json`, whose `sha256` equals the
  local bytes' (`hk-unreadable` when hk cannot be read);
- **`pane-screen.txt`**: not confirmed. A leftover pane screen is an ordinary
  file of the dir: the pane sweep writes it only when hk did not store the
  screen, and the dir goes with the rest of its files once the other checks
  pass;
- **`evidence/**`, `final/**`**: the check `panewire artifacts sweep` makes
  before it deletes such a file — an artifact record of this job on this host
  lists the file with its local bytes and sha256, and the archive is
  drive-confirmed (or, under `local_delete_at = "uploaded"`, uploaded — for
  a final build only; evidence is mirror-required and waits for the drive).
  A file under `evidence/` or `final/` the policy gives no `evidence` or
  `final-build` class — a jobs root the policy's `herdr-inbox/jobs` root
  does not match, such as `/srv/jobs` — keeps the directory
  (`evidence-unclassified`), since its mirror requirement is unknown.

### Work copies and work files (hk 11784)

A finished job's directory that holds one of these is kept, whatever hk
confirms of it (operator decision 662):

- **a git work copy** (`work-copy`): an entry named `.git` (in any letter
  case), a directory or a regular file, anywhere in the directory, its top
  level included;
- **a work file** (`work-files`): a regular file anywhere in the directory,
  `evidence/` and `final/` included, whose name ends, in any letter case, in
  `.fbx`, `.blend`, `.glb`, `.zip`, `.patch` or `.diff`. That hk confirms
  such a file under `evidence/` does not change this.

A directory that holds both is named `work-copy`. A symlink is never followed
and does not count by its name.

Two exceptions apply to a top-level regular file named exactly
`abandoned-worktree.patch`:

- For any job, a header-only file records a clean worktree and does not count.
  The gate must read the whole file, at most 4096 bytes. The first line must
  start with `# panewire abandoned worktree ` (including the trailing space)
  and every line must be empty or start with `#`.
- For a job whose id starts with `mwr-`, the file never counts, whatever it
  contains. A tool writes it and can rebuild it.

This is the last condition: a directory an earlier one keeps is kept for that
reason, and its reports and results are still uploaded. It holds wherever the
gate decides — the node's pass, the at-end attempt, the CLI, the dry run and
the locked re-check before a delete. The lane that owns a `work-files`
directory can [dispose of it](#disposing-of-a-folder-the-gate-cannot-confirm-hk-10916),
and the node [tells that lane](#telling-the-owner-lane-hk-11787) that the
directory is there.

### Telling the owner lane (hk 11787)

Condition (f) keeps a directory for good, so the node says so, once. After each
of its hourly TTL passes it sends each owner lane one `lane.event` of type
`findings` for the folders that pass kept as `work-copy` or `work-files`. It
does this after the pass has returned, holding none of its locks, also in the
hours that write no [kept listing](#kept-listing-hk-10937). A dry run, the CLI
pass, the at-end attempt and a disposal send and record nothing.

- The message names the host and, for each folder, its name, the reason and
  its size in bytes. It says that nothing deletes these folders by itself. For
  `work-files` it says to copy what is still needed and gives the
  [dispose command](#disposing-of-a-folder-the-gate-cannot-confirm-hk-10916)
  with the lane and those folders (and `--no-owner` when one names no owner);
  for `work-copy`, which that command refuses, to push or move the work and
  then remove the copy.
- The lane is the listing's `owner`. A folder with none, or with the
  placeholder `default`, goes to the lane the stale-pane notice falls back to.
- A message names at most 20 folders, the largest first. The rest wait for the
  next pass.
- The record of a told folder is `<inbox root>/job-dir-told/<job>.json` (mode
  0600: the job, the reason and the time), outside the folder, so it is no
  activity there. It is written only after the send succeeded or was answered
  as a duplicate. A folder with a record is not told again, whatever its reason
  or contents become. A pass removes the record of a folder the jobs root no
  longer lists, and no other; a failed or incomplete listing removes none.
- The event id is made of the host, the lane and the set of folder names, so a
  node stopped between the send and the record does not tell twice.
- A failed send or record logs one warning for a streak of failing passes and
  is tried again after the next pass.

This changes nothing the pass decides, lists or deletes.

### Leftovers without `events/`

A dir with neither `events/` nor `submission.json` is a leftover when the job's
ledger is gone (hk 3685). It goes through this gate like any other dir, with
two differences. The hk job record is what proves the job ended: it must be
`completed` or `lost` (condition (b)); a dir hk holds no record for is
`not-a-job`, and a dir whose record read fails is `hk-unreadable`. And the
dir has no receipt, so its pane is taken from the record's `pane_id` and
`label` (hk 3700), with the herdr session this node runs in. The pane check (c)
then applies as for any job. A leftover whose record names no pane is kept as
`pane-unknown`, because its absence cannot be shown. The TTL age, the watcher
check (a), the `.panewire-operation.lock`, the tombstone and the dry run are
the same as for any other dir.

### Submitter-side dirs

A host that submits a spawn to the hub keeps `brief.md`, `spawn.out` and
`submission.json` under the job id, while the job runs, and keeps its events
and pane, on another node. Such a directory goes when the hk record of the
submission's job is `completed` or `lost`, or when hk never held the job and
the hub spawn operation (`GET /v1/spawns/<request>`) ended `failed`; in both
cases it must be at least the TTL old and pass (a) and (e). A hub that cannot
be read keeps it (`spawn-status-unreadable`). Its pane is not checked here:
it lives on the executing node, whose own directory for the job keeps the
contract.

The receipt's spawn arguments are read with the spawn flags retired since it
was written dropped — `--builder-family` and `--routing-role` (hk 4627). A
receipt is a frozen record, and the gate names the submitted job and its
report paths; it does not spawn. A flag that was never a spawn flag still
keeps the directory (`submission-unreadable`).

The receipt's `--report` is a recorded report path like any other. Its
`--report-relative` is relative to the jobs root of the node that ran the
job, and the same layout here names this directory: the pass records the
clean jobs root, `/` and the value as written, and judges that path as
above. It is never cleaned first, so a value that is absolute or not clean
keeps the directory (`report-path-unreadable`) at its place in the gate
order: a `.` or `..` segment, an empty segment (`s1//summary.md`), or a
trailing `/`. The check is by path segment, so `s1/report..md` and
`s1/.hidden/summary.md` are ordinary paths, and no hub charset or Windows
separator rule applies: `s1/sub\summary.md` names a file whose name holds a
backslash. An empty value records nothing. The locked re-check reads the
receipt again through the same code.

For a node job's relative report path in `job.completed`, the TTL pass resolves
it against the `cwd` in that attempt's `job.spawned` receipt before checking
the recorded path. It preserves the path components until validation, so a
`.` or `..` segment remains ambiguous and keeps the directory.

### Hub-side dirs

The hub's per-spawn app runs placement in its own jobs root and records
each decision as a `job.placement` event, then binds the spawn to a node
and stops: the job is claimed and run there, never here. The directory it
leaves holds `.wrk-events.lock` and `events/<n>-job.placement.json` — and
nothing else (hk 4670). A dir whose every event is `job.placement` is
hub-side; any other kind mixed in, a malformed artifact or an empty
`events/` keeps it as `events-unreadable`, as before.

A hub-side dir skips the pane check (c): the job never ran on this host,
so no pane of it can be in this host's herdr. The hk job record decides
instead: `completed`, `lost`, `failed` or `refused` deletes it
(`hub-terminal`), every other state keeps it (`hk-not-terminal`), and a
record hk does not hold deletes it once the dir is past the TTL
(`hub-no-record`) — the placement never became a claimed job. The age,
watcher, lock, tombstone and artifact checks are the same as for any
other dir; a hub-side dir with `evidence/` or `final/` files still needs
hk to confirm them, which it cannot without a task, so such a dir keeps.

### Directories that never expire

Some directories fail the gate on every pass, so the TTL never deletes
them. The lane that owns such a directory can dispose of it once
([below](#disposing-of-a-folder-the-gate-cannot-confirm-hk-10916)). Some of
the causes:

- A file hk refuses (`report-refused`), or one the upload step does not send
  (above) and nothing else publishes: `report-unconfirmed` or
  `result-unconfirmed`.

- A git work copy or a work file (condition (f)): `work-copy` or
  `work-files`.
- A receipt that records a label but no `herdr_session` (one from before the
  session was recorded): `pane-session-unknown`.
- A receipt that records neither a pane nor a label: `pane-unknown`.
- A recorded report path that goes through a symlink other than the jobs
  root's own alias: `report-path-unreadable`. On macOS, for one, a path
  recorded under `/tmp` when the jobs root is configured by its real path
  under `/private/tmp`. A report recorded under the jobs root's own alias
  is still accepted.

A submitter-side directory skips the pane check, so the first two never
apply to it.

## At job end

A job whose end the node records does not wait for the TTL (hk 3704). The
task pane sweep's reap writes `job.reaped` in `reapSweptPaneHeld`
(`internal/fleet/pane_sweep.go`), and right after that write queues the job's
dir (`queueEndedJobDir`, `internal/fleet/job_dir_end.go`). Each sweep pass
then makes one at-end attempt per queued dir (`expireEndedJobDirs`, called
from `pass` in `internal/fleet/pane_sweep.go`). The attempt is `ExpireEnded`,
the TTL pass's own `decide` and `expire`, with two differences:

- **no age wait**: the job ended just now, so (d) is skipped;
- **two more gates**, after the artifacts check and before (f): the job's own
  ledger holds `job.reaped` (`not-reaped`), and the relay owes the hub no row of the job
  (`relay-owed`, `relay-unknown` without a reader, `relay-unreadable` on an
  outbox error). The node's reader (`jobRelayOwed`, `node_pane_sweep.go`)
  walks the relay scan and asks the outbox for each row's state, with the key
  `relayEventForSend` sends. `job.reaped` is itself a relay row, so the first
  attempt almost always finds it owed. The retry on the later passes is what
  lets the relay catch up.

The pane check (c), the lock, the tombstone and the re-check are the TTL
pass's own, so a live pane still keeps the dir (`pane-live`). A queued dir
is dropped after `MinJobDirTTL` (24 h, the relay hold ceiling); from then the
TTL pass owns it. A queue lost to a restart leaves the dir to the TTL pass.
A sweeper with no relay reader queues nothing.

Both the at-end attempt and the hourly TTL pass require `[reap] job_dir_ttl`
to be set in the config loaded for that pass. If it is unset, the at-end
queue keeps eligible dirs for a later pass; setting the key resumes attempts
without restarting the node. The 24 h queue ceiling still applies while the
key is unset, after which the hourly TTL pass owns the dir.

The at-end delete runs on the node's sweeper only. `panewire reap` on the CLI
has no node outbox, so it never queues one and its dirs wait for the TTL.

## Deletion

Right before a delete the pass takes the job's `.panewire-operation.lock`
(the lock `panewire done` holds) without waiting, decides the whole gate
again with fresh herdr and hk reads. A held lock keeps the directory
(`locked`). Then, with every read done:

1. It takes a fresh inventory — file count, bytes, newest mtime and the set
   of relative paths — and compares it to the scan's. A change keeps the
   directory (`changed-during-pass`).
2. It renames the directory, in one atomic rename on the same filesystem, to
   a tombstone in the jobs root: `.expiring-<job>-<unixnano>`. A leading dot
   is never a valid job id, so nothing reads a tombstone as a job; the
   `.job-ids` identity records ([config.md](config.md#job-ids-name-one-directory-hk-4824))
   are skipped the same way, as `invalid-id`.
3. It takes the tombstone's inventory. If it differs from step 1's, the
   tombstone is renamed back to the job's name and the directory is kept
   (`changed-during-pass`). If that rename back fails, the tombstone stays
   where it is, never deleted; the pass logs it at error, records a
   `job_dir_expired` fleet event with outcome `tombstone_left`, and keeps
   (`tombstone-left`).
4. Only then does `os.RemoveAll` remove the tombstone, without following a
   symlink.

After the rename, the job's name no longer exists: a writer that opens a
file under it fails, while a writer that first runs `MkdirAll` recreates a
fresh, empty directory under that name. That fresh directory is not
deleted; a later pass judges it as any other. The one exception is step 3:
when the tombstone changed and any directory exists under the job's name,
empty or not, the rename back fails (Go's `os.Rename` refuses an existing
directory target), so the tombstone stays as `tombstone-left` for the
operator and nothing is deleted. A
writer that wrote before the rename shows in the tombstone's inventory.
**Residual
window:** a writer holding a file descriptor it opened in the directory
before the rename can still write into the tombstone after step 3, and that
write is deleted with it.

The jobs root also holds `.close-missing/<request_id>.json`: the node's fence
for a hub close request it proved a deleted job dir for
([node-commands.md](node-commands.md#close-operations), "A missing job"). It is
not a job and a pass never reads it as one. It is the one record of the request
that survives this deletion.

A pass lists any `.expiring-*` tombstone it finds as `keep reason=tombstone`.
It never deletes one and never renames one back; the operator decides.
`panewire artifacts sweep` and `panewire lanes-missing` skip a tombstone: it
is not a job.

Each delete is logged (`job dir expired`, with the job, reason and bytes) and
recorded as a `job_dir_expired` [fleet event](observability.md) in the state
directory, never inside the deleted directory.

## Disposing of a folder the gate cannot confirm (hk 10916)

The TTL deletes what hk confirms. What it cannot confirm is disposed of once,
by the lane that owns it (operator decision 643), with a command run on the
host that holds the folder:

```
panewire job-dirs dispose --lane LANE --job NAME[,NAME…] --note TEXT [--no-owner] [--json]          # plan: deletes and writes nothing
panewire job-dirs dispose --lane LANE --job NAME[,NAME…] --note TEXT [--no-owner] --apply --plan ID  # deletes exactly that plan
```

Folders are named one by one, at most 100 in a run: there is no "all",
pattern, reason or age selector. A name with a comma cannot be named. `--note`
says why, in at most 500 bytes; it goes into the record. No automatic pass
disposes of anything: the TTL pass, the at-end pass and
`reap --expire-job-dirs` decide as they always did.

### What the lane check is worth

`--lane` is the caller's statement, as in `panewire job close`: nothing proves
who runs the command, and anyone with a shell on the host can name any lane.
It catches a mistake — a folder that names another lane is refused — and it is
written in the record. It is not access control.

A folder names an owner lane in the latest claim of its ledger, in its spawn
receipt and in its submission. With an unreadable ledger, every readable
event naming an owner counts back to the latest readable claim that names
a lane. The latest readable spawn receipt still counts even if older than
that claim. The placeholder `default` ends the search at a claim and names
no owner. If any of these records names a different lane from `--lane`, the
folder is refused (`owner-mismatch`). A job reclaimed by another lane whose
receipt still names the first is refused for both. A folder that names none
is refused (`owner-unknown`) unless `--no-owner` is given. The owner the hk
job record may hold is not read.

### The plan

Each named folder is judged by the TTL gate with the waivable reasons below
waived. A waived reason is noted and the gate goes on to every later
condition, so the plan lists every reason it waived, and a later condition
that cannot be waived still refuses the folder. The age floor is
`[reap] job_dir_ttl`, or 72 h when it is unset.

The plan prints one line per folder, a total, and `plan=<id>`:

```
job=<name> action=dispose|confirmed|refused waived=<reason,…>|- files=N bytes=N newest=<time>|- owner=<lane>|- [reason=<refusal>]
total folders=N files=N bytes=N refused=N
plan=0123456789abcdef
```

`confirmed` is a folder the gate would delete anyway. One refused folder
refuses the whole plan: no id is printed and the command exits non-zero.
`--json` prints the same as one object.

The id is the first 16 hex digits of a sha256 over the machine id, lane, note
and, per folder, its name, waived reasons, owner, file count, bytes, newest
activity and a sha256 of its relative paths with their sizes. No file content
is hashed (folders reach 17 GiB), so a rewrite that keeps a file's size and
does not move the folder's newest activity is not seen. `--apply` computes the
plan again and deletes nothing unless the id is the same.

### Reasons

Waivable, and nothing else is:

| Reason | What the folder lacks |
| --- | --- |
| `evidence-unconfirmed`, `evidence-unclassified` | hk does not confirm a file under `evidence/` or `final/` |
| `report-unconfirmed`, `report-sha-mismatch`, `report-path-unreadable` | hk does not confirm a report, or a recorded report path cannot be judged |
| `result-unconfirmed` | hk does not confirm a result file |
| `not-a-job`, `hk-missing` | hk holds no record |
| `pane-unknown` | no pane is on record |
| `pane-session-unknown` | the receipt names a pane and no session; if this host's session lists that pane id or label, the answer is `pane-live` |
| `events-unreadable`, `submission-unreadable`, `submission-mismatch` | the job's ledger or submission cannot be read or names another job |
| `invalid-id` | the name is no job id (only a plain directory directly under the root, never a dot name) |
| `work-files` | nothing in hk: the folder holds a work file, which keeps it ([condition (f)](#work-copies-and-work-files-hk-11784)) |

Never waived, among them: `too-young`, `protected`, `watcher-active`,
`pane-live`, `pane-unreadable`, `hk-not-terminal`, `hk-unreadable`,
`hub-close-open`, `failure-refresh-pending`, `credit-publication-pending`,
`relay-owed`, `spawn-pending`, `spawn-status-unreadable`, `symlink`, `outside-root`,
`unreadable`, `tombstone`, `locked`, `lock-unavailable`, and `work-copy`, which
the command answers as `holds-git`. The waivable set is
closed: a reason added to the gate later refuses the folder until it is added
to the set.

The command adds its own refusals:

- `holds-git`: an entry named `.git` at any depth (in any letter case), or a
  directory holding `HEAD`, `objects` and `refs` (a bare repository). Unpushed
  work is not deleted.
- `owner-mismatch`, `owner-unknown`: above.
- `not-found`: no folder of the jobs root is spelled exactly so (a
  case-insensitive volume would open other spellings).

A ledger or submission that cannot be read leaves the folder judged as a
[leftover](#leftovers-without-events): age, watcher, then its hk record,
which must be `completed`, `lost` or absent. What the readable files still
show still counts: `keep`, an owner lane, an unpublished credit rejection, a
saved failure report, a live spawned pane and a hub close that no readable event
cancels, settles or supersedes hold the folder; the times in the readable events
count towards its age; the reports those events or the submission's arguments
name are judged as reports; and the task they name is where evidence is looked
up. A record
that exists and is not terminal always refuses, also for `not-a-job`,
`hk-missing`, `pane-unknown` and `pane-session-unknown`.

hk holds no record of a spawn that has not started. When it holds none and the
folder has a `submission.json` that names a request, the hub's operation must
have ended without landing, or have the pane up (`succeeded`, `landed`); in any
other state, one added later included, the folder is kept (`spawn-pending`), and
so is one whose state cannot be read (`spawn-status-unreadable`). This holds
however the folder is judged; the TTL pass keeps a submitted folder with no
record as `hk-missing`. A `submission.json` that is there but cannot be read
(not JSON, over 16 MiB, not a regular file) may name such a spawn, so it answers
`spawn-status-unreadable` too: without an hk record that folder is not disposed
of.

For a name that is no job id there is no hk or herdr lookup: age, inventory,
`keep`, the watcher, condition (f) and the command's own refusals apply.

`relay-owed` is read from the node's outbox, which this command does not open,
as `panewire reap` does not. With the default relay window (24 h) no folder
past the age floor (24 h or more) has a row still owed. On a node whose
`PANEWIRE_RELAY_OUTBOX_MAX_AGE` is longer than `job_dir_ttl`, one can.

### The record

Before the first delete the command puts one hk document, kind `note`, at
`ops/job-dir-disposals/<machine id>/<plan id>` (the machine id of the
[kept listing](#kept-listing-hk-10937)), and reads it back. A put or a read
that fails, or a read that does not hold those bytes, ends the command with
nothing deleted.

```
{"v":1,"at","machine","lane","note","plan","state":"started",
 "rows":[{"name","waived":[…],"owner","files","bytes","newest",
          "paths":[["rel",bytes],…],"paths_cut":N,"outcome":""}]}
```

A document lists at most 4,000 paths, shared out from the largest file down,
and stays under 512 KiB; `paths_cut` counts the files of a folder it does not
list. After the deletes the same document is written again with
`"state":"done"` and each row's `outcome`: `deleted`, or why the folder was
kept. If that last write fails, the command prints the outcomes, says the
record was not completed and exits non-zero. A later run of the same id finds
the folders gone, answers `not-found` and changes no record.

### The delete

Each folder of the plan goes through the pass's own [delete](#deletion): the
lock, the gate again with the same waivers and a fresh pane list, an inventory
equal to the plan's (here sizes are compared path by path), the rename to a
tombstone, the inventory again and `RemoveAll`. A folder kept there
(`changed-during-pass`, `locked`, a new reason, `tombstone-left`,
`delete-failed`) does not stop the others. `delete-failed` means the folder
could not be removed whole, for one because it holds a read-only directory:
what is left is a tombstone, part of it may be gone, and the `job_dir_expired`
event names it. One applying disposal runs on a host
at a time. Each delete is logged and recorded as a `job_dir_expired` fleet
event with reason `disposed` and the lane and plan id in the detail.

The command exits 0 when the plan was printed, or every folder of an applied
one was deleted; 2 for a usage error; 75 for a refused plan, an id that does
not match, or a folder kept; 1 when the record could not be written; 70 when
the host names no `HUB_MACHINE_ID`.
