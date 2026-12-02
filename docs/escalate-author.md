# Escalate author — the round-5 ladder step

The review-round rule (`hk:doc policy/model-families` §The escalation ladder,
operator decisions 137, 146 and 148) gives mergewake three numbers, read from
its configuration:

- round 3 ends without a pass: mergewake tells the worker to stop patching and
  ask a consult one grade above its seat, in another family. panewire is not
  called.
- round 5 ends without a pass: mergewake runs
  `panewire escalate-author --task ID --job JOB --pr owner/repo#N --round N --findings-file PATH`.
- round 7 ends without a pass: mergewake holds the PR and sends the design
  lane one decision event.

This document is the panewire half of the round-5 step.

## The wire

```
panewire escalate-author --task ID --job JOB --pr owner/repo#N --round N --findings-file PATH
```

`--job` is the author job the PR's task is bound to. `--findings-file` is
mergewake's JSON array of findings (`ref`, `severity`, `path`, `line`, `title`,
`body`), at most 32 KiB.

| rc | meaning |
| --- | --- |
| 0 | placement succeeded and the task binding names the successor; stdout is `ESCALATED job=<new> rung=<profile>@<effort>` |
| 2 | refusal before the author was ended |
| 1 | the old author was ended, the predecessor ended independently, or the successor's task rebind is unconfirmed; inspect the named code and design-lane event |
| 124 | the operation is pending; retry the same request. With code `deferred` the step is owed (see [Deferred steps](#deferred-steps-hk-7483)): stdout is `PENDING code=deferred reason=<r> expires_at=<t>` |
| other | an error |

The hub returns `author_ended: true` for a refusal after the pane closes.
A `rebind_unconfirmed` result means the successor placed but its task ownership
is not confirmed. Refusal events identify the phase and code, so an ended
refusal cannot be hidden behind an earlier intact refusal. An ended refusal is
a decision event (ESC) naming the PR as authorless; panewire starts no
successor on its own, only the owner lane's reply does. A refusal by the hub's
read-only plan keeps the plan's own code and text — a `NO_ROLE_CANDIDATE` seat
refusal at rc 77 reports `seat_refused`, an unknown pinned host `host_alias` —
so it is never reported as a quota drop.

A stored submission with the retired `worker` role is refused as
`legacy_worker_submission` before any successor is staged. The owner lane
receives a decision event; the existing author's reservation remains until the
job ends and the ordinary cleanup releases it.

## Withdrawing a ladder step

```sh
panewire escalate-author withdraw --task ID --job JOB --pr owner/repo#N --round N --reason REASON
```

Mergewake calls this when it sees a PR close or merge, using the same
credential and the original escalation's task, job, PR and round. Use
`pr_closed` or `pr_merged` for `REASON`. The command prints `code=<code>` on
stdout.

| rc | code | meaning |
| --- | --- | --- |
| 0 | `withdrawn` | The owed or unbound step ended. The hub restores a transferred role to its live holder and removes any owed row. |
| 0 | `bound` | The committed close is left to settle. Settlement releases the stage without placing a successor. |
| 0 | `already_ended`, `unknown` | The step already ended or the key is unknown. No state changes. |
| 2 | | Invalid command arguments. |
| other | | The request failed. |

The hub records one owner event with `withdrawn: pr_closed` or
`withdrawn: pr_merged`. Later escalation retries for the same key cannot
stage a successor. If an owed round is withdrawn, earlier rounds for the
same task, job and PR remain superseded.

When a stage claimed a free role, withdrawal frees it again. An older stage
for a live chain-head author may lack a record of the transfer. If withdrawal
would have to decide whether to restore that role, the hub keeps the stage
for operator resolution. Verify the role transfer before using the manual
release procedure below.

### Rolling back the hub

Before rolling back to a hub that predates withdrawal, pause
`escalate-author` producers and let the withdrawal-aware hub settle every
bound withdrawal. For each bound withdrawal, verify that its
staged operation is gone using `GET /v1/spawns/{request_id}` and confirm it
returns HTTP 404. On the withdrawal-aware hub, automatic settlement and a
successful `panewire hub ladder release` of a withdrawn stage both delete
the matching owed row in the same transaction as the stage. Verify that the
stage was removed by one of those paths before relying on the 404 to confirm
that both are gone. Keep producers paused while the older hub runs because
it cannot enforce the withdrawal records against retries. If a withdrawn
stage remains unresolved, keep the withdrawal-aware hub running until it
settles.

## Who is the author: the chain head

The author a step replaces is the **chain head**: the job the task's binding
(hk `refs.job_id`) names. It is the original implementer or a successor in its
chain: a quota-stop or pool hand-over successor (`<job>-q<n>`) or an earlier
ladder successor (`-l<n>`). A successor's stored submission names `--parent-job`
and no `--task`, so the hub does not read the task from it: the request's task
is checked against the job record's task id and the live binding.

- The successor drops the parent's satisfied `--after` conditions and starts
  with an empty start gate.
- A request naming the current holder goes ahead, whatever its place in the
  chain. A hand-over successor's checkout (stored in the `successor` mode) is
  reused as the `branch` checkout the ladder successor verifies, on the same
  worktree and branch. A successor that holds no task role (its predecessor had
  completed) has the role claimed fresh.
- A request naming any other job (an older link of the chain, or another task's
  job) is `job_mismatch`, and the reason names the current holder ("the current
  implementer is X"). Nothing is touched.
- The step limit counts once per chain: the ladder successor id is
  `<head>-l1` and a hop after it (`-l1-q1`) still carries the `-l` suffix, so a
  hop neither resets the limit nor bypasses it (`no_rung`).

## A completed author is not a gone author

An author's first READY completes its hk job record (and frees its task role),
and the author then fixes the PR's findings in the same pane through every
later review round. By round 5 a completed record is the normal case, not a
refusal (hk 5521: 7 of the 19 round-5 calls on the 32 PRs with 7+ reviewed heads
stopped at `job ... is not live (state "completed")`, and the CLI sent no lane
event). So the step looks at the pane, not at the record's state:

- `completed` record, pane present: the step goes on exactly as for a live
  author, except that hk keeps the record terminal. No lost mark is written
  over it and no reservation is carried over from it (it is free already): the
  successor claims the task role fresh, and a refusal before the close
  discards the staged successor instead of restoring a role to a terminal job.
  The successor's `--parent-job` rebind moves the task from the completed
  parent as it does for a hand-over.
- `completed` record, pane gone: stage a spec checkout of the PR branch at its
  pushed head. The successor rebinds the task through `--parent-job` and starts
  without a pane close.
  The hub gets the PR state, head repository, branch and commit directly from
  GitHub before staging. The PR head must match the author's recorded origin
  and branch. An unreadable task binding withdraws the stage so the next call
  reads GitHub afresh. Private PRs require a GitHub read token
  in the hub's `GH_TOKEN` or `GITHUB_TOKEN`. If GitHub is unavailable, the step
  stays pending. A definitive pre-launch `successor_stale` refusal releases the
  reservations and retains the terminal operation for placement reporting. An
  owed step defers as `head_moved`. Other calls receive `worktree_unreadable`.
  On the author's node, a holder behind the pushed head refuses `branch_in_use`, tracked in hk 7825.
- hk keeps a completed record terminal, so it cannot show who closed the pane.
  A stage that reuses the author's checkout carries a close marker, written
  after the screen is saved and just before the close is requested. A retry, a restart or the
  expiry reconciler that finds the pane gone treats a marked reuse stage as this
  step's own close and finishes it, an unmarked reuse stage as an independent end
  (`parent_ended`, rc 1), and a marked stage whose pane list is unreadable
  stays staged with one decision event for the owner. The marker is not a node
  close result: a stop between the marker and the close request, followed by an
  independent pane exit, looks like a lost close reply. Recovery therefore
  activates only while hk's task still names the author and is open; a task
  another job took over, or a closed one, releases the stage without
  dispatching it, and an unreadable task keeps it.
- Both the first call and every recovery read hk's live task binding
  (`refs.job_id`): a task that no longer names the author is `job_mismatch` and
  a closed one `task_closed`, with the pane left open.
- One shared staged-handoff reconciler reads that binding immediately before
  every path that can activate a staged successor: the handler, the replay of a
  lost record and the expiry pass. A task that moved to another job, or closed,
  releases the stage and it is never dispatched; an unreadable binding is a
  retry that keeps the stage. When the refused author is live
  (`claimed`/`spawned`), the refusal releases the stage at once with
  `cancelStagedSpawn`, which restores the holder's task role: the refusal is
  the stage's one event, and the expiry pass files no later `staged_expired`
  for it. A predecessor that ended (lost or completed) has no role to restore,
  so its stage is discarded instead.

The CLI no longer judges the job's state or task binding. It reads the record
only for the rung to step from; `job_not_live` (lost, escalated), `job_mismatch`
(the job is not the task's current holder, or the stored submission or the record names another task) and the rest are the
hub's refusals, and every hub refusal files one lane event for the owner (see
the table below). The CLI itself still refuses, with rc 2 and no event, only
what the hub cannot see: usage errors, an unreadable or malformed findings file
and an unreadable job record.

## The CLI's half

The CLI reads the author's hk job record (`profile`, `effort`, `pool`,
`family`, `owner_lane`) and the task's `(grade X, Tn)` title marker, then:

1. resolves the consult seat: the consult floor of the policy (one grade above
   the asker, capped at SS, never unrated). A known author's family is excluded
   while selecting through the ordinary pool order and quota gates. If no seat
   of another family at the floor is admitted, panewire retries with the
   author's family and records `fallback=same_family_no_other_admitted` in the
   consult stamp and hub consult record. An unknown family does not exclude a
   family and is stamped `asker_family=unknown`;
2. computes the next ladder rung, in the policy's order:
   - the same model one effort step up, up to the family's ladder cap
     (`internal/fleet/families.json`, the policy's machine-readable block);
   - at the cap, the next model of the same family at its entry effort;
   - at the top of the family, one try on a seat of another family at the same
     task grade, resolved by the ordinary selection core.

A step never goes to a rung graded below the task and never to a consult-only
rung. When no step is left the CLI still sends the request with no rung, so
the hub owns the design-lane record for that outcome too.

## The hub's half

`POST /v1/jobs/escalate-author` (operator credential) receives the resolved
rung. The hub owns what only it has: the replaced job's stored submission, its
checkout and its pane. It:

1. Reads the existing operation and record, and checks that the request is for
   the same implementer, task and review round.
2. Inspects the live pane's actual checkout and pins its HEAD and holder host.
   It validates the successor and stages the complete request and ladder-step
   identity, transferring the implementer reservation in the same transaction.
3. Checks the checkout again using read-only inspection: the branch and HEAD
   must match, the tree must be clean and unlocked, and origin must contain the
   staged commit. A read-only hub placement plan checks admission on the pinned
   host; it does not reserve capacity or guarantee later placement. A refusal before close cancels the staged row and restores
   the reservation atomically. An expired stage is cancelled on replay or by the periodic reconciler only
   after the original pane is confirmed present.
4. Closes the pane, marks the old job lost, then re-reads the task's binding
   and activates the staged successor only while the task still names the
   author and is open; a task that moved on releases the stage unplaced. Once
   the pane is closed, replay moves the step forward.
5. Waits for placement and confirms the task's job binding; it retries an
   unconfirmed rebind before reporting `rebind_unconfirmed`.

Quota can change after the plan; a refusal during placement after close
reports the ended author. An unknown pane or placement result is `pending`;
it is not reported as a successful escalation.

A pinned successor that needs a fresh checkout can continue on the author's
node if the branch holder is an unlocked linked worktree, is clean under
`git status --porcelain --ignored`, has no live pane, and is at or behind the
pushed tip. The node detaches the holder at its current commit and checks out
the branch at the pushed tip in the successor's worktree. The detached holder
stays on disk until someone removes it. See [successor checkouts](node-commands.md#worktreeprepare).

## The close protocol (hk 5865, hk 5867)

The close of the author's pane runs under `ladder_close_v1`, frozen on the
staged successor before anything is sent (the stage's `ladder_step.close`). The
author's node must advertise `ladder_close_v1`. The stage stores K (job, node,
epoch, attempt, pane), the request id and the pane row the node's guards
compare; the hub sends `pane.ladder_close` with exactly that. The first binding
written wins, so a second step for the same stage reuses it. The node's record
answers every replay. A node without the capability gets no close and no marker;
the step retries (hk 5867). A completed author can use its durable job owner epoch after a hub restart. A stage persisted with the legacy `marker` protocol
reconciles as ambiguous (`unknown`). A legacy marker stage stays staged and files
the unresolved decision once; the operator releases it with
`panewire hub ladder release` (see "Releasing an unresolved stage").

The handler, the replay of a lost author's step, the expiry pass and every
cancellation read the node's verdict through one reconciler
(`reconcileLadderStage`, table `decideLadder`; hk 5866):

| verdict | action |
| --- | --- |
| `unknown`, `closing`, no readable answer | the stage is kept and never activated or released; one decision event `ladder-step:<job>:<round>:unresolved:esc`, shared by every caller; the step answers `pending` and is retried |
| `closed` | the closed path: a live predecessor is marked lost, the stage is activated if the task still names the job |
| `gone` | a live predecessor is replaced like `closed`; a completed predecessor ended on its own, so the stage is released (`parent_ended`) |
| `refused`, `fenced` | the node closed nothing: the stage is released, the holder's role restored, today's `pane_not_closed` refusal |

A cancellation reason (the task moved or closed, the stage expired, the pane is
busy) releases a settled K but never overrides an ambiguous one: ambiguity wins.

A stage whose close was sent is cancelled only after `pane.ladder_close_fence`
for its request id settles the K (`fenced`, or an already final `closed`,
`gone` or `refused`), so a close delayed past the release never runs. A fence
that does not settle it keeps the stage, files the decision event and answers
`pending`; it is never a hub error. A replay or the expiry pass of a completed
author reads the K from the node through the fence (never `pane.ladder_close`,
which would run a close the node has no record of) instead of reading the marker.

## Close authority and transfer interlock (hk 7934)

- A first acting close requires a fresh HK owner with a positive epoch on the
  holder's node. A saved assignment and the active cache must agree when
  present. An ended assignment corroborates an eligible completed holder.
  An unreadable owner, assignment or transfer journal, a pending transfer,
  and a competing close action keep the step pending. The node status reply
  supplies the attempt ID.
- The hub captures outside the per-job action lock. Inside it the hub rereads
  ownership, checks competing actions, and commits the first binding. The
  lock order is `ladderMu → job action lock → h.mu`. Only the caller that
  commits the binding can send the first acting frame, on a connection that
  advertises the base protocol. The job lock ends before predecessor end and
  successor activation.
- Reassignment checks the staged binding under the same job lock and refuses
  on a committed binding or an unreadable stage. On retry the hub reads the
  frozen K through the nonacting fence. A marker remains unresolved, and
  ordinary expiry preserves a historical close when it cannot finish the
  handoff. A proven settlement can release the transfer interlock.
- An owed step's first pane close runs only under the conditions in "Bound
  settlement and owed pane closes (hk 7982)" below; until they hold it stays
  pending in its original window, and an unbound owed step can still expire at
  the cutoff. Pane-less placement still proceeds through the fresh-checkout
  path.

## Bound settlement and owed pane closes (hk 7982)

The contract is the round-7 consult, [consult-7934-ss][ss] ("Root cause",
"Scope / PR B", "Contract / PR B"); the 19-row decision table it maps is the
original plan's, [consult-7762-split][split]. This section says where the code
is and what to read first; it does not restate either.

- **One decision.** A stage whose close binding is committed is settled by
  `settleBoundStage` (`hub_ladder_bound_settlement.go`) and nothing else: the
  handler's fresh reply and its retries, an automatic cancellation, the bound
  resume in `activateExpiredLadderStage` and `expireStagedLadderSteps` all call
  it. It reads, in one order, the typed verdict (`stagedCloseVerdict`: the
  reply of the close just sent, else the binding's nonacting fence), the
  holder's hk state and end reason, the task's binding, the owed row and the
  clocks, and the pane when a fence leaves it open. The pure
  `decideBoundSettlement` maps those facts to one result: retain, mark the
  holder lost, activate, or release, with the role, the owed row and the one
  logical event. `TestBoundDecision*` enumerates the whole product of facts and
  checks properties of every result, not a copy of the switch.
- **Fresh facts.** The holder and its end reason are read after the fence and
  again after every mark-lost; the task is read once more right before the
  staged-to-accepted CAS. A changed fact is decided again, so an independent
  loss or a moved task during the fence never activates and never places.
- **Unresolved evidence retains.** No readable answer, `closing`, `unknown`, a
  legacy marker and a fence whose scope cannot be proved keep the stage with one
  decision event (`...:unresolved:esc`). A K fence is final for that K; only a
  proved request fence inside the original owed window lets the same step
  restage, under a fresh close id and the original cutoff.
- **One transaction.** The release, the role, and the owed or notice row commit
  together, with the cutoff sampled inside it; the event is relayed after the
  commit and carries a deterministic id, so a retry delivers it once. An owed row
  stays through acceptance until the placement outcome. The lock order is
  `ladderMu → job action lock → h.mu`, and the manual release contract (above)
  is unchanged.
- **Owed first close.** An owed step's first `pane.ladder_close` carries
  `act_before_ms` (the owed row's cutoff, frozen in the binding with
  `request_only`) and is sent only on the exact connection that advertises
  `ladder_close_v1`, `ladder_close_deadline_v1` and `ladder_close_recovery_v1`;
  there is no untimed fallback. The cutoff is sampled in the binding's
  transaction and again at the writer's admission, and the node refuses it at its
  final gate with a clock-lag bound (hk 7874), at equality too. A frame the
  hub or the node refuses leaves the K without a verdict and is settled through
  the fence, never inferred from the send.
- **Fence scope.** A request-scoped binding is recovered through the request
  fence (hk 7875). A replayed fence does not say whether it was a request or a K
  tombstone, so the hub asks again with a request id it has never used (a
  nonacting probe the node answers from the K first); that id is never used for
  an acting close, and an unreadable probe proves nothing.

[ss]: hk doc `reports/consult-7934-ss/sha256/acbedd40a48441b9d777fc1aeda43977d94b6f5e1c740f60b830926f1b777d10.md`
[split]: hk doc `reports/consult-7762-split/sha256/42378023049569fe7432281c3cfdacf58785008bb2289e5c8c480a8c745b6e41.md`

## Releasing an unresolved stage (hk 6115)

`panewire hub ladder release STAGE_REQUEST_ID --reason TEXT` (operator token
env, `HUB_MACHINE_ID=operator`) releases a staged successor the reconciler keeps
when the release is safe: a legacy `marker` stage, or a v1 stage whose verdict
settles that no close can run for its K. It is never run by the hub itself. The
endpoint is `POST /v1/ladder/stages/{request_id}/release`; a node's token is
refused (401).

- A v1 stage is read through the fence (`pane.ladder_close_fence`) before
  anything is released, so no close for its K runs afterwards. A legacy marker
  stage has no K to fence, so nothing is sent to a node.
- The release goes through the same store release as every other one: the
  holder's role is restored while the holder is live, otherwise the role is
  freed, and the reservation goes with it. The holder is live when hk still says
  `claimed` or `spawned` and the hub has not seen its job complete; hk is read
  after the fence, and the hub's record is read under the same lock as the
  write (hk 6137). A holder the hub saw complete has its role freed, not restored.
  The release record and its owner notice are written in the same transaction as
  the release.
- Released: a marker stage; a v1 stage the node answers `unknown`, `fenced` or
  `refused` (or a stage with no close binding, which reads as `refused`).
- Refused, with the stage kept:
  - `verdict_unreadable` (503): the fence did not answer, or answered `closing`.
    A node settles a closing record to `unknown` before it answers, so `closing`
    is never a settled verdict; nothing was released. Retry once the node
    answers.
  - `verdict_resolved` (409, with `state` `closed` or `gone`): the reconciler
    activates or releases these.
  - `not_staged` (409; the stage was activated or otherwise left `staged`),
    `not_ladder_stage` (409), `job_unreadable` (409), `not_found` (404; no staged
    row and no release record), and `store_unavailable`, `hub_error` or
    `record_unreadable` (503).
- The reason is an owner notice: an info event with the id
  `ladder-release:<request_id>` (cause `ladder_released`). It is an outbox row of
  `spawn_notifications` written in the release's transaction, and is relayed right
  after the commit. The spawn notice outbox retries it until the owner's lane
  takes it, including across a hub restart. A repeat of a committed release
  answers the first result unchanged, and routes the notice again only while it
  is still owed, so it is never filed twice.

## Replay

The successor job id is `<old>-l1`. Replay finds its operation before testing
whether the old record is live, and uses the frozen identity, rung, host and
checkout. A newly resolved rung is ignored for the same staged job, round and PR, and a selection outage still reaches the hub. A staged successor with a present pane repeats preflight; if the pane
is gone or the job is already lost, replay finishes the mark and activation.
Active placement returns `pending` until it settles, and a placed successor is
successful only after the task binding is confirmed. A staged step's identity
must match the same job, round and PR. If the predecessor ended for a different reason, the hub discards the stage and releases its reservation; if it ended for this step, reconciliation activates the staged successor only while the task still names the author and is open.

The policy allows one ladder step per job chain; a job whose id already
carries a ladder step (`-l1`, with or without later quota-stop `-q<n>`
replacements) gets `no_rung`.

## Reading the refusals

Every refusal the hub answers also files one lane event for the job's owner
lane, so a refusal is countable without the hub database:

| refusal | event id | type | rc |
| --- | --- | --- | --- |
| before the pane closed (`job_not_live`, `job_mismatch`, `worktree_locked`, `worktree_unreadable`, `staged_expired`, `no_rung`, `quota_refused`, `deferred_superseded`, ...) | `ladder-step:<job>:<round>:preflight:<code>` | info | 2 |
| an owed step ends unlanded (`deferred_expired`, `task_closed`, `job_mismatch`, `job_not_live`; see [Deferred steps](#deferred-steps-hk-7483)) | `ladder-step:<job>:<round>:preflight:<code>` | info | 2 |
| after the pane closed (the PR is authorless) | `ladder-step:<job>:<round>:ended:<code>:esc` | decision | 1 |
| author spawned with `--keep` (`author_kept`; its pane is protected and never closed) | `ladder-step:<job>:<round>:preflight:author_kept:esc` | decision | 2 |
| step done | `ladder-step:<successor>` | info | 0 |
| successor placed, task binding unconfirmed | `ladder-step:<job>:<round>:placed:rebind_unconfirmed` | info | 1 |

`pane_not_closed` names why the close was refused after the colon
(`question_open`, `pane_changed`, `close_unreadable`, `capture_failed`). A
question open or a pane changed no longer refuses: the step is owed (below).
The other two reasons are refusals, and they stay refusals.

`pane_busy` is no longer a refusal code: a busy author defers the step with
reason `busy`, and a dirty or unpushed worktree defers it too (below). `panewire inbox status --event-id ladder-step:<job>:<round>:preflight:<code>`
answers whether a given refusal was filed.

The hub's answer carries `notified`, and the CLI prints it at the end of the
refusal line as ` notified=<value>`, so a caller need not keep its own list of
codes that file nothing:

- `owner-lane`: the refusal's event was enqueued for the job's owner lane.
- `none`: no event was enqueued. This is the case when the job has no owner
  (`job_unknown`, `job_mismatch` and `job_unreadable` before the owner is
  known), when the event write failed, and for `pending`, which files nothing
  because the step is retried.

`notified` comes from the relay result, never from the code. A hub too old to
send the field leaves the line without the suffix; the caller then falls back
to its own list. A `hub_error` answer (HTTP 503) carries no `notified`, since
the hub does not know whether an event was written before the error.

## Counting step-ups

A step that placed its successor writes one `ladder_step` rep (docs/reps.md
§Ladder steps) for the replaced rung: `notes.job` is the replaced author,
`notes.pr` and `notes.repo` name the PR (read from the step's own override
reason, so an author that never ran `job joined` is counted), `notes.rounds`
and `notes.takes_over` the successor. Step-ups per PR:

```sh
panewire reps list --limit 5000 --json > reps.json
jq -r '.source' reps.json      # must not end in "-truncated": the rep window is 5000 server rows
jq -r '.reps[] | (.notes | fromjson? // {}) | select(.kind == "ladder_step")
       | "\(.repo // "?")#\(.pr)"' reps.json | sort | uniq -c
```

The first line prints the rep window's source: when it ends in `-truncated`
the newest 5000 rows are all the read sees, and a count is a lower bound. The
second counts ladder steps per repository and PR, one rep per step.

A step that placed its successor writes its rep when the successor lands, so
the `placed:rebind_unconfirmed` outcome (rc 1) has a rep too: the successor
runs and only the task binding is unconfirmed. A refusal that never placed a
successor leaves no rep; its record is the refusal event above, and on the
mergewake side its `ladder-intact`, `ladder-escalated` and
`ladder-ended-no-successor` audit rows.

Reps written before the repository was recorded carry `pr` without `repo`. The
query prints them as `?#N`: those lines are unattributed, they are not
per-repository counts and a `?#77` line says nothing about which PR 77 it is.
Report them separately (they predate the first step-up that could place a
successor, so on a store where no step ever placed one there are none). No
backfill from job metadata is done.

## Deferred steps (hk 7483)

A round-5 step the hub cannot run *now* is owed, not refused. Owed means the
hub keeps one request per (task, PR) and runs it again at each sweep until the
author is ready, the step lands, or the window ends.

Deferred when, before anything is closed:

| condition | reason in the answer | prompt |
| --- | --- | --- |
| the author pane is not idle | `busy` | none |
| the worktree is dirty | `dirty` | one commit-and-push prompt |
| the branch does not contain the staged head | `unpushed` | one commit-and-push prompt |
| the node refuses the close: a question is open on screen | `waiting` | none |
| an owed stage's checkout changed before a close binding | `head_moved` | none, withdraw the stage and retry at the next clean idle with the existing window |
| the node refuses the close: the pane changed between check and close | `pane_changed` | none |
| the quota gate refuses the computed rung for now (`account_busy_near_weekly_limit`) | `placement` | none |

The owed answer is rc 124 with code `deferred`. Its stdout is
`PENDING code=deferred reason=<r> expires_at=<t>` and the JSON carries
`code`, `reason` and `expires_at` (RFC 3339, UTC). The token `code=deferred` is
the contract mergewake matches: a step answered that way is owed until
`expires_at`, and mergewake applies no bound of its own. A `pending` answer
without that token keeps mergewake's own bound.

- **Not staged.** An owed request holds no successor and no reservation. The
  author keeps its role while the step is owed. A deferral that happens after a
  stage was built withdraws it first, which restores the role. A changed checkout
  on a non-owed call retains the final `worktree_unreadable` response. Within
  the original window, a stage that expires before binding a close returns to
  owed with reason `stage_expired` and the same `expires_at`.
- **Window.** 24 h after the first call for the (task, PR). A later round for
  the same PR replaces the owed request (the step runs once per PR), but keeps
  the window, so repeats cannot extend it. An earlier round is refused with
  `deferred_superseded` (rc 2, one event). A repeat call with the same request
  keeps the stored first call time and never creates a second request.

  Panewire-design amended the cutoff in hk 7739.

  > An owed step whose stage has NOT committed a close binding by expires_at
  > ends deferred_expired. The deadline is checked before the binding is saved.
  > Once a binding has committed, the base close path governs
  > (reconcileLadderStage and the node verdict), exactly as for any bound stage
  > on d2bc3447. A hard "no close starts after expires_at" guarantee needs a
  > node-side cutoff, which is hk 7762.

  The hub samples the deadline inside the binding transaction before commit.
  A binding that passes this check follows the node verdict even if the commit
  finishes after `expires_at`. Since hk 7982 the hard guarantee holds for the
  first close: the owed step's frame carries `act_before_ms = expires_at`, and
  the writer and the node each refuse it at or after the cutoff (see "Bound
  settlement and owed pane closes"); a verdict recorded before the cutoff is
  still recovered and followed after it.
- **Dirty or unpushed.** The hub queues one relay line to the author,
  `[panewire] commit and push your work; the ladder step to <rung> follows`,
  through the node's relay queue, never by typing into the pane. The flag is
  stored before the send, so a restart does not send it twice. A second dirty
  idle sends nothing. The hub never closes over uncommitted or unpushed work.
- **Sweep.** The open rows are run again on the quota reconcile tick, through
  the same path a handler call takes: the binding, the pane, the worktree, the
  rung and the close are all checked at that moment. Nothing is checked against
  a cached result. Each row is read under the lock as it stands: a row that
  landed, ended or was superseded since the sweep listed it is not run from the
  listed copy.
- **Lapse and final codes.** A step that ends unlanded answers rc 2 with one
  owner event, and every retry answers the same code without a new event. The
  end is written first, as a notice row that holds the code and the reason. The
  owner's event is sent from that row, and the row becomes ended once the event
  is recorded. A restart between the two sends the event again with the same
  event id, so the owner gets it once. A notice the owner's lane does not record
  stays owed: the next call or sweep sends it, and the answer is pending until
  then:

  | code | when |
  | --- | --- |
  | `deferred_expired` | 24 h after the first call; the event names the last reason |
  | `task_closed` | the task is closed (for any job of the chain) |
  | `job_mismatch` | the task is rebound to another job |
  | `job_not_live` | the author's job or pane ended |

  A refusal after the pane close stays rc 1, as before. When the PR is merged
  or closed, the hub learns it only through the task's state: the owed step
  ends as `task_closed`, or at the window's end.
- **Other refusals end the owed step with their code.** A refusal before the
  close that is not in the table above (a worktree that cannot be read, a
  placement refusal other than the quota gate's, `no_rung`, and so on) ends the
  owed step with that code.
  The row is kept, so the window's first call time is never restarted, and every
  retry answers the same code.
- **Ended steps answer their own job.** An ended row answers the job it ended
  for, and `task_closed` for any job of the chain. A call naming another job
  drops the row and runs that job's own step. When the task names that caller (a
  hand-over or a quota-stop replacement moved the task to it), the owed step of
  the previous holder ends first as `job_mismatch`, with one event to its owner,
  and then the caller runs its own step. Any other call naming another job is
  refused against the live binding and changes nothing.
- **Quota-gate placement.** When the quota gate refuses the computed rung for
  now (`account_busy_near_weekly_limit`), the step is owed with reason
  `placement`. Its staged successor is withdrawn, the author keeps its role, and
  no event is filed. The sweep plans the same rung again, because the CLI picked
  it. Any other placement refusal (`no_rung`, `seat_refused`, ...) stays final.
- **A step in progress is not owed.** Once the step's successor is staged or
  placed, the window, the task's rebinding (the task names the successor after
  a placement) and the round checks no longer apply: the call answers the
  placement (`ESCALATED`, or `pending` until it settles). A later round sent
  while the step places attaches to it: the stored request runs, and its round is
  kept, so the step runs once per PR.
- **Landing.** When the author is idle with a clean pushed tree, the sweep
  runs the ordinary close and activation and files `ladder-step:<successor>`.
  A retry of the request then reads rc 0 `ESCALATED`. A replay of the landed
  step is the existing staged-replay path, so no owed row is needed after it.
- **Restart.** The owed request is a row in `ladder_deferred_steps` (SQLite,
  MySQL migration 0050, Postgres migration 0054). A restart keeps it, and the
  next sweep runs it, including a notice row whose owner event was not recorded.
- **Open ESC.** The hub reads no lane inbox. The only signal it uses for an
  author waiting on its own lane is the node's `question-open` close refusal;
  an open ESC from the job that the hub cannot see is not checked.

Rollout: the hub and the CLI read the answer together. A CLI older than this
change prints `deferred` as an unknown refusal (rc 2), so the CLI and the hub
roll out as one build.
