# Task pane sweep

An implementer stays in its pane after READY while it is the PR author and fixes
later review findings. Once a job has ended, though, the node that created its
pane owns the close: the sweep proves the pane is still that job's own, saves
its last screen to handoffkeep, and closes it. A pane that proves nothing is
kept and counted by reason.

The optional [browser cleanup preview](browser-cleanup.md) lists browser owners, memory and cleanup verdicts on each node.

## Which rule closes a pane

The node's pass applies these; every close has the proofs of its own section. A
`lead`'s pane is closed by none, except a launch that failed.

| Job state | Who closes it | When |
|---|---|---|
| launch failed: no `job.spawned`, a cleanup record, no end | [Failed spawns](#failed-spawns) | 24 h without an event |
| launch failed with an end; or revoked, handed off or lost before `job.spawned` with no cleanup record | [Failed spawns](#failed-spawns) | 24 h without an event |
| live reviewer or consult: pane gone, no result past its limit, or a report left | the pass ends it ([Reviewer and consult ends](#reviewer-and-consult-ends)), then as ended | the limit plus 15 min; then an hour |
| ended, any role but implementer and `lead` | the ordinary [close](#close) ([Candidate selection](#candidate-selection)) | an hour after the end; sooner on an idle pane |
| implementer: task ended, or revoked, handed off or lost to a quota hand-over | the ordinary close | the same; an end read from the task waits while an open PR holds it |
| implementer completed, task open | the ordinary close once the task names another job or the job has [no PR](#candidate-selection); a task that names nobody only needs no open PR | the same |
| implementer live, or lost, and its task names another job | [Task taken over](#task-taken-over) | an hour without activity, on an idle pane |
| replaced | [Replaced jobs](#replaced-jobs) | the first pass that finds it not working |
| `--keep` implementer, reviewer or consult | the ordinary close | a day after its end |
| ended or replaced, not `--keep`, the ordinary close due, but its agent is gone and the pane is a bare shell | [Leftover shells](#leftover-shells) | 24 h after the end |
| implementer live, or lost, with its task open, not `reviewing`, and naming it | [Silent jobs](#silent-jobs) | 48 h after its last activity, on an idle pane |
| the same with its task `reviewing`, an open PR or a `job.joined`; any other live job; any other `job.joined`; `--keep` of another role | nobody: a lane, told by [Panes left without use](#panes-left-without-use) | never by age |

## Reviewer and consult ends

Before it judges any pane, the pass ends a reviewer or consult job that never
ran `panewire done` (hk 4747). Who owns a posted result differs by role: only a
reviewer has a second ender, the hub's posted-result pass
(docs/hub-spawn-operations.md#ending-a-reviewer-job-that-posted-a-result). A
consult's answer is its `report.md` and its consumer reads a lost record as a
failed consult, so cleanup never stands in for completion: a consult that left
its report is completed from it ("A consult that left its report", below).

| Role | Result evidence | Pane proven gone | Pane present |
|---|---|---|---|
| reviewer | posted | keep: the hub's end | keep: the hub's end |
| reviewer | absent | `pane_gone`, reaped | timeout at the limit plus 15 min |
| reviewer | unjudgeable | `pane_gone`, reaped | keep; retry the read |
| consult | posted | `pane_gone`, reaped | no timeout; completed from `report.md` |
| consult | absent | `pane_gone`, reaped | timeout at the limit plus 15 min |
| consult | unjudgeable | `pane_gone`, reaped | keep; retry the read |

A **posted** result is a findings object — an object whose `findings` is an
array, valid UTF-8, at most the hub reader's 24 KiB (`node_job_result.go`) — or
a regular `report.md`. A file that is present but cannot be inspected (a
non-regular name, a read error) is **unjudgeable**: it blocks only the quiet
timeout, because the pass never claims "no result" it cannot prove, while a pane
both herdr lists lost is proof enough to clean the job up. Both artifacts are
inspected, and a posted one wins over an unjudgeable one.

A pane is proven gone only when neither `herdr agent list` nor `herdr pane list`
carries its id. The node writes the job's final `job.lost` and its terminal hk
record (`lost`, with `end_reason` `pane_gone` or `reviewer_no_result_timeout`)
through its own JobStore, then reaps a `pane_gone` job at once; a timeout leaves
the pane to the ended-job close an hour later. The limit is the request's
`expires_at`: the spawn record carries it, written from the hub's request expiry
when the hub sent one, else the role's default from the spawn. Only a record
from before that field existed falls back to the role's default after the
spawn. The timeout waits a 15-minute grace past that limit.

A `--keep` reviewer or consult is ended the same way: its live pane keeps its
day (Timing), and a gone pane is reaped at once.

The node never ends an implementer here, a job whose pane asks an unanswered
question (the #563 guard), or a job whose attempt announced a quota stop the hub
hands to a replacement (watch_quota_stop.go).

The proof and both writes run under the job's operation lock, the one
`panewire done` and the quota-stop record take, so a completion cannot land
between them; the result files are re-read there, so a result that lands while
the pass waits for the lock cancels a reviewer's end. The hk record is written
first: the pane sweep never sees a `job.lost` hk does not hold, and a committed
hk end whose ledger event failed is repaired with hk's own reason. Each end logs
once with the job and the reason.

### A consult that left its report

A consult that writes `report.md` and stops without `panewire done` would stay
live, with its quota lease, for good. Before the ends above and before it judges
any pane, the pass completes such a consult with that report, by the steps of
`done` (publish, settle, pin, notify), so the owner gets the answer and the
lease is released (hk 10040, `internal/fleet/pane_sweep_consult_report.go`).
The pane then closes by the ended-job rule. All of these must hold on the pass:

| # | Condition | Otherwise |
|---|---|---|
| 1 | `report.md` in the job folder is a regular file, not a link, not empty, within the size `done` uploads (64 MiB), and its mtime is later than the job's newest spawn, reclaim or re-prompt; a re-prompt whose reason is `quota_stop_resumed` is not counted | not completed by this rule |
| 2 | its mtime is at least 6 h old (the decision timeout; no flag or setting) | wait |
| 3 | the pane's row proves this job (the sweep's ownership proof) and is not `working` | wait |
| 4 | the job has no open question, and no prompt or decision answer was delivered to it after the report's mtime; a re-prompt whose reason is `quota_stop_resumed` is not counted | wait |
| 5 | no hub close is open on the job, and its hk record is still `claimed` or `spawned` | leave to that owner |

- "Delivered" is read from the job's ledger (re-prompt, answered decision) and
  from the node store: every prompt whose send was attempted, proven or not,
  at the time the send ended (one still being sent counts as now, for up to an
  hour from its request); first relay deliveries; and each pane a relay may
  have typed into, proven or not (`pane_typed`, kept across restarts). Just
  before each send the relay writes a row of its own (`pane_typing_sends`) and
  removes it once the outcome is recorded; a row that is left, as by a node
  stopped in between, counts like `pane_typed`. A relay still being typed counts
  from memory. A node whose store cannot be read completes nothing.
- An announced quota stop does not block the rule, whether it is older or newer
  than the report: the report is the answer. The quiet timeout keeps its
  quota-stop exception.
- The bytes are read once, through the job folder, and the completion carries
  exactly those bytes and their digest. Conditions 1, 3, 4 and 5 are proved
  again (3 from a fresh pane list) under the end lock and the operation lock, so a `panewire done` running at the
  same time ends in one completion. A report that changed meanwhile waits for a
  later pass.
- `job.completed` carries `completed_by:"node"` and
  `reason:"consult_report_idle"`; the notice to the owner lane is what `done`
  sends, and a failed upload is handled as `done` handles it (the job completes
  and the report stays on disk).
- A failed hk completion is not handled as `done` handles it: until hk has the
  record `completed`, nothing is announced, the lease is kept and the pane is
  not closed, and a later pass tries again.
- The pass writes `job.consult_report_completing`, naming the report's digest,
  before the first step. Once hk holds the record completed with that report, a
  later pass finishes the completion from the receipts `done` keeps. It needs
  neither the pane nor `report.md`, which may be gone or hold other bytes by
  then: conditions 1 to 4 are not asked again, and a completed record never
  completes other bytes. A report that was never uploaded and is gone is
  announced with no document.
- The ended-job close would take the pane of a stopped consult long before its
  report is 6 h old. While the report passes condition 1 and is younger than
  that, and hk has not ended the record and the pane is still listed, the pane
  is not closed. It is also kept while a completion is unfinished, and on a pass
  that could not decide because a read, a lock or a step failed.
- The job's watcher ends an announced quota stop as `lost` after its hand-off
  grace, hk takes only one terminal write, and that end releases the lease even
  when its hk write fails. So the watcher leaves the consult to this rule: while
  the pane is listed, the report passes condition 1 and it is younger than 7 h
  (the 6 h and an hour of sweep passes); and, at any age, while a completion
  this rule started is unfinished (hk holds it or cannot be read, or the listed
  pane's report is still the bytes it named and hk has not ended the record
  another way).
- A consult whose pane is gone before the settle step still ends as `pane_gone`.
  Reviewers and implementers are not judged by this rule.

## Failed spawns

A spawn that fails after its pane opened writes `job.cleanup_pending`, and
usually `job.cleanup_refused`, and never `job.spawned`. Without this rule no
pass takes such a job: its pane stays open, its hk record stays `claimed` and
its quota lease is not released (hk 10039,
`internal/fleet/pane_sweep_failed_spawn.go`). A job revoked, handed off or lost
before its `job.spawned` was written may hold no cleanup record at all, only
`job.pane_opened` or `job.brief_submitting` (hk 10224).

A job is a **failed spawn** when its newest claim is followed by no
`job.spawned` and no `job.reaped`, and by either a cleanup record, or a
revocation, hand-off or loss. A claim with neither may still be starting. Every
role counts. The pass judges it only when its newest event of any kind is at
least 24 h old: before that the hub, a retry or a reconciliation may still own
it. No flag or setting changes the age.

The end the ledger holds decides what the pass does:

| Terminal event after the claim | Pane | Job |
|---|---|---|
| none, or this rule's own `job.lost` | the table below | end |
| `job.revoked`, `job.handed_off`, any other `job.lost` | the table below | no second end event and no hk end; release the lease if it is still held, then reap |
| `job.completed` (the spawn was recorded failed but the worker ran) | the table below, only when the job's hk task is ended, or names another job that is not its ancestor, or the job has no task; otherwise keep | as the row above |
| `job.joined`, `job.escalate` | keep | keep |
| `job.reaped` | not judged | not judged |

A later `job.revoked` or `job.handed_off` overrides an earlier join or
escalation. A re-prompt after an end makes the job live again, and a completion
only half written (`job.record_settled` without `job.completed`) is not judged.
A `job.completed` with no cleanup record is not a failed spawn. A task that
cannot be read keeps the job for the next pass (`task_read_failed`), as does a
chain that does not resolve (`pr_state_unknown`); a task that is open and names
this job, an ancestor or nobody keeps it as `task_bound`. The task is asked
again after the screen save and the settle, right before the close.

The pane is the newest non-empty `pane_id` of the cleanup records, and the label
theirs; with no cleanup record, the pane and label of the newest
`job.pane_opened` or `job.brief_submitting`. A record with no label leaves the
claim's. The lists are the agent, pane and tab lists of the herdr session the
attempt's records name, else the node's.

The pane is in its **own tab** when the tab list has that tab once, it carries the
label, and it is the tab the attempt's `job.pane_opened` or
`job.brief_submitting` record names, if one does. A reused pane id can carry the
same agent name, so both rows that close need it.

| What the lists show | Pane | Job |
|---|---|---|
| a list could not be read | keep | keep, next pass |
| pane listed in its own tab, agent row named as the label, status idle or done | close | end |
| pane listed, agent row named as the label, any other status | keep | keep |
| pane listed in its own tab, no agent row, the tab holds only this pane | close | end |
| the agent list names the pane by the label, but the pane list does not, or has it in another tab | keep | keep |
| pane listed, and none of the rows above | keep: not proven ours | end |
| pane in neither list, or no `pane_id` recorded, and no agent or tab carries the label | none | end |
| pane in neither list, or no `pane_id` recorded, but an agent or tab carries the label | keep | keep |

- An open question of the pane keeps both (the #563 guard). The pass looks again
  after the last list read, before it closes or ends anything. The question
  window starts at the attempt's claim, and a pane that an earlier attempt's
  `job.spawned` named does not hold this one.
- A close needs the same proof on two reads across the sweep's settle (2 s), and
  saves the pane's screen first. Only a failed spawn with a listed shell and
  no agent can close without a screen. Its `herdr pane read` must fail with
  `pane_not_found` and `herdr pane get` must return that pane with a non-empty
  `restore_error`. The close logs `screen=unavailable reason=restore_error`.
  Both list reads must still agree on the shell alone in its own tab.
  Other read or save errors keep the job as `screen_save_failed`. A failed
  close keeps it as `close_failed`, even on `pane_not_found` while listed.
- Once herdr answers the close, the pass writes `job.failed_spawn_closed` with
  the pane. With that record, a later pass ends the job once the pane is in
  neither list, whatever else still carries the label, and does not wait another
  day for the record. A failed close writes none, so an agent or tab that carries
  the label still keeps the job: the pane may only have moved to another id.
- A job whose ledger already holds its end writes no `job.lost` and no
  `failed_spawn` end. An hk record still `claimed` or `spawned` is repaired to
  the ledger's end with the ledger's own reason: `lost` with the reason of the
  attempt's newest `job.lost` (`job_lost` when it names none), else `job_revoked`, `job_abandoned`, `job_superseded` or
  `job_handed_off` (never a revocation's free text), or `completed`, written
  `spawned` first when the record is `claimed`, since hk completes only a
  spawned record. A failed write keeps the job (`hk_write_failed`). The reap
  records the same reason.
- The end runs under the end lock and then the job's operation lock, with the
  ledger re-read there and unchanged. For a job with no end, an hk record that is `claimed` or `spawned`
  becomes `lost` with `end_reason` `failed_spawn`; no record, or a record already
  terminal, is left as it is. Then come the final `job.lost` with the same
  reason, the quota lease release and the reap. The `job.lost` names the claim's
  owner lane, the owner epoch and the agent label, without which the node does
  not relay it to the hub as this job's loss. It names no owner lane, and so is
  not relayed, when hk holds the job `completed` or its record names a successor,
  or the job was replaced. A job whose owner grant or attempt changed by then is
  kept for a later pass.
- The hub keeps the relayed `job.lost` in hk only: the owner lane's inbox,
  unread count, wake and pane never see it, and hk lists the row delivered
  `hub` / `filtered:failed-spawn-ended`
  ([quiet delivery](quiet-delivery.md#records-kept-in-hk-only), hk 10241).
- hk is written first. A failed write or lease release leaves the rest for a
  later pass, and a repeated pass writes nothing twice. Once hk holds this
  rule's end, or the job's `job.lost` is written, a later pass finishes it
  without judging the pane or a question again; a written `job.lost` does not
  wait another day.
- This rule removes no worktree; the separate daily checkout sweep still applies
  its own rules (see Checkout sweep).
- Each ended job logs one line, `node ended a failed spawn`, with the job, the
  pane, whether the pane was closed and the reason. A job kept past its day logs
  `failed spawn kept` with why.

A job with a `job.spawned` after its newest claim is judged by the other rules
of this document, also when that record was written after the job's end.

## Completed job revived

Before any close decision, a pass revives a completed job whose pane is busy
again (`internal/fleet/completed_revive.go`, hk 5799). The pane must have been
seen not working after the job's completion, and must now be working on the
job's own agent session and cwd, with no other job bound to it since. The revive
writes `job.reprompted` with reason `completed_pane_busy` and starts the job's
watcher rearmed; a revived pane is not closed in that pass. The rule and its
limits are in `docs/quota-stop.md` ("A completed job that its owner
re-prompts").

The revive acts only when every job ledger under the jobs root reads, since an
unreadable ledger may be the job now bound to the pane. A directory with no
`events/` is not a ledger (a submitter's `submission.json`, a lead's or
reviewer's inbox) and does not stop it (hk 7498: such folders on mac-dev had
stopped every revive there since 11-03). A ledger that exists and cannot be read
still stops it, and each pass that has a completed job to judge logs
`completed jobs not revived reason=job_unreadable unreadable_job=<id>`.

**Keeping a re-prompted completed author.** A completed author's pane is kept
past the deadline by its task binding (unless it has no PR, below), its open PR
(below), or by the revive.
Prompting the pane is enough for the revive: once the pane has been seen idle
after the completion
and is then seen `working` on the job's own session and cwd, the job is live
again and no deadline applies to it. A node pass runs every five minutes by
default (`--task-pane-sweep-interval`), so a prompt answered within one pass
interval may never be seen working; one that keeps the pane busy longer is.

## Candidate selection

The local pass considers jobs that are not reaped whose pane a `job.spawned`
names, of every role but `lead`, a job with no recorded role among them. A job
of any role but implementer is a candidate once its own job record ended it — a
`job.revoked`, `job.completed`, `job.handed_off`, or `job.lost`, including a
quota stop the hub hands to a replacement in a new pane (watch_quota_stop.go) —
and is judged by that end alone: no task, no open PR, no completed-author
notice. While it is live it is no candidate. An implementer is a candidate while
it could end: its bound hk task is read, and the job's own record decides too.
A `--keep` job is swept only when its role is `implementer`, `reviewer` or
`consult`.

An implementer's task is the claim's task id, or, for a fix author whose claim
names no task, the parent job's task from the node's job record or handoffkeep
record. If no task resolves, a live job stays with `reason=no_task`. A task
ends when its category is `completed` or `canceled`; if no category is
present, `merged`/`done` and `dropped` state names decide. A task read that
fails keeps the pane as `reason=task_read_failed`. A job's own `job.revoked`,
`job.completed` or `job.handed_off` record is an end; a reprompted job is
live again. A lost implementer ends only when its `job.lost` announces a quota
hand-over — the replacement works a new pane; any other loss keeps the pane
while its task names it (see [Task taken over](#task-taken-over)).

Under decision 559 A, an implementer ends its turn after READY and after each
findings reply. Its pane can stay idle until the next lane event delivers
findings. The task's PR links can arrive late or be absent, so the sweep keeps
a completed implementer as `reason=task_bound` while its task is open and
`refs.job_id` names that job. This keep applies after the idle grace and past
the close deadline. An unreadable task keeps the author as
`reason=pr_state_unknown`. A terminal task or a binding moved to another job
ends the task-binding keep. A successor, an explicit `job.revoked`, and
`--keep` jobs follow their existing close rules. A binding that still names the
job's parent or an ancestor in its `--parent-job` chain (a fix author whose
rebind failed) has not moved: that author waits on its open PR as below, and a
chain whose records do not prove where it ends keeps it as
`reason=pr_state_unknown` (hk 7573).

**Completed authors without a PR.** A job that never had a PR (a capture, a
study) has nothing to wait for, yet its task binding kept its pane for as long
as nobody closed the task (hk 10036). The `task_bound` keep therefore does not
apply when all of these hold, each proved on the same pass:

| # | Condition | If it cannot be proved |
|---|---|---|
| 1 | one hour or more since the job's end time (its newest completion; a revival or reprompt restarts it) | keep, `task_bound` |
| 2 | the ledger holds a `job.report_published` receipt for the newest completion (the relay's copy of the completion names the report by its key) | keep, `task_bound` |
| 3 | the task's state is not `reviewing`, and hk's change list for the task was read and is empty (open, merged or closed changes all count as a PR) | keep: read failed `pr_state_unknown`, otherwise `task_bound` |
| 4 | the job has no `job.joined` record | keep, `task_bound` |
| 5 | no `refs/pull/*/head` on the worktree's origin equals the worktree HEAD or its branch tip on origin (one `git ls-remote`, bounded like the sweep's other git reads; hk can miss a PR link) | match: keep, `task_bound`; read failed or no readable worktree: `pr_state_unknown` |
| 6 | the pane's row is not `working` and the job has no open question | keep, `task_bound` |

Conditions 1, 2, 4 and 6 and the task state are checked first; the change list
and origin are read only when those hold. The close is the ordinary one
(ownership proof, screen saved, close, job record), with conditions 1, 4 and 6
checked again with the job's events lock held through `herdr pane close`, so no
join or re-prompt is written between that check and the close; a lock another
writer holds keeps the pane as `job_changed`. The hk task is not changed. The owner
lane gets the [completed-author notice](#close), which says
`no PR recorded, completed <N>h ago`, the whole hours since the job ended. A
`--keep` job, a replaced job, a reviewer, a consult, a binding moved to another
job and a task with any change keep the rules above and below.

A task-derived end, and a completed author whose task carries no job binding,
waits while its worktree is on an open PR. The sweep reads the task's handoffkeep
changes. If the list has no open PR, the close goes ahead without inspecting
git (hk 4962). When an open PR exists,
the sweep reads the worktree HEAD and its branch tip on origin. The worktree is
on an open PR when the change's recorded head equals one of those commits, or is
an ancestor of one (`git merge-base --is-ancestor`, run in the worktree): hk
records the head when it polls the PR, so it trails a push, and the pane of an
author that just pushed is still the PR's (hk 7498). A match is logged as
`reason=open_pr`. An unreadable change list, an unreadable worktree or origin
while an open PR exists, or a recorded head git cannot judge (an open change hk
holds no head for, an object this clone does not hold, a head that is no commit
id, a git run that fails) is `reason=pr_state_unknown` — never "no open PR". A
change whose repository is not the worktree's origin still matches by ancestry
(hk names a fork PR by its base repository, while the author's origin is the
fork), but a head of such a change that git cannot judge does not make the
answer unknown. A recorded head that
is neither equal nor an ancestor (another branch's PR, or a force-push that
rewrote the history) is not the worktree's; for a force-push only the revive
keeps the pane. A job that joined its own PR (`job.joined` names its number)
is matched to that change only, while that change is open: a branch merely
based on another open PR's head (a stacked branch) is not kept by that PR
(hk 7510). A job that names no open PR of its own keeps the whole change list,
so the ancestry rule above applies to it. Git and hk cannot tell such a stacked
branch from a worktree pushed past its own PR's head (hk holds no head ref), so
a stacked branch with no joined record stays kept while the PR it is based on
is open. A completed
fix author's task is its parent's; if a named parent cannot resolve to a task,
its pane stays with the owner. A task's change list is read at most once per pass.

A `--keep` pane closes a day after its end (operator decision 268): an
implementer's task-derived end counts, and an open PR or a live task does not
hold it once that end is a day old.

A job that never emitted `job.spawned` — a design session, a desk pane, a
shell — has no recorded pane and is never a candidate. A job a successor
replaced is a candidate whatever its state (see Replaced jobs).

## Ownership proof

A pane is the job's own when herdr's row with the recorded pane id proves it
(operator decision 265). When `job.spawned` recorded a harness session id, that
row's `agent_session.value` normally has to match. Copying a Claude conversation
to another account gives the same pane a new conversation id. Only the
ended-job sweep close and its stale alarm accept this change. A different id
keeps the pane as `reason=session_mismatch` unless all these checks pass.

- The pass observes the job's pane id, exact name and matching nonempty tab,
  status `idle` or `done`, a nonempty conversation id and a nonzero
  `state_change_seq`. The hour starts when the listing returns. A change
  of herdr session, pane, name, tab, conversation id or sequence starts a new
  hour. A missing or ineligible row, a failed main listing or leaving the
  candidate set discards the observation. herdr advances the sequence on
  every status change, even work that starts and finishes between passes.
- The same row still qualifies and matches that observation on each proof.
  Both locked checks must still prove the observed copy. A return to the
  original id during this close attempt cancels it and discards the hour.
  The node's herdr session must also match any nonempty `herdr_session` on
  the receipt. The row's cwd and harness kind must be present and match the
  current `job.spawned` receipt's `cwd` and `harness_session.kind`.
- If `job.claim`, `job.claimed`, `job.reclaim`,
  `job.duplicate_override`, `job.placement`, `job.pane_opened`,
  `job.brief_submitting` or `job.brief_sent` follows this job's latest
  `job.spawned` in ledger order, the sweep keeps the pane as
  `session_mismatch` and excludes it from the stale count even after
  `job.spawn_retryable`.
- The sweep reads the raw events of every other job, including placement-only
  and taskless jobs. It skips directories without `events/`. An empty or
  unreadable ledger, an owner epoch read error or an epoch change across the
  read keeps the pane.
- Any `job.pane_opened`, `job.brief_submitting`,
  `job.brief_sent` or `job.spawned` in another job's ledger
  keeps the pane if it names this pane id with a missing, empty or matching
  `herdr_session`, or records the copied conversation id on any pane or
  route. The sweep checks the whole history. The label, timestamp, order,
  cleanup result and later attempts cannot cancel a match.
- A full hour must pass from the first matching observation or, for `--keep`,
  the later of that observation and the day deadline. The ordinary grace
  and close deadlines still apply. A fresh refusal discards the observation.
  The close log records both `recorded_session` and `continued_session`.

A pane that any other job's ledger names on the same herdr session, however
old, is kept as session_mismatch and is not in the stale count, until that
job's directory expires or someone runs panewire reap --job; a launch record
that names no pane also keeps it.

Work can start between the final listing and `herdr pane close`. No listing
can close that gap. After a herdr server restart the counter may repeat. If
the same number returns with the same session id, pane, name and tab on the
same route, the sweep can wrongly retain the earlier hour.

A receipt that recorded no session proves the pane by the facts `panewire reap`
uses, because there is no session to compare. It recorded none when it predates
the field, or when the spawner could not read the pane's session and wrote the
placeholder `id: "unknown"` with `source: "unavailable"`
(`internal/fleet/harness_session.go`). The fallback needs the row to carry the
job's exact name and tab and not to be working — every status but `working`, as
`panewire reap` decides, so a `blocked` or `unknown` row closes and only a
`working` one keeps the pane. A row that fails any of the three keeps the pane
as `reason=session_unrecorded`, past the deadline too: a renamed row is another
agent's, and a working one is a pane still in use. Unlike `paneSweepMatches`, an
unnamed row that merely sits in the job's worktree does not satisfy it: with no
session, the name is the only identity the close has.

Merging the placeholder as if it were a session is why the sweep left ended
reviewer panes open on desktop (hk 4904): `unknown` matched no live row, so
every pass kept the pane `session_mismatch` and no pass ever closed it.

The close checks ownership on the pass's listing before saving the screen,
then under the node's command lock on fresh listings before and after reading
session usage. The last check immediately precedes `herdr pane close`.

No row at all is no proof. If `herdr pane list` also lost the pane, the job is
reaped as `pane_gone`. A pane it still lists closes only as a
[leftover shell](#leftover-shells), and is otherwise kept as
`reason=pane_unlisted`.

## Leftover shells

When an ended job's agent exits, its pane falls back to a bare shell: no agent
row names it, while `herdr pane list` still carries it. The shell stands in the
job's worktree, so a tool that removes merged worktrees keeps that one as in
use. The pass closes such a shell where it has already decided that the job's
pane may close by the ordinary close: the job ended, and every keep and PR rule
passed (`internal/fleet/pane_sweep_leftover_shell.go`, hk 11766). All of these
must hold; otherwise the pane is kept as `reason=pane_unlisted`:

| # | Condition |
|---|---|
| 1 | the job's end is at least 24 h old, by the end time the ordinary close uses (no flag or setting) |
| 2 | no agent row has the pane id, and none has the job's label as its name |
| 3 | the pane list has the pane exactly once; its tab is the one the newest attempt's `job.pane_opened` recorded (a ledger that records none never closes); the tab list has that tab once, with the job's label, and it holds only this pane |
| 4 | `herdr pane process-info` was read: `foreground_process_group_id` equals `shell_pid`, both greater than 0, and the only foreground process is the shell itself, by pid |
| 5 | two reads of 2 to 4, across the sweep's settle (2 s), give the same answer |

The first read comes before the screen is saved; another follows the settle.
The last one is made under the close's locks, after the end intent is written,
right before `herdr pane close`. An agent row that claims the pane on any
listing the pass holds keeps it.

An implementer's shell also stays while an open PR matches its worktree
(`open_pr`), or that cannot be read (`pr_state_unknown`), even where the ordinary
close does not wait on the PR: a task moved to another job, a loss, a hand-off, a
revoke. A replaced job does not wait: the PR is its successor's.

Pane and tab ids are local to a herdr session, so a pane whose `job.pane_opened`
record or spawn receipt names another session than the node reads is kept, and
its screen is not read. A record written to the job while the pass works, such
as a second completion, keeps the pane: the 24 h then count from the end the next
pass reads.

The close is the ordinary [one](#close): the owner epoch and the end are checked
again under the locks, the screen is saved first (a screen that cannot be saved
keeps the pane, and a failed close is tried again), then `herdr pane close`, the
record, the lease release and one `job.reaped`. That record carries
`leftover_shell: true`, and the log line `leftover_shell=true`. The job keeps the
end it has: no second end is written, so a loss that was not final gets no final
one. No lane is told, by the completed author's notice or the replaced job's.
The end intent (`job.pane_sweep_end_intent`) is written before the close, and
withdrawn when herdr refuses it, so a node stopped after the close still reaps
the job as a leftover shell. So does a live job whose task is open again by then:
once the pane is gone it gets its `job.reaped`, and its worktree stays. While the
task cannot be read, the job waits. A pane
still in the job's own tab withdraws that intent instead. Another pane under the
same id, or an agent under the job's name, keeps the job and the intent until it
is gone.

That live job's recovery first writes a [silent close's worktree
hold](#silent-jobs) for the reopened task, keeping the job and the intent
(`worktree_hold_failed`) if it cannot, and removes that hold again if it refuses
the job before the reap. It writes `job.reaped` only once hk has the end, the
job was reassigned or the owner grant is another's; until then the job, the
intent and the hold stay.

This rule takes no shell of a `--keep` job, a `lead` or a live job, nor of a job
whose end waits for the pane to be gone: a recorded takeover or silent close, or
a loss that closes no pane. A failed spawn has
[its own rule](#failed-spawns). An end read from the task, or a replaced job with no end of its
own, is dated by the first pass that saw it, so a daemon restart starts its 24 h
again.

## Report republish

The local pass republishes reports an ended job announced but never put in
handoffkeep: a `done` whose upload failed still writes `job.completed` with the
report's `report_sha256`, so the completion exists while hk holds no document
for it. Before the panes are judged, the pass PUTs exactly the announced bytes
under `done`'s content-addressed key, writes the `job.report_published`
receipt, and pins the terminal record (`report_doc`, `report_sha256`) when the
report is the completing one, as step 3 of `done` does. A report the record
already pins is nothing to republish: hk holds its bytes, and `done` deletes the
local file once the pin lands (hk 3685), so the receipts, not the file, decide.

A report whose file no longer hashes to the announced sha256 is left alone with
`reason=report_changed`: it is still being written, or it belongs to a later
round that only a new `done` announces, and the pass never pins bytes no
completion named. A file that is gone is left with `reason=report_missing`. A
pin write hk did not answer is repeated by a later pass. At most five uploads
and, separately, five pin attempts that write or that hk does not answer run per
pass — a read that answered costs nothing — so a pin hk will not answer can
never hold the upload another job needs; after three unanswered pin attempts,
and at once for a record hk answers as not completed, the report waits twelve
passes between probes rather than holding a pin slot on every one. Each
republished report or refusal is logged once. The upload runs without the
job's operation lock so a worker's `done` never waits behind it; the receipt and
pin writes take that lock only briefly, and a pass that finds a `done` holding it
leaves both writes to the next pass. The ordered `pane.sweep` command does
not republish; only the node's own local pass does.

## Replaced jobs

A job whose job dir holds a `job.replaced` event (its `payload.replaced_by`
names the successor; spawn.go writes it when a successor takes the job's task)
counts as ended, whatever its PR or pane state: the successor owns the task and
the PR. This rule runs before the open-PR keep. Without it, a replaced parent
sitting on a quota error screen, whose successor owns the PR, would be kept
forever (hk 5308).

- The pane closes on the first pass that finds its row matching the job and
  not `working`; `blocked` counts. No grace and no owner-age wait. A working
  pane is kept (`reason=pane-working`) and closes on the first pass after it
  stops. A pane with no row closes through the ownership proof below.
- A pane another job's label or session has taken is refused, as for any
  ended job (`pane-mismatch`, or the proof's reason).
- The close is the same close as any ended pane: the ownership proof, the job's
  end lock (a hub close that owns the end is respected, `hub_close_owns_end`),
  then `herdr pane close`. The sweep issues no close op itself.
- The job's own end is recorded (`lost`, or `completed` by its own record), not
  the successor's task end, even when the task has ended.
- The worktree is kept (`task worktree kept reason=replaced`). The hk task is
  left alone: the last screen goes to `<job dir>/pane-screen.txt` only, and no
  failure rep is recorded for the replaced job.
- The owner lane gets one info line, `[panewire] closed <job> (replaced by
  <successor>) on <host>`, under the event id `replaced-close-<job>`, so a
  repeat is one event.
- A `--keep` job keeps its own rule (hk 5295).

## Task taken over

A new job can take an implementer's task over without a `job.replaced`, leaving
the older one with no end: live and idle, or with a `job.lost` that closes no
pane (`internal/fleet/pane_sweep_taken_over.go`, hk 11681). The older job is
over when it is not `--keep` and all of these hold on the pass:

| # | Condition | If it does not hold |
|---|---|---|
| 1 | its hk task was read and has not ended, in any state that ends a task (an ended task is left to the rules for ended tasks) | keep; an unread task is `task_read_failed` |
| 2 | the task's `refs.job_id` is not empty, is not this job, and is not its parent or ancestor | keep; a chain that does not resolve is `pr_state_unknown` |
| 3 | the pane's row is the job's own and `idle` or `done` | keep |
| 4 | the pane asks no open question | keep |
| 5 | the newest ledger event other than the sweep's own `job.stale_pane_told` and `job.pane_sweep_end_intent` (a withdrawn intent does count), and the newest delivery the node's journals show for the pane, are at least an hour old | keep; journals that cannot be read, or none, keep too |

No quota stop, announced or resumed, holds the pane: the other job owns the
work. The close is the ordinary one (ownership proof, screen saved). Under the
job's end lock, conditions 1 and 2 are read again and then the agent rows, so
a pane that went to work during the hk reads is kept. The node then holds the
pane against a new relay delivery, a delivery in flight keeps it, and 3 to 5
are judged with the job's events lock held; both are kept through
`herdr pane close`. The end intent (`job.pane_sweep_end_intent`) is written
before the close, and withdrawn by a second record (`cancelled`) when a later
check refuses the close, or herdr answers it with an error and still lists the
pane; a close with no answer may yet land and keeps the intent. A withdrawn
intent counts as activity, so the close is tried again an hour later. A node
stopped after the intent,
or a failed hk write, is finished by a later pass from that intent: the pane is
gone from both listings, the attempt and owner grant are the intent's, and the
task, read again right before the reap, still names another job that is not an
ancestor. An unread task keeps the job and its intent; once the task no longer
names such a job, the other rules judge the job. The job is not reaped, and
keeps its lease, until hk has its end; a record hk already holds as terminal
keeps its own `end_reason`, which hk never rewrites. The job ends `lost` with `end_reason` `task_rebound`, `job.reaped`
names the same reason, its lease is released, and its worktree is kept as a
replaced job's is. The owner lane gets one info line, `[panewire] closed <job>
(task taken over by <holder>) on <host>`, under the event id
`rebound-close-<job>`. The hk task is not changed.

## Silent jobs

An implementer can stop without `panewire done`, or be `job.lost` for a reason
that closes no pane (for example `decision_unanswered`), while its open task
still names it. No end of the task or takeover will come until somebody acts, so
the sweep closes the pane 48 hours after the job's last activity (operator
decision 661, hk 11700, `internal/fleet/pane_sweep_silent.go`). All of these
hold on the pass:

| # | Condition | If it does not hold |
|---|---|---|
| 1 | the job is an implementer, not `--keep`, not reaped, not replaced, and is live or its `job.lost` closes no pane | the other rules |
| 2 | its hk task was read, has not ended, is not `reviewing`, and its `refs.job_id` names this job | an unread task keeps it (`task_read_failed`); otherwise the other rules |
| 3 | the task's change list was read and holds no open change, and the ledger has no `job.joined` | keep, `open_pr` or `task_bound`; unread: `pr_state_unknown` |
| 4 | the newest activity is at least 48 h old. Activity is what [the stale step](#panes-left-without-use) counts: every ledger event but `job.stale_pane_told` and `job.pane_sweep_end_intent`, and the newest delivery the node's journals show for the pane | keep |
| 5 | the ledger holds, for that activity, a `job.stale_pane_told` whose notice named the close time (`close_at`), at least 24 h old, so a host that slept or a notice that failed never closes an unwarned pane. A record without `close_at` does not count | keep |
| 6 | no quota stop the job ever announced has a reset that is ahead or less than 48 h past | keep |
| 7 | the pane's row is `idle` or `done` and the [ownership proof](#ownership-proof) holds | keep |

An open question does not hold the pane. A ledger or delivery journal that
cannot be read, or no journal, keeps it.

The close is the ordinary one: screen saved to hk, `herdr pane close`, record,
lease release, `job.reaped` with the reason `silent`. Under the locks the
[takeover](#task-taken-over) holds, right before the close, the task and the
agent rows are read again, then 4 to 7 and the join are judged once more. A
live job ends `lost` with the reason `silent`, in hk and as a `job.lost` with
`final: true`. A job already lost keeps its own end and gets no second one, and
so does an escalated one: it gets no `job.lost`, and its hk record stays or
becomes `escalated`. The hk task is not changed, and the harness session file is
not touched.

A close herdr refuses withdraws its end intent, and so does a later pass that
finds the job's own agent still in the pane: a row the
[ownership proof](#ownership-proof) accepts; for a recorded session, a continued
conversation of the recorded harness kind, with the job's name, the same
non-empty tab, and a non-empty conversation id, in any status; with no recorded
session, the job's name and tab in any status. This allows no close. Any other
row under that pane id, such as another agent, leaves the intent and the
worktree hold as they are. A node
stopped after the close, or a failed hk write, is finished by a later pass
from that intent, while the task has not ended; that pass writes the hold again
first, and does not reap while it cannot.

**The worktree** and its branch stay while the task is open, uncommitted work
included. A `-c` worktree would stay anyway (`task_open_kept`, see
[Worktree](#worktree)), but a job-owned `<job>-checkout` would be removed by the
next [checkout sweep](#checkout-sweep) whatever its task says. So before the
close the node writes `<inbox root>/silent-worktrees/<hash of the path>/<job>.json`
(mode 0600, beside `jobs/`, so the job dir TTL does not take it) naming the
task, and keeps the pane (`worktree_hold_failed`) if it cannot. Every worktree
removal of the sweep passes reads it: the directory is kept `task_open_kept`
while the named task has not ended or cannot be read.

**The notice.** The owner lane, `operator-desk` when the job names none, gets
one `findings` event, id `silent-close-<job>-<unix seconds of the activity>`:
job, task, host, hours of silence, the last event kind, the reason of an earlier
`job.lost` if any, where the screen is, the worktree path, the harness and
session id the ledger recorded, and that the task is still open with no job
working on it (or which job it names by then, that it has ended, or that its
state could not be read). It is sent before `job.reaped` is written, so a node
stopped in between sends the same id again. A failed send warns and is not
repeated.

When the sweep closes a lost implementer's pane (`job_lost`) with no successor
in the ledger or shared job record, it reads the task again. If the task is
open and names this job or none, the owner lane gets one `blocked` event,
`lost-close-<job>-<owner epoch>`, with the loss reason, last screen and
instructions to start a successor from the pushed branch with
`--parent-job <job>`. It names the kept worktree or, for a job-owned checkout,
the last working directory and patch path if cleanup removes it. A failed
task read is reported in the notice. No notice goes out for a task that ended or
names another job, or when the ledger or shared job record, read after it, shows
a successor, a completion or another owner. If the ledger or the shared job
cannot be read, or the shared job's owner fields are invalid, and no other fact
rules the notice out, the sweep warns and leaves the job unreaped: this step
releases no quota lease and removes no lane or worktree, and the next pass
judges it again. The pane is on record as gone, so that pass does not wait for
its id to be free: unless herdr lists the job's own agent there, it finishes the
reap and closes nothing. The [checkout sweep](#checkout-sweep) still judges a
job-owned checkout by its own rules. The sweep sends the notice before recording
`job.reaped` and reuses the id on retry.

## Timing

The local pass runs every `--task-pane-sweep-interval` (default `5m`). A
candidate closes once its end lies at least an hour back — its terminal
event's time, or the first pass that saw a task-derived end — whatever herdr
shows the pane doing or showing (decision 266). A claim, spawn or reprompt
clears the terminal time with the rest of the terminal state, so a job that
completed once and was then revived (another fix round, or a respawn after a
quota stop) dates its new end from that revival, never from the old
completion. Inside that hour the pane may
still close the old way: after it stayed `idle` or `done` for
`--task-pane-sweep-grace` (default `10m`; `blocked` never counts). A working,
renamed or missing pane resets the grace, as does a daemon restart. When the
end is the implementer's own announced quota stop, that idle grace counts
from the later of the first idle sighting and the `job.lost` event's own
time — an unreadable event time counts as the pass's now — while the hour
deadline is unchanged. When the task itself ended, the end stays task-derived
and keeps the base grace even if the implementer's record is an announced
quota stop.

The hub's maintenance ticker additionally orders `pane.sweep {"age_s": N}`
every `--pane-sweep-interval` (default `10m`) with `N` from `--pane-sweep-age`
(default `60m`); the node runs the same unified pass with `N` as the deadline.
Only the hub may issue `pane.sweep`. The ordered and local passes share one
mutex on the node, and the close itself holds the node command lock, so a
close never interleaves with another acting node command.

## Close

Before `herdr pane close` runs, the pane's last screen is read and uploaded
to handoffkeep as `screens/<job>/pane-screen.txt` (the explicit pane.capture
document contract, capped at hk's document bound). A screen hk stores only as
a cut tail keeps its whole copy in `<job dir>/pane-screen.txt`, mode 0600. A
replaced job's screen is never uploaded: it stays in `<job dir>/pane-screen.txt`
(see Replaced jobs). A completed author's screen is kept in both: hk's document
and `<job dir>/pane-screen.txt` (hk 7498); the local copy goes with the job dir.

A completed implementer's pane closed on its deadline, or as one with no PR, while
its task is still live tells the job's owner lane once, after `herdr pane close`
succeeded: one info lane event (event id `completed-author-close-<job>-<pane>`,
cause `completed_author_close`) naming the job, its task, the pane, the reason
and where the last screen was saved (only the places it was). The reason names
what was checked: `no PR recorded, completed <N>h ago` for a close as a
completed author without a PR (Candidate selection), even one made on an idle
pane before the deadline; `no open PR matched its worktree` only when the
open-PR match ran over the task's changes; a `--keep` pane closed at its day
deadline says `--keep day deadline, open PRs not checked`, and a job with no
worktree or no task says `no worktree or task, open PRs not checked` (hk 7510).
A close after rebinding reports `task bound to another job`. Any other idle
pane's early close sends nothing, and a job a successor names gets the replaced
close's notice instead. It is built with the same owner-notice arguments as the
replaced close (`ownerInfoEmitArgs`), so the hub applies the job's
`--owner-notify` mode. A close after the task ended sends nothing.

Only a failed pane read, or a failed local write, keeps the pane as
`reason=screen_save_failed`; a close that fails keeps it as
`reason=close_failed`. Both retry on the next pass. hk's secret guard is the one
refusal that is a property of the screen's bytes (`secret_like_content`), so it
is not retried: the whole screen is written to the job directory and the close
goes on — the rule `pane.capture` already applies to a failed upload (hk 4904).
Every other hk answer is about the moment — a 5xx, a rejected credential, a
Cloudflare login redirect — and may succeed on the next pass, so it keeps the
pane as `screen_save_failed` and retries. So does an hk that is unreachable or
unconfigured.

A pane re-proven by a recorded session is closed regardless of its status,
composer contents, screen changes, or a question-like display: the job's end
plus the session proof is the authority for this path. (A pane re-proven by its
name and tab alone needs the not-working status the ownership proof above
requires.) That differs from the explicit
`pane.close` node command, whose `question_job` guard (#563) keeps a pane a
finished reviewer may have left a question on for the general case — the
sweep's proof is stronger than what an arbitrary close request carries, so
the guard does not apply here.

After the close the job's end state is written to its hk record when it never
reported one (`completed` for a completed task, `lost` for a canceled one),
its usage figures are recorded, its quota lease and lane are released,
`job.reaped` is recorded, and the worktree tail runs as below.

## Kept-pane accounting

Every pass writes the node_exporter textfile
`<node state dir>/metrics/panewire_panes.prom` atomically, holding

    panewire_ended_job_panes_open{reason="..."} N

for each reason an ended-job pane past its deadline is still open —
`session_mismatch`, `session_unrecorded`, `pane_unlisted`,
`task_read_failed`, `pr_state_unknown`, `screen_save_failed`,
`close_failed`, `herdr_unreadable`, `job_unreadable`. Reasons
that are a final state in themselves (`session_mismatch`,
`session_unrecorded`) are counted whenever they keep a candidate, not only
past the deadline; `open_pr`, `grace`, `no_task`, `job_changed`, `pane_gone`
and the `pane-<status>` idle reasons are never counted. A pass that judged no
candidate writes an empty file so a stale reason clears. The host label comes
from Alloy's `instance` label; panewire writes none. Each pass also logs one
structured `ended job panes open` line with the counts. The node has no
`/metrics` endpoint; Alloy's textfile collector reads the file.

Alloy's textfile collector reads `*.prom` from `FLEET_TEXTFILE_DIR`, and on
Linux it runs as its own user, which cannot read that 0600 state-dir copy. When
the node daemon's own environment sets `FLEET_TEXTFILE_DIR`, each pass also
publishes the same body to `$FLEET_TEXTFILE_DIR/panewire_panes.prom`, atomically
and at mode 0644; the state-dir copy stays. The directory must already exist
and be writable by the node's user and readable by Alloy; panewire does not
create it. A failed publication never fails the pass and logs one warning per
reason (`dir_missing`, `dir_unwritable`, `write_failed`) per daemon run.
Setting the variable for Alloy does not set it for the daemon; add it to the
daemon's service environment too (deploy/alloy/README.md).

## Stale-pane alarm

The textfile needs Alloy, and a host without it kept 14 finished panes with
nothing said. Each pass therefore also counts the panes a host is collecting —
the count the hub alarms on (hk 4904).

A **stale pane** is one the pass admits as a candidate whose job its own record
ends (`paneSweepClosed`) at least 24 hours back, whose row herdr lists as the
job's own by the same ownership proof the close uses (`closeOwnershipProof`) and
shows not working (`idle` or `done`), and which this pass neither closed nor kept
for a reason that is not a failure. The count uses the pass's listing. A copied
session that passes the [ownership proof](#ownership-proof) counts if
`herdr pane close` fails. A refusal at any check excludes that job even if
the earlier listing proved ownership. A busy end lock counts as a failed
collection if the fresh row and ledger still prove the copy. The next pass
can retry with the same observed hour. An old job's refusal cannot hide the
current owner's failed close on a reused pane id. Each pane counts once,
and a pane removed this pass is excluded for every job. The same limits
apply to the count. Work may begin after the final listing, and a server
restart can reuse the sequence for the same session id, pane, name and tab.

The count also checks `idle` or `done` on the row carrying the job's pane id.
When the recorded session matches, the deadline close can still prove a
renamed or moved pane, so its failed close counts too. Per-reason counts in
`panewire_panes.prom` still name those refusals; they are the diagnostic gauge,
not the alarm. The count also requires the candidate's own close deadline to
have passed — the pass's age (an hour locally, or the hub's `--pane-sweep-age`,
up to 365 days) or a kept pane's day — so a sweep age longer than the alarm's
day never makes the alarm fire on a pane the sweep is still waiting on. A stale
pane is therefore one the sweep should already have closed. The job's own end
is the predicate, not any terminal event: a job whose terminal record
does not end it — an implementer loss with no quota hand-over, a `job.joined` —
is judged by its live task and may be kept legitimately, which must never latch
the alarm. So is a pane the pass kept for a reason that is not a failure: a
completed author waiting on its open PR (`open_pr`), an implementer with no
task (`no_task`), a pane inside its grace. Those are deliberate keeps that hold
for as long as their reason does, and counting them would keep the alarm raised
on a host the sweep is handling correctly. The count includes a `task_bound`
author once it meets the stale criteria, so a forgotten author is surfaced.
The count is taken after the pass's closes, so a pane closed in the pass is not
reported either. A pass that could not read herdr reports nothing and leaves
the last count standing.

The pass hands the count to the node, which publishes it on its heartbeat as
`ended_panes` — only to a hub that advertised `hub.features` `ended_panes`,
since the heartbeat is a closed payload and an older hub drops it. A node that
has not run a pass reports nothing; a sweep turned off keeps reporting the last
count it measured, which is the count the hub then cannot lower.

The hub turns the count into one alarm per host: any value above zero is an
incident, delivered through the hub's alert path with reason
`ended_panes_open` (WARN, and INFO `recovered_ended_panes_open` when it drops),
after the shared two-observation debounce, like a failed local check. The
count is not placement capacity: a host is not admitted fewer jobs because it
holds finished panes (operator decision for hk 4904).

Each pass logs the count as `stale` on its `ended job panes open` line.

The alarm stays as it is and counts only the sweep's own candidates; the full
list of a host's panes left without use is the next section.

## Panes left without use

The sweep closes what it can decide. A pane of a live job, or of a job that
stopped with no end event while its task still names it, is for a day or more
neither closed nor counted, and on a host the hub does not alarm nobody hears of
a stale pane. So the node runs one
more step at the end of its own local pass, after the closes, on a fresh
`herdr agent list` (`internal/fleet/pane_stale_told.go`, hk 11660). A
hub-ordered `pane.sweep` does not run it, and neither does a local pass that
could not read the jobs root. The step closes nothing, ends nothing and types
into no pane, and it changes neither `ended_panes` nor the alarm above.

A job folder on the host counts when all of these hold on the pass:

| # | Condition | Otherwise |
|---|---|---|
| 1 | the job has no `job.reaped` after its newest claim, and its role is not `lead` | not listed |
| 2 | herdr lists exactly one agent whose name is the job's label in the ledger (the job id when the ledger has none), and its pane id is the one the ledger records last (`job.spawned`, else `job.pane_opened`, else `job.cleanup_refused` or `job.cleanup_pending`), the newest claim's records first. The label is that record's, else that claim's. A tab that record names must be the row's too, and no other job may have a newer record of that label and pane (labels and pane ids are used again) | not listed |
| 3 | that row reads `idle` or `done` | not listed |
| 4 | the job's newest activity is at least 24 h old: the newest event of the ledger, of any kind except this step's own record, or the newest delivery the node's journals show for the pane | not listed |
| 5 | the job has no announced quota stop whose reset is still ahead or less than 24 h past | not listed |

Every role but `lead` counts, live and ended jobs alike, `--keep` included, and
an author waiting for its PR too. A ledger or journal that cannot be read
leaves that job for the next pass with a warning, and an unreadable agent list
leaves the whole step; neither ever sends a notice.

**The notice.** Each stale pane is told once to the job's owner lane,
`operator-desk` when the job names none, as a `lane.event` of type `findings`.
The one line names the job, its task or `no task`, role, host, pane, hours
since the last activity and the last event kind, and why the sweep does not
close the pane — the first of these that holds:

| Reason | When |
|---|---|
| `role not swept` | the job's role is none of `implementer`, `reviewer`, `consult`, the job is live or `--keep`, and the pass did not judge the pane. The role of a pane named by a `job.spawned` is read as the sweep reads it (an older `worker` or `tester` receipt is an implementer's, a `counsel` one a consult's); any other is read as recorded |
| `failed spawn` | no `job.spawned` names the pane |
| `lost: <reason>` | an implementer whose `job.lost` closes no pane and whose task's `refs.job_id` still names it; `<reason>` is that of the attempt's newest `job.lost`, or `no reason recorded` |
| `no end recorded` | no record ends the job for the sweep ([Candidate selection](#candidate-selection)) |
| the pass's keep reason | for example `task_bound` or `open_pr` |
| `not judged` | none of the above, and the pass logged no reason |

It names the job by its id and ends with what to do:

| Job | What the notice says |
|---|---|
| reason `no end recorded` or `lost: <reason>` | finish it with `panewire done`, or give it up with `panewire jobs close --lane <owner> --job <job>` (by hand as below where `jobs close` refuses). For an implementer with a task and no `--keep` it adds that the sweep closes the pane itself when its task ends or another job takes the task |
| no end record | finish it with `panewire done`, or close it as below |
| it records an owner lane and is not `--keep` | close it with `panewire jobs close --lane <owner> --job <job>` |
| no owner lane, or `--keep` | close the pane by hand on that host, because `jobs close` refuses it: `no owner lane` or `--keep` |

A job with an end record is offered no `panewire done`, but for `lost: <reason>`:
it is not finished again.

For a job that meets conditions 1 to 3 of [Silent jobs](#silent-jobs) the notice
ends with the UTC time the sweep closes the pane, and says that a prompt to the
pane restarts the time. That time is 48 h after the activity, not earlier than
24 h after the notice, nor than 48 h after an announced quota reset. When hk
cannot say whether 1 to 3 hold, the sentence states them as its condition. Every
other pane left to a lane has no time limit.

**Once.** The event id is `stale-pane-<job>-<unix seconds of the newest
activity>`, with `-close` after it when the notice names a silent close's time;
the record then holds that time as `close_at`. A job told without one, which
[Silent jobs](#silent-jobs) conditions 1 to 3 have since come to cover, is told
once more, with the time; this needs hk to answer. After the emit succeeds, or answers that the id is a duplicate,
the step writes `job.stale_pane_told` with that activity time to the ledger,
and the job is not told again until it has newer activity and another idle
day. A failed emit writes no record and is tried again on a later pass, at
most once an hour per job. The record is no end, revival or activity: the
sweep, the failed-spawn quiet age, the stall scan, the hub job index,
`job.result`'s activity count, `panewire prune` and the job dir TTL all skip
it.

**The list.** A host's stale panes are one hk document,
`ops/stale-panes/<machine id>`, replaced as a whole: the machine, the time,
the count, and per pane the job, task, owner lane, role, pane, last activity,
last event kind, reason and when it was told (`null` until then). The node
writes it when anything but the time changed, and once a day otherwise, so an
empty list with a recent time says the step runs. A failed write warns and is
tried again on the next pass.

## Long runs with nothing pushed

A worker that stops loses the work it has not pushed, and nothing else looks at
a busy one. So after the stale panes the node's own local pass runs one more
step (`internal/fleet/long_run_notice.go`, decision 682): it tells the owner lane
once about an implementer that has run past its bound with no end record and
nothing pushed since it started. A hub-ordered `pane.sweep` does not run it. The
step stops nothing, types into no pane, closes nothing and ends nothing.

A job folder on the host is told when all of these hold on the pass:

| # | Condition | Otherwise |
|---|---|---|
| 1 | the newest claim has a `job.spawned` of role `implementer` that carries the `tags` field (a list, possibly empty), and there is no `job.reaped` | never: a job started by an older version is not judged |
| 2 | no `job.completed`, `job.escalate` or `job.lost` anywhere in its ledger. A `job.lost` that only announces a quota stop (`quota_stop`, not final) is not one: conditions 3 and 4 judge it | never: it has reported |
| 3 | no unanswered decision (the pane asked since its spawn, nothing resumed or answered it, and it is younger than the [decision timeout](r21-lane-event.md)) and no announced quota stop whose reset is ahead | wait |
| 4 | the time since the start is at least the bound: 2 h, or 4 h when a tag is `blender`. The start is the newest of `job.spawned`, a `job.reprompted` with reason `quota_stop_resumed`, and an announced quota reset that has passed | wait |
| 5 | nothing pushed: `git ls-remote origin` gives no head for the branch checked out in the job's `cwd`, or a head whose committer date, read in that clone, is not after the start. A head the clone does not know counts as pushed | never for a push after the start; asked again on a later pass |
| 6 | the `cwd` is there, is a git work tree and its remote can be read | wait, with one warning an hour per job at most; never told on a failed read |
| 7 | there is no `job.long_run_told` in the ledger | never |

A detached head and the remote's default branch are no branch of their own:
nothing can be pushed from them, so condition 5 is not asked and the line says
so.

`tags` in `job.spawned` are the tags of the spawn request (`--tags`), sorted,
`[]` when it named none. An SSH delegation passes them to the executing host in
`PANEWIRE_DELEGATED_TAGS`; a host of an older version ignores it.

**The line.** A `lane.event` of type `findings` with event id
`long-run-<job>`, to the job's owner lane, `operator-desk` when it names none:

```
[panewire] long run with nothing pushed: job <job>, task <id>, host <host>, pane <pane>, 2h05m since the start, changed files 2, commits not pushed 1, last commit <short id> "<subject>" (0h45m old), nothing was stopped
```

The subject is cut at 120 bytes and made one line. A checkout with no branch of
its own adds `no branch of its own (detached head)` or `no branch of its own (on
the default branch <name>)` after the start time. After the emit succeeds, or
answers that the id is a duplicate, the step writes `job.long_run_told` to the
ledger and the job is never told again. A failed emit writes no record and is
tried again on a later pass, at most once an hour per job. The record is the
node's own note, like `job.stale_pane_told`: it is no end, revival or activity,
and every reader that skips the one skips the other.

**The setting** is `long_run_notice` in the node's
[`spawn.json`](config.md), read on each pass, so a change needs no restart:

```json
{"long_run_notice": {"off": false, "bound_minutes": 120, "tag_bound_minutes": {"blender": 240}}}
```

| Key | Meaning |
|---|---|
| `off` | `true` turns the notice off on this node |
| `bound_minutes` | the bound of every job, 120 when absent |
| `tag_bound_minutes` | a bound per tag, `{"blender": 240}` when absent. Given, it replaces that whole default |

The longest bound that matches a job wins, `bound_minutes` among them. Absent,
the notice is on with the defaults. An invalid value (a wrong type, a number of
minutes below 1, a tag name no `--tags` can name) warns once, and the defaults
apply to the whole setting; it never refuses `spawn.json`.

**To turn it off** on a node, add to its `spawn.json`:

```json
"long_run_notice": {"off": true}
```

## Worktree

After it closes a job's pane, the sweep removes the worktree the node
prepared for that job, and the job's local branch with it. A merged end
removes only a clean worktree whose HEAD merged; a non-merged end (a canceled
task, a job closed abandoned or superseded) saves the worktree's changes to
`<job dir>/abandoned-worktree.patch` first and removes it whatever its state
(an orphaned checkout's patch lands elsewhere; see
[Checkout sweep](#checkout-sweep)).
Only a worktree of the clone under the node's own work root is the node's; a
requester's design worktree, a worktree another job still uses, a dirty one
on a merged end, and every remote branch stay.

A successor that completed (or whose PR merged) also releases the hand-over
refs its branch contains (hk 5870), before its worktree goes. The sweep lists
`refs/panewire/handover/*` on origin, fetches the branch's origin tip, and
deletes each ref whose snapshot commit is an ancestor of that tip, with
`--force-with-lease` on the commit it proved. A ref the branch does not contain,
a branch origin does not have, or a job lost or abandoned keeps its ref, and the
sweep logs the reason (`hand-over ref kept`, `hand-over ref released`;
`internal/fleet/sweep_handover_ref.go`). No separate keep marker exists: a
hand-over that failed to push leaves the predecessor's worktree where it is,
with no close, and nothing else records the keep.

A `<job>-checkout` the node prepared from a checkout spec — a consult, a
canonical checkout or a spec spawn — belongs to that job alone: the job's
receipt names the directory and it carries the job-derived name
(`checkoutWorktreeName`), so ownership is proven from the record, never from
the directory name alone. It ends with the job whatever the task did —
answered, failed, lost, abandoned or escalated — because it holds no task's
work: the tail discards it through the same patch-first path, and a detached
checkout's HEAD is kept under `refs/panewire/abandoned/<job>` instead of a
branch delete. A branch checkout — a successor spec's local branch (hk 5118) —
keeps its commits on that branch: the branch is deleted only when its tip is
already on origin. A `-c` worktree keeps its requester's own directory name and
stays under the rules above. The one exception to "whatever the task did" is a
worktree under a [silent close](#silent-jobs)'s hold, which a
[leftover shell](#leftover-shells) recovery writes too: it stays while that task
is open.

## Duplicate workspaces

Every pass, local or hub-ordered, also lists the workspaces of the node's herdr
session, before it judges any pane and whether or not one is due. For each label
that more than one workspace carries it logs one line,
`workspace label duplicated`, with `reason=workspace_duplicate`, the label and
the workspace ids. A spawn that names such a label refuses
([config.md](config.md#workspace-create-and-the-host-lock-hk-4821)). The sweep
only reports: it closes and renames nothing, so a person removes the extra
workspaces. The line repeats on each pass while the duplicate lasts; a pass that
cannot list workspaces reports none. It is not counted among the ended-job
panes.

## Checkout sweep

`panewire node sweep-checkouts --host <machine> --hub-url <url>
--hub-token-env <file> [--hub-cf-env <file>] [--dry-run]` is the operator's
pass over the checkouts that already lie on a node (hk 5091), and the node runs
the same pass once a day
([loops.md](loops.md#daily-kept-worktree-revisit)). It lists every
`*-checkout` directory under the node's work root that is a linked worktree of
one of its clones and attributes each to a job: a readable job record's receipt
cwd first, then, for a record that is gone, the directory a completed spawn in
the node's spawn journal prepared. The name alone attributes nothing.

A checkout with a **job record** is live while the job has not ended
(`job_live`) or herdr still lists the pane of a terminal job that was not
reaped (`pane_open`).

An **orphaned** checkout has no record: the job dir TTL
([job-dir-ttl.md](job-dir-ttl.md)) deletes an ended job's directory whether or
not its checkout still lies on the host, and a spawn that fails before its
claim never writes one. A missing record proves nothing, so an orphan goes only
when all of this holds (hk 6291):

| Proof | Kept as |
|---|---|
| No spawn of the job is still executing on the node | `job_live` |
| hk holds the job as `completed`, `lost`, `failed` or `refused`; any other state is a live job | `job_live` |
| Or hk holds no record and every spawn of the job failed without a pane. An unreadable hk, a record naming another job, or a launched job hk does not hold proves nothing | `job_unconfirmed` |
| `herdr pane list` and `herdr agent list` can both be read | `agents_unreadable` |
| Neither list has a pane with a pane id or label that any of the job's spawns or its hk record names, or one whose directory or foreground directory is the checkout or inside it | `pane_open` |

The node reads hk with its own credential (`handoffkeep_env` in `spawn.json`).
Right before the removal it takes the clone's git operation lock, the one a
spawn's worktree preparation takes (`clone_busy` when it cannot), and checks
the journal and both herdr lists again.

Every checkout that passes goes through the same guarded path as the tail — the
node work root, no other job using it, not a symlink, no ignored state — and a
job-owned checkout is discarded with its patch saved. The patch goes to the job
directory; an orphan whose job directory is gone has it saved as
`<inbox root>/orphan-checkouts/<job>/abandoned-worktree.patch` (mode 0600),
beside `jobs/`. The gone job directory is not made again, and nothing deletes
`orphan-checkouts/` on a timer. A directory that is not the owning job's own
`<job>-checkout` is kept `task_open_kept`, and so is one a
[silent close](#silent-jobs) left, or one held by the recovery of a
[leftover shell](#leftover-shells)'s close, while its task is open.

`--dry-run` reports each row as `would_remove` without changing anything. The
answer is one JSON document of `{path, job, outcome, reason}` rows: `removed`,
`kept` or `would_remove`, in path order. A bad invocation prints what is wrong
and the usage on stderr and exits 2; `--help` prints the usage. A checkout
whose job cannot be attributed (`no_job`), whose job record or herdr list
cannot be read, or whose patch cannot be saved is kept with the reason, so the
pass never removes blind.

## Configuration

Daemon flags (see [config.md](config.md#task-pane-sweep)):

| Flag | Default | Meaning |
|---|---|---|
| `--task-pane-sweep-interval` | `5m` | How often the local pass runs. `0` turns it off; the minimum is `10s`. |
| `--task-pane-sweep-grace` | `10m` | How long a candidate pane must have stayed not working before it closes inside the deadline. |
| `--pane-sweep-interval` | `10m` | (hub) How often the hub asks each node to sweep ended jobs. `0` turns it off; otherwise at least `10s`. |
| `--pane-sweep-age` | `60m` | (hub) How long a job must have been ended before the ordered pass may close its pane. At most 365 days. |

The local pass runs only on a hub-connected daemon with `--hub-jobs-root`. It
reads handoffkeep with the node's own credential (`handoffkeep_env` in
`spawn.json`), the same one `job.mark_lost` uses.
