# Browser cleanup preview

The node lists browser trees and estimates how much resident memory a cleanup
would release. This pass only observes. It runs independently of the
[task pane sweep](pane-sweep.md).

## Setting

Create `~/.config/panewire/browsers.json` for the node user to enable the list.

```json
{
  "scope": "jobs",
  "keep": [
    {"profile": "/work/example/profiles", "lane": "sample-owner"}
  ]
}
```

Choose `jobs` for job evidence alone or `headless` to also judge old,
unclaimed processes. Each keep entry needs an absolute profile folder and a
nonblank lane. The node reads the file every minute. Removing it stops
observations and writes. An invalid setting, including an unknown field,
skips the pass and warns once per file change.

## Observation and verdict

Each minute the node takes a timed process snapshot for the current user.
It omits processes that have exited and ignores read errors outside browsers
and their parent chains. A change of identity or parent in a browser or its
ancestors triggers a fresh snapshot, up to three attempts in the pass.
Persistent changes or other read failures in those chains cancel the pass.

The node also needs the shell of every listed pane. A restart can leave a pane
that herdr could not restore: it stays in the pane list, `process-info` answers
`pane_not_found` and `pane get` answers that same pane with a nonblank
`restore_error`. Such a pane has no shell, so the pass goes on without it, and
a browser whose owner record names it starts its grace. Any other unread pane
cancels the pass.

A node whose passes have failed five times in a row, about five minutes, logs
one warning with the step that failed: `processes`, `panes`, `shell_changed`,
`ledger` or `store`. For `panes` it adds the pane id and herdr's error code,
each empty when there is none. It warns again only when the step changes or
after 24 hours, and logs once when a pass works again. A failed document write
has its own warning.

The observer reads arguments only for browsers. Chromium uses the last
`--user-data-dir=<folder>` or `-user-data-dir=<folder>` before `--`. A final
bare switch selects the default profile. Firefox uses `-profile <folder>`.
Other processes can link a browser to a pane.
The node counts each tree once under its outermost browser.
The row displays the root's profile. A named profile anywhere in the tree
protects the whole tree. In `jobs` scope a default browser profile also
protects the tree, including the standard Linux Chrome Beta and Dev folders.
The local SQLite owner record ties a process to a pane and its shell by
both pid and start time. It survives a parent exit and a restart. The
grace begins at the first successful observation without that same pane
and shell. An open pane resets the grace.

Every five minutes the first applicable rule wins. A recently ended job
still protects its folders until ten minutes have passed. When jobs share
a folder, any live or uncertain job protects it.

| # | Case | Verdict |
|---|---|---|
| 1 | the process list, the pane list, a pane's shell, the ledger or the store could not be read on this pass; an unrestored pane has no shell to read | no verdicts, no document on this pass |
| 2 | the profile is inside a `keep` folder | keep `named_by_lane` |
| 3 | the chain of parents reaches the shell of a listed pane | keep `live_pane` |
| 4 | an owner record exists and that pane is listed with the same shell (pid and start time) | keep `owner_pane_open` |
| 5 | an owner record exists and that pane is gone for less than 10 min | keep `grace` |
| 6 | an owner record exists and that pane is gone for 10 min or more | would quit `owner_gone` |
| 7 | no record; the working folder or the profile is inside the worktree or job folder of a job that is live, or cannot be judged | keep `live_job_folder` |
| 8 | no record; the same for a job that has ended 10 min ago or more | would quit `job_ended` |
| 9 | none of the above and scope is `jobs` | keep `not_from_a_job` |
| 10 | scope `headless`, younger than 12 h | keep `young` |
| 11 | scope `headless`, and a listed pane's shell started before the browser did | keep `may_be_live` |
| 12 | scope `headless`, all else | would quit `no_owner` |

With scope `jobs`, a browser on its default profile is always kept as `default_profile`, before lines 6 and 8. A `--user-data-dir` that is absent, or that names the browser's standard folder, is the default profile. "Inside" compares whole path parts after resolving links.
Line 11 is strict on purpose: a browser nobody claims may belong to any worker that was already running when it started.

## Document

The node replaces `ops/browsers/<machine id>` with a JSON object containing
`machine`, `at` (UTC), `scope`, `rows` and `would_quit_rss_bytes`, the sum
for rows with verdict `would_quit`. All other rows have verdict `keep`.

Each row gives `kind` (`browser`), `name`, `pid`, `started_at`,
`process_count`, `rss_bytes`, `profile`, `cwd`, `owner_pane` and `job` when
known, `verdict` and `reason`. The count and resident bytes include the row's
process and its descendants. Shared pages count more than once. A profile is
`default` for the browser's standard profile or a folder.
Profile and working folders show the home folder as `~`. Other command arguments stay out of the document, store and logs.

A changed row or verdict triggers a write. Memory changes alone wait for
the next change or the daily refresh. A failed write warns and retries on
the next complete pass.
