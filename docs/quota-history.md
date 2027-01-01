# Quota history (hk 12433)

The hub holds only the latest [quota](quota.md) reading of each account per
host. The quota history keeps what that loses: one reading per account and
window each hour, one record at each reset of a long window with the share left
unused, and one summary a week. It is read from the fleet event log and from hk
documents, so it survives a hub restart. Selection, admission, the quota gate
and the [fleet status document](fleet-status.md) read none of it.

`panewire hub run` turns it on. The loop is `quota_history` in the
[loop ledger](loops.md). It wakes every minute and runs one pass at the first
wake of each clock hour. After a start the first pass waits for the first wake,
a minute later, because a hub that just started holds no reading until its
nodes publish again; an hour the stored record already covers is not taken
again.

## Which readings count

A pass takes every stored reading that is fresh by the spawn gate's rule (the
pool's fresh window and a live publisher). One account held by several hosts
gives one reading per window, the newest measurement; a later confirmation of
an unchanged reading counts as a measurement at that time.

| Bucket | `window` |
| --- | --- |
| account-wide | as measured: `5h`, `7d`, … |
| metering group (`agy`) | `<window>:<group>`, such as `7d:gemini` |
| per-model limit | not recorded |

An account is named by its fleet account key (`<pool>:<16 hex>`), never by a
name or an address.

## Events

All four are [fleet events](observability.md); `host` is the hub.

| `kind` | `outcome` | `reason` | Carries |
| --- | --- | --- | --- |
| `quota_reading` | `ok` | the pool | `quota`: `pool`, `account`, `window`, `used_pct`, `resets_at`, `measured_at`, one line per account and window |
| `quota_reading` | `stale` | the pool | `quota`: `pool`, `account` only, one line per account the record knows that has no fresh reading |
| `quota_reset` | `ok` | the pool | `quota`: the fields of one closed row, below |
| `quota_week` | `ok` | the ISO week, `2026-w52` | `detail`: one line, `claude 7d unused 12% (1 reset), codex 7d unused 40% (2 resets)`, or `no resets` |

A value that was not measured is absent, never 0.

## When a window has closed

Only windows of six days or longer are recorded. A window has closed when a new
reading has a later `resets_at`, that time is still ahead of the reading, and
either

- the old `resets_at` has passed, or
- `used_pct` fell by 5 points or more (an early reset).

A `resets_at` that moves while neither holds is the same window: an idle rolling
window, or a provider's time that jitters. Two kinds of reading do not replace
the last one, so a later close still reports what was used before it: one taken
after the old `resets_at` passed that does not show the next window, and one
with no `resets_at` whose `used_pct` fell by 5 points or more.

## The record: `ops/quota-resets`

JSON, written by the hub alone:

```json
{"v":1,"at":"2027-01-06T11:00:10Z","hour":"2027-01-06T11:00:00Z",
 "week":"2026-W53","week_closes":0,
 "windows":[{"pool":"claude","account":"claude:<16 hex>","window":"7d",
   "used_pct":100,"resets_at":"2027-01-08T09:00:00Z",
   "measured_at":"2027-01-06T10:59:00Z","full_since":"2027-01-06T08:59:00Z"}],
 "closed":[{"pool":"codex","account":"codex:<16 hex>","window":"7d",
   "closed_at":"2027-01-06T09:00:00Z","resets_at":"2027-01-06T09:00:00Z",
   "used_pct":60,"unused_pct":40,"hours_at_100":0,
   "last_reading_age_s":240,"early":false}]}
```

- `windows` is the last reading of each recorded window; `full_since` is when
  the window was first read at 100 %.
- `closed_at` is the old `resets_at` if it had passed, else the time of the
  reading that showed the close, with `early: true`.
- `used_pct` is the last reading before the close and `last_reading_age_s` its
  age at `closed_at`. `hours_at_100` counts from `full_since` to `closed_at`,
  and is 0 when the window was never read at 100 %.
- `closed` keeps 400 days and at most 1,000 rows, oldest out first.

The hub reads the document before its first pass. While it cannot be read,
readings are still emitted and nothing is written; the next pass tries again. A
document that is broken or of another version is never overwritten and is
warned about once. A `quota_reset` line is sent only after the write that
records it, so a failed write is tried again at the next pass and no close is
sent twice. A hub that stops between that write and the send loses the line;
the record still has the row.

## The week: `ops/quota-weeks/<ISO week>`

At the first pass of each ISO week, counted in Asia/Seoul, the hub writes the
week that ended:

```json
{"v":1,"week":"2026-W52","at":"2027-01-03T15:00:40Z",
 "rows":[{"pool":"claude","account":"claude:<16 hex>","window":"7d",
   "resets":1,"early_resets":0,"unused_pct":12,"hours_at_100":0}],
 "pools":[{"pool":"claude","window":"7d",
   "resets":1,"early_resets":0,"unused_pct":12,"hours_at_100":0}]}
```

`rows` has one entry per account and window closed in that week and `pools` one
per pool and window. `unused_pct` is the mean over the closes that had a
percentage, `hours_at_100` their sum. A week with no close is written with empty
lists. The record keeps the week written last, so a restart neither writes it
nor sends `quota_week` again. A close recorded after its week was written, from
a reading that arrived late, rewrites that week's document and sends no second
event.
