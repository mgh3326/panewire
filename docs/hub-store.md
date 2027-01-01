# Hub store

The hub's database is its lane inbox and spawn store (`lane_inbox_store.go`,
described in [quiet delivery](quiet-delivery.md#durability-and-replay)). It has
two backends behind one method set:

| `PANEWIRE_HUB_DATABASE_URL` | Backend |
|---|---|
| unset (default) | SQLite file at `--inbox-store` |
| a `mysql://` URL | MySQL; `--inbox-store` is ignored. See [hub store on MySQL](hub-mysql.md) |
| any other value | none: the hub does not start |

The URL's scheme chooses the backend; there is no second key. Any other value is
refused before a connection is made, with an error that names no part of it. The
hub never falls back to SQLite for a value it refuses.

Node daemons are unaffected: their store (`store.go`) stays a local SQLite file.

## Contract

- **The URL is a credential.** The hub reads it only from the environment. It
  never logs it. It reports a connect or migration failure as the failed step
  and, for a server error, the error number. A report never names the user,
  host, database or password. Set it in the hub's systemd `EnvironmentFile`,
  root-owned, mode 0600 and outside any repository. Do not add it to the unit's
  `ExecStart`, to shell history or to a ticket.
- **Migrations.** The SQLite schema is built in Go at open. MySQL's is numbered
  files, applied once each; see [Migrations](hub-mysql.md#migrations).
- **Durability.** A producer gets its ACK only after its inbox row is durably
  committed: SQLite runs in FULL mode, and the hub refuses a MySQL server that
  does not flush its log at every commit.
- **Bounded calls.** Every store call runs with a 10 s deadline; the startup
  scans get 2 min. Hub shutdown cancels calls in flight, so a stalled
  database cannot hold the hub open.
- **Event keys.** The hub joins key parts with NUL. SQLite keeps the raw key;
  MySQL keeps its raw bytes, or a digest of a key longer than the column (see
  [The dialect](hub-mysql.md#the-dialect)).
- **Must-ack.** `ready`, `decision`, `blocked` and `findings` items stay unread
  until `panewire inbox ack`, and digests never include them, on both backends.
- **One hub per database.** The inbox serializes waiter wake-ups and batch
  claims inside the hub process.
- **Kill switch.** `--delivery-policy off` opens no database, whichever backend
  is set.

## Scan cost

The hub's periodic statements must read only the rows they name. On the live
host one database backend held most of a core while each batch page re-read
`lane_inbox` once per pending batch (hk 4889); the coordinator's queues and the
notification flush scanned their whole tables every tick. The indexes that
serve those statements are in the SQLite schema, which the hub builds in Go,
and in `hub_mysql_migrations/`. The plan tests run on SQLite.

- A statement the hub runs on a timer or per request needs an index matching
  its predicate and ordering, and the statement repeats a partial index's
  predicate: the planner cannot infer `digest_batch<>''` from a bound
  parameter. `TestLaneInboxPendingBatchesQueryUsesClaimIndexes` guards the
  batch page's plan.
- The batch page splits its two-column count into disjoint sums. A correlated
  `OR` between `digest_batch` and `escalation_batch` cannot use an index on
  either column at any table size, so it read every item once per batch.
- `NOT IN (SELECT batch_id FROM lane_inbox_batch_quarantine)` became
  `NOT EXISTS`: the anti-join reads the quarantine table once per page instead
  of once per statement execution, and a null-safe `NOT IN` is a trap in any
  case.
- The held pass (`makeHeldBatches`) and the digest pass (`makeBatchesDue`) run
  at least every 60 s and after every write. Their scans lead with no `lane`,
  so the lane-leading indexes never served them. The SQLite schema creates two
  indexes on `id` in `openLaneInboxStore`, each partial on its pass's own
  predicate; MySQL has no partial indexes, so its migration
  `0031_lane_inbox_pass_indexes.sql` keys `(digest_batch, hold_until)` and
  `(class, digest_batch, digest_at)` instead.
  `TestLaneInboxPassQueriesUseTheirPartialIndexes_hk6081` guards the SQLite
  plans.
- The polls that exist to notice a time-based transition (`due_at`,
  `digest_at`, `next_check_ms`, `park_since_ms`) keep their cadence: "nothing
  changed" cannot be known without asking. The pending batch page is not one
  of them (hk 4910): it names rows no clock creates or retires, so the flush
  reads it only after a write notes a change — a batch or quarantine row, or a
  claim, ack, read or supersede on an item it counts — plus a 1 s fallback for
  a writer the gate does not know about. A successfully sent or retired batch
  notes that the pending page changed, so a backlog drains one page per 100 ms
  tick, not one per second. A full page that removes nothing does not reopen
  the gate.
  Read every 100 ms tick it cost eleven
  full scans a second of both batch tables; on live that was 441 scans of each
  in 40 s, 93,492 rows of `lane_inbox_batch_quarantine` and 281,358 of
  `lane_inbox_batches`.
- The coordinator, the placement-record probe and the consult loop read only
  on a kick or a due time (hk 5302); see "Read gates" in
  `hub-spawn-operations.md`. Idle, each sent a transaction a tick: the
  coordinator's runnable page, stale probe, notice flush (three reads) and
  task-comment sweep every 2 s (its start-condition check and parked-notice
  sweep once a minute), the probe's outbox read every 2 s, and the consult
  scan every 5 s. They now
  send nothing between a 60 s backstop. The polls that cannot be replaced by a
  write mark (a start-condition check asks hk, a running consult waits on a job
  record) keep their cadence only while such a row exists.
- The same gating covers batch building (hk 5301). `makeHeldBatches` and
  `makeBatchesDue` each opened a transaction and scanned the hold, digest and
  escalation sets of `lane_inbox` on every 100 ms tick, so they now run only
  after a noted write, at the earliest known hold-release, digest or escalation
  time kept in memory, when a watched held lane stops working, or at a 60 s
  safety fallback. See "Batch building is gated too" in `quiet-delivery.md`.

A new periodic statement that scans without an index is a bug in the same terms
as a wrong result.

## The dialect seam

Every statement the hub store sends goes through one `sqlDialect`
(`hub_sql_dialect.go`) for the parts that differ between databases. SQLite and
MySQL ([hub store on MySQL](hub-mysql.md)) implement it: two implementations of
those parts, not two copies of each query. Both take `?` placeholders. A store
query never spells one of these forms inline:

| Need | Seam operation |
|---|---|
| the transaction and its isolation level | `begin` (the store's `beginTx`): READ COMMITTED stated on MySQL, never a server default |
| insert, no-op on a duplicate key | `insertIgnore`; `insertOnce` (with `duplicateKey`) for a caller that reads the row count as "this call stored the row" |
| insert, update on a duplicate key | `upsert`, `upsertGreatest`, and `upsertWhere` for the per-column conditional of the placement snapshot |
| integer cast, string concatenation, the LIKE escape | `castInt`, `concat`, `escapeClause` |
| a bounded `UPDATE` or `DELETE` whose rows a sorted `LIMIT` names | `updateOrdered`, `deleteWhereIn` |
| the migration lock, the per-(lane, cause) supersede lock | `lockMigration`, `lockLaneCause`: nothing on SQLite; on MySQL a `GET_LOCK` session lock on a pinned connection and a row lock |
| a compare-and-set's "the guarded row was there" | `rowsMatched`: the rows an `UPDATE` or `DELETE` matched |
| the `event_key` form, the batch order column, the `lane_inbox` insert, who builds the schema | `storedKey`, `batchOrder`, `laneInboxInsert`, `ownsSchema` |

Two tests keep each statement's text, and a third keeps the forms in the seam:

- `TestSQLDialectGeneratedStatements` and `TestHubStoreCallSiteStatements`
  assert each operation's text and each call site's statement for both
  dialects, on a recording driver, with no database.
- `TestHubStoreQueriesGoThroughTheDialectSeam` fails on a store file that spells
  one of the forms above inline. Add the form to its list when the seam gains an
  operation.

The SQLite schema is built in Go and MySQL's is in `hub_mysql_migrations/`;
neither is a seam operation.

## Moving between backends

No command copies a store from one backend to the other. Do not unset the URL of
a hub that runs on MySQL: the hub would open whatever SQLite file is at
`--inbox-store` and miss every item written to MySQL. Any move between backends
needs a migration decision first.

## Backup

Back up a MySQL store with the database's own tooling, for example `mysqldump`
or the platform's backups. The SQLite backup advice in
[quiet delivery](quiet-delivery.md#durability-and-replay) applies only to the
SQLite backend.

## Tests

- `lane_inbox_store_contract_test.go` runs every store case, including
  must-ack, against both backends.
- `inbox_must_ack_test.go` runs the hub-level must-ack tests on both backends.
- `hub_sql_dialect_test.go` asserts the SQL each dialect generates (see
  [The dialect seam](#the-dialect-seam)); it needs no database.

The MySQL half needs a database and runs in CI; see
[Tests](hub-mysql.md#tests) on the MySQL page.
