# Tracking, Marts and Leases (beta)

- [Tracking](#tracking) records which tables changed.
- [Marts](#marts) refresh derived data when tracked sources change.
- [Leases](#leases) coordinate workers that use the same lease key.

These features are optional. A plain `DBMerge(...).exec()` does not track changes or acquire a lease.

## Tracking

Use the same journal for source writers and mart workers:

```python
from dbmerge import DBMerge, MergeTracker

with (
    MergeTracker(engine) as tracker,
    DBMerge(engine, table_name="orders", data=rows, key=["id"],
            tracker=tracker, merged_on_field="merged_on") as merge,
):
    result = merge.exec()
    record = merge.tracking_record
```

`MergeTracker` creates or upgrades `dbmerge_tracking` in its engine. Use a
transactional database for the journal: for a ClickHouse or DuckDB destination,
use a separate tracker engine, such as PostgreSQL. Use file-backed SQLite, not
in-memory SQLite, for background tracking.

Reuse one tracker across writes and workers. A tracked destination is identified
by schema and name, not by server or database. Use separate service schemas or
databases when those names collide across pipelines. Changing only the journal
table name does not isolate mart state. `MergeTracker(..., schema=...)` selects the **journal schema**;
`schema=` on read methods selects the **tracked table's schema**. On reads,
`None` matches all schemas; `""` matches tables without a schema.

### Track an existing merge or another write

- `tracker.exec_merge(merge, **exec_kwargs)` is an alternative to calling
  `merge.exec()`. It returns `(record, result)` and uses the merge's row counts
  to detect changes. Choose one execution method, not both.
- `tracker.exec(operation, destination=("target", "orders"))` tracks a
  zero-argument callable and returns `(record, original_result)`. **Commit the
  data before returning.** Only `False` or numeric zero means no change; `None`
  is treated as potentially changed. Optional `scope=` labels the operation.

Tracking starts at execution, not during merge construction. Data and journal
commits are separate. If an operation fails, its exception propagates. Once an
unfinished operation's heartbeat expires, `recover_abandoned()` marks it as
changed because it might have committed some data. Mart passes call recovery
automatically. The tracker defaults to a 20-second heartbeat and a 90-second TTL;
allow enough time for expected database or network pauses.

### Read the journal

| Method | Result |
|---|---|
| `last_merge("orders", schema="target")` | Latest finished operation, even if it changed nothing, or `None`. |
| `is_changed_since("orders", since, schema="target")` | Whether a durable change was published strictly after `since`. Later no-ops do not erase it. |
| `safe_boundary("orders", schema="target")` | Journal time, capped by the earliest start of a live tracked write to the selected tables. |
| `watermark("daily_sales", schema="target")` | Saved consumer progress, or `None`. Ordinary merges do not advance it. |
| `mark_watermark("daily_sales", value, schema="target")` | Advances a custom consumer's watermark without moving it backwards. Call after committing the consumer's writes. |

`is_changed_since(..., scope=...)` can filter change signals; the safe boundary
always includes all operation scopes. The boundary limits **progress**, not reads:
it is not a database snapshot or a guarantee about untracked writes.

## Marts

A `MartHandler` declares `destination` and non-empty `sources`, and implements
`process_changes(ctx)`. Supply an open `MergeTracker`. Use `(schema, name)` to
identify a table; a bare name means no schema. The destination can also be a
logical consumer name. Optional `setup(ctx)` prepares resources before a loop's
first working pass; make it safe to run again in a new loop.

### Run a mart

| Call | What it does |
|---|---|
| `mart.run_once()` | Processes pending work. If there is no saved watermark or rebuild request, it records the initial watermark without calling the handler and returns `False`. |
| `mart.run_once(rebuild=True)` | Attempts a full rebuild in this call only. Use it to load historical data. |
| `mart.run_once(rebuild_periods=[(begin, end_exclusive)])` | Attempts a [selective rebuild](#rebuild-all-data-or-selected-periods) in this call only, without advancing the global watermark. |
| `mart.run_forever(poll_interval=2.0)` | Polls for changes and rebuild requests until stopped. |

**New marts do not backfill automatically.** The first ordinary pass saves the
journal database's current time, capped by the earliest active tracked source
write, and logs an INFO message. Subsequent passes process changes after that
watermark. To load historical data, tracked or not, run `mart.run_once(rebuild=True)`
or queue a full rebuild. An existing watermark is not reset.

`run_once()` returns `False` if no pass was needed or it was skipped because of
lease contention. `True` means the pass ran, not necessarily that a rebuild
finished: shutdown can stop it after a committed block. Errors other than lease
contention propagate. A rebuild passed to `run_once()` neither queues work for
another worker nor consumes an existing request. Retry it explicitly after
contention, interruption, or failure.
To queue a full rebuild for any worker, use:

```python
from dbmerge import request_rebuild

request_rebuild(tracker.engine, mart.destination, schema=tracker.schema)
```

`rebuild_requested(tracker.engine, mart.destination, schema=tracker.schema)`
checks for a pending request, not for a local rebuild or an active lease.
It stays true while a queued rebuild is running. Do not edit the service
tables to request a rebuild.

### Write an incremental handler

1. Journal source writes and keep a row change timestamp, such as `merged_on`.
2. Read rows with timestamps `> ctx.watermark`. `changed_since(ctx, *columns)`
   builds this condition with OR across columns. Use tombstones or another
   change record if a physical delete would otherwise leave nothing to read.
3. Commit the destination writes before returning. The loop then saves
   `ctx.next_watermark`, capped by the sources' safe boundary. Rows newer than
   that boundary can be read now and again later.

Make writes safe to repeat: a failed pass can leave committed data without
advancing its watermark. Tracking alone does not find affected rows, reconcile
obsolete keys, or provide exactly-once delivery.

### Rebuild all data or selected periods

`rebuild(ctx)` is a generator: commit a block, then `yield` its label. The loop
uses the label for logging, not as a checkpoint. Without a custom `rebuild(ctx)`,
the default runs `process_changes(ctx)` once and yields `"all"`; override it
when a full refresh needs a different query or explicit period support.

```python
from datetime import date

mart.run_once(rebuild_periods=[(date(2026, 1, 10), date(2026, 1, 20))])
```

The iterable itself selects a rebuild; `rebuild=True` is not needed. It must
contain at least one pair. Both endpoints in a pair must be `date` values or
comparable `datetime` values, with `begin < end_exclusive`. Each interval is
half-open: include the beginning and exclude the end.

In `rebuild(ctx)`, use `for label, begin, end_exclusive in self.iter_rebuild_blocks(ctx):`
to get the blocks. Implement `rebuild_blocks(ctx)` to supply your
default `(begin, end_exclusive)` pairs in execution order. Labels contain both ISO
boundaries in half-open notation, for example `[2026-01-10, 2026-01-20)`, with no block number. Explicit
periods bypass the default method and keep caller order. Apply the range to both
source reads and destination reconciliation,
then yield the generated label after commit. Custom generators can instead use
`ctx.rebuild_periods` directly.

Queued requests survive contention and interruption. Call plain `run_once()` to
retry a queued request from its first block. A new `request_rebuild()` replaces
the pending one without changing a pass already running. Full rebuilds can run incremental work
between blocks and publish their start boundary on completion without moving
progress backwards.
**Selective rebuilds neither advance the global watermark nor run incremental
passes between blocks.**

### Runnable examples

From a checkout, edit the connection settings and use a disposable database.

| Example | Use |
|---|---|
| [Seed PostgreSQL](examples/seed_product_daily_sales.py) | Load demo orders and journal the writes. |
| [PostgreSQL mart](examples/product_daily_sales.py) | Run one pass; sum sales per day and product across all shops. |
| [ClickHouse mart](examples/product_daily_sales_clickhouse.py) | Same mart with a PostgreSQL source mapping and journal. Read the result with `FINAL` and filter out tombstones. |
| [Rebuild script](examples/rebuild_mart.py) | Attempt a one-off full rebuild without queuing it. |
| [Continuous runner](examples/runner_marts.py) | Poll and stop workers on `SIGINT` or `SIGTERM`. |

Use the same source and journal settings throughout. To load demo rows seeded
before the first mart pass, run an explicit full rebuild (use `rebuild_mart.py`
for the PostgreSQL mart). Both marts pass a `SELECT` to `DBMerge(source_query=...)`;
no views need to be created. Sources must exist before a pass runs. The lower-level
`MartLoop(..., process_changes=...)` accepts a plain callback; `run_if_pending()`
runs one pass and `enabled = False` pauses work without clearing progress.

## Leases

A lease coordinates cooperating workers on one key. Heartbeats renew it; expiry
allows another worker to acquire it. Expiry does **not** stop the old worker.

| Configuration | `DBMerge` / tracker operation | Mart |
|---|---|---|
| Lease arguments omitted | No lease | Owns a pass lease |
| `lease_options=LeaseOptions(...)` | Acquires an execution lease | Acquires a pass lease with those waiting options |
| `lease_handle=handle` | Borrows that acquisition | Borrows that acquisition |
| `lease_options=None`, no handle | No lease | No coordination |

Options and handles are mutually exclusive and require a tracker. In mart
callbacks, pass `tracker=ctx.tracker, lease_handle=ctx.lease_handle` to `DBMerge`:
the lease is **not** inherited from the tracker. Borrowers do not acquire or
release the lease. Once it is lost or reacquired, an old handle raises `LeaseLost`.

- `LeaseOptions()` does not wait. For bounded waiting, use
  `LeaseOptions(wait_lease=True, wait_timeout=60, wait_interval=2)` (seconds).
  A busy lease or timeout raises `LeaseBusy` for direct writes; a mart skips the
  blocked work without publishing its progress. Merge constructor preparation
  (including DDL) is outside the execution lease.
- Standalone lease `scope` changes the lease key; journal `scope` labels writes.
  Different lease keys do not exclude each other. Marts manage separate
  `setup`, `changes` and `rebuild` lease keys internally. Run one worker per mart
  by default; separate keys neither start parallel workers nor make overlapping
  writers safe.
- When the journal and target share an engine or URL, DBMerge adds SQL ownership
  predicates and checks/renews the same token **on the writer's connection before
  each target commit**. Use a transactional connection, not AUTOCOMMIT. Prefer
  the same Engine and an explicit journal schema: identical URLs do not guarantee
  the same connection options or search path. The writer needs journal UPDATE rights.
  On PostgreSQL the lease row is locked before testing expiry against wall time.
  Losing the lease rolls back the current transaction, not previously committed
  phases. Use `commit_all_steps=False` for one transaction covering all target DML;
  constructor DDL is still separate. A check after commit can still report loss.
- With different URLs such as ClickHouse and PostgreSQL, ownership checks are
  external and cannot atomically guard destination writes. `tracker.exec()` also
  cannot fence arbitrary SQL for you. Use idempotent writes: a lease does not
  guarantee exactly-once delivery.

### Named leases across multiple writes

Use one named acquisition for a whole job, not one per page. All workers must
share the same tracking table, resource naming convention and heartbeat TTL.
Choose an application prefix that includes the target schema when appropriate.

```python
from dbmerge import DBMerge, MergeTracker

with MergeTracker(engine) as tracker:
    with tracker.lease('snapshot:public:orders') as handle:
        for page in pages:
            with DBMerge(engine, table_name='orders', key=['id'], data=page) as merge:
                tracker.exec_merge(merge, lease_handle=handle)
        with engine.begin() as conn:
            handle.guard_progress(conn)
            conn.execute(save_progress)
```

`tracker.lease(name)` uses an ordinary lease key (1–249 characters, not blank),
not a destination-derived `LeaseOptions` key. It is non-reentrant. Busy acquisition
raises `LeaseBusy`; optional `wait_lease`, `wait_timeout` and `wait_interval` work
as for `LeaseOptions`. The context checks ownership on entry and normal exit,
and releases only its own token, including on exceptions. It does not roll back
previous commits. Use `handle.check()` between expensive steps. For custom SQL,
add `handle.sql_condition()` to the write predicate yourself. Call
`handle.guard_progress(conn)` in the **same journal database and transaction**
as the progress update; let `LeaseLost` roll the transaction back.

`tracker.active_leases(prefix='snapshot:public:')` returns a set of full logical
names across owners, without the internal `lease:` marker. Prefix matching is
literal and case-sensitive. This includes ordinary execution leases but excludes
mart leases. It uses the reading tracker's TTL: the result is a snapshot, not an
ownership check. Close the tracker only after leaving its lease contexts.

For direct `Lease` users, `lease.ensure(name)` prepares the row, then
`handle = lease.acquire_handle(name)` returns `None` if busy. Release a successful
acquisition in `finally` with `lease.release(name, token=handle.token)`.
`acquire(name)` still returns a boolean; unqualified `release(name)` releases
the **current** local acquisition, not necessarily the caller's original one.

For concurrent writes to the same target, [safe-border protection](DOCUMENTATION.md#protecting-newer-target-rows)
can skip updates and marks on newer rows. It does not guard missing-key inserts
or resolve ClickHouse version ties.

## Operations and upgrades

- **Shutdown:** call `request_stop()` and join workers before closing the shared
  tracker, then dispose caller-owned engines. Signal handlers are not installed
  automatically. `reset_stop()` allows new loops to run after a process-wide stop.
  Leave pool capacity for heartbeats; configure database timeouts for shutdown.
- **Service tables:** `dbmerge_tracking` holds operation status, durable change
  marks and leases. It is not a history log. `dbmerge_marts` holds the consumer
  watermark and pending rebuild request. Both live on the tracking engine.
  `tracker.reset()` clears the watermark, finished operations and change marks
  for the selected table, not active operations or pending rebuild requests.
- **Upgrade:** stop old workers before changing versions on a shared journal,
  especially across lease-format changes or before using selective rebuilds.
  On startup the tracker moves saved watermarks to `dbmerge_marts`, keeping the
  newer value if one is already there. Existing journals retain the old column,
  but it is no longer used for progress. Old unfinished rebuilds are queued
  again without their saved block position. If a newer request is already
  pending, it takes precedence. See the [changelog](CHANGELOG.md) for
  version-specific migration notes.