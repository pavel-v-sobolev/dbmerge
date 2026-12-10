"""A mart loop: re-run a derived table when its sources change.

A mart is a table built from one or more source tables. ``MartLoop`` owns the whole "when to run"
machinery and leaves only the calculation to a ``process_changes`` callable:

* it recovers abandoned merges (``recover_abandoned``);
* it claims the destination through a lease to coordinate competing processes;
* it reads its watermark (the boundary of its last successful run) and the safe upper boundary of
  its sources;
* it initializes a missing incremental watermark at the sources' safe boundary without backfilling;
* it runs ``process_changes`` when sources changed since the saved watermark;
* it rebuilds only on an explicit request.

The decision is made from durable last-change timestamps, not from an ephemeral signal.
A later no-op does not erase an earlier change. ``process_changes`` must be
idempotent — it may run again. After initialization, the loop saves progress only after the
whole handler succeeds, with a lease check in the progress transaction.

``MartHandler.run_forever`` wraps a handler into a ``MartLoop`` with a lease and runs it
until :func:`request_stop` is called. ``run_once(rebuild=True)`` attempts a local full rebuild.
"""

from __future__ import annotations

import threading
import time
import hashlib
import json
import uuid
import weakref
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import date, datetime, timezone
from typing import Any, Callable, Iterable, Iterator

from sqlalchemy import (Boolean, Column, DateTime, MetaData, String, Table, Text, and_, func, inspect,
                        cast, false, insert, literal, or_, schema, select, text, update)
from sqlalchemy.engine import Engine
from sqlalchemy.exc import DBAPIError, IntegrityError

from .dbmerge import IncorrectParameter, LeaseOptions, _ensure_logger_handler, logger
from .lease import (Lease, LeaseHandle, LeaseBusy, MART_LEASE_PREFIX, _mart_lease_options,
                    _DEFAULT_LEASE_OPTIONS, _retry_lease_deadlock)
from .tracking import MergeTracker
from ._validation import validate_interval

# An explicit rebuild can still start from the beginning if no watermark is saved.
EPOCH = datetime(1900, 1, 1, tzinfo=timezone.utc)

# Per-mart state: a pending rebuild request and the consumer watermark.
MARTS_TABLE = "dbmerge_marts"
RebuildPeriod = tuple[date, date] | tuple[datetime, datetime]


def _validate_rebuild_periods(periods: Iterable[RebuildPeriod]) -> tuple[RebuildPeriod, ...]:
    validated = []
    try:
        for begin, end in periods:
            if (not isinstance(begin, date) or not isinstance(end, date)
                    or isinstance(begin, datetime) != isinstance(end, datetime) or not begin < end):
                raise ValueError
            validated.append((begin, end))
    except (TypeError, ValueError) as exc:
        raise IncorrectParameter("rebuild_periods must contain (begin, end_exclusive) date or datetime pairs with begin < end") from exc
    if not validated:
        raise IncorrectParameter("rebuild_periods must not be empty; omit it for a full rebuild")
    return tuple(validated)


def _decode_rebuild_periods(value: str | None) -> tuple[RebuildPeriod, ...] | None:
    if value is None:
        return None
    return tuple(tuple(datetime.fromisoformat(item) if 'T' in item else date.fromisoformat(item)
                       for item in pair) for pair in json.loads(value))


def _marts_table(metadata: MetaData, schema_name: str | None) -> Table:
    return Table(
        MARTS_TABLE, metadata,
        Column("table_name", String(255), primary_key=True),
        Column("schema", String(255), primary_key=True),
        Column("watermark", DateTime(timezone=True), nullable=True),
        Column("full_rebuild_is_required", Boolean, nullable=False, server_default=false()),
        Column("rebuild_request", String(36), nullable=True),
        Column("requested_rebuild_periods", Text, nullable=True),
        schema=schema_name,
    )


def _ensure_marts_table(engine: Engine, schema_name: str | None) -> Table:
    table = _marts_table(MetaData(), schema_name)
    inspector = inspect(engine)
    if inspector.has_table(table.name, table.schema):
        columns = {column["name"] for column in inspector.get_columns(table.name, schema=table.schema)}
        compiler = engine.dialect.ddl_compiler(engine.dialect, None)
        for name in ("rebuild_request", "requested_rebuild_periods", "watermark"):
            if name in columns:
                continue
            try:
                with engine.begin() as conn:
                    conn.execute(text(f"ALTER TABLE {compiler.preparer.format_table(table)} "
                                      f"ADD {compiler.get_column_specification(table.c[name])}"))
            except DBAPIError:
                if name not in {column["name"] for column in inspect(engine).get_columns(
                        table.name, schema=table.schema)}:
                    raise
        if "rebuild_cursor" in columns:
            _requeue_legacy_rebuilds(engine, table, columns)
        return table
    if schema_name is not None and engine.dialect.name != "sqlite":
        with engine.connect() as conn:
            if not engine.dialect.has_schema(conn, schema_name):
                try:
                    conn.execute(schema.CreateSchema(schema_name))
                    conn.commit()
                except DBAPIError:
                    conn.rollback()
                    if not engine.dialect.has_schema(conn, schema_name):
                        raise
    try:
        table.create(engine, checkfirst=False)
    except DBAPIError:
        if not inspect(engine).has_table(table.name, table.schema):
            raise
        return _ensure_marts_table(engine, schema_name)
    return table


def _requeue_legacy_rebuilds(engine, table, columns):
    """Keep the outstanding request, but restart old unfinished rebuilds from scratch."""
    legacy = _marts_table(MetaData(), table.schema)
    legacy.append_column(Column("rebuild_cursor", String(255)))
    values = {"full_rebuild_is_required": True, "rebuild_cursor": None}
    if "active_rebuild_periods" in columns:
        legacy.append_column(Column("active_rebuild_periods", Text))
        values["active_rebuild_periods"] = None

    unfinished = legacy.c.rebuild_cursor.is_not(None)

    def requeue():
        with engine.begin() as conn:
            if "active_rebuild_periods" in columns:
                # MySQL/MariaDB can read values already assigned earlier in the same UPDATE.
                conn.execute(update(legacy).where(unfinished, legacy.c.full_rebuild_is_required == false())
                             .values(requested_rebuild_periods=legacy.c.active_rebuild_periods))
            conn.execute(update(legacy).where(unfinished).values(**values))

    _retry_lease_deadlock(engine, requeue)


def _split_name(name) -> tuple[str | None, str]:
    """Normalize a table reference to ``(schema, table)``.

    Accepts a ``(schema, table)`` tuple, or a bare ``"table"`` / ``"schema.table"`` string.
    """
    if isinstance(name, tuple):
        if len(name) != 2:
            raise IncorrectParameter("A reference must be a (schema, identifier) tuple")
        schema, table = name
    elif isinstance(name, str) and "." in name:
        schema, _, table = name.rpartition(".")
    else:
        schema, table = None, name
    if (schema is not None and not isinstance(schema, str)) or not isinstance(table, str) or not table.strip():
        raise IncorrectParameter("A reference requires a non-empty identifier and an optional string schema")
    return (schema or None, table)


def _sources(sources) -> frozenset[tuple[str | None, str]]:
    if sources is None or isinstance(sources, str):
        raise IncorrectParameter("sources is required and must be a non-empty iterable of references")
    try:
        result = frozenset(_split_name(source) for source in sources)
    except TypeError as exc:
        raise IncorrectParameter("sources must be an iterable of references") from exc
    if not result:
        raise IncorrectParameter("sources must not be empty")
    return result


def _marts_row_where(table, schema: str | None, table_name: str):
    # Oracle treats '' as NULL, which cannot be part of this composite primary key.
    # Accept the old empty-string representation as well as the nonempty sentinel.
    schema_condition = (table.c.schema == schema if schema else
                        or_(table.c.schema == " ", table.c.schema == "", table.c.schema.is_(None)))
    return and_(table.c.table_name == table_name, schema_condition)


@dataclass(frozen=True)
class MartContext:
    """Pass state and a proposed progress boundary, not a source snapshot.

    The handler reads and commits its own data.
    """

    engine: Engine
    tracker: MergeTracker
    destination: tuple[str | None, str]          # logical destination identity, not necessarily a table
    sources: frozenset[tuple[str | None, str]]    # (schema, table) of each source
    watermark: datetime        # saved lower boundary, or EPOCH for a rebuild without one
    next_watermark: datetime   # the watermark to record on success (the sources' safe upper boundary)
    full_rebuild: bool         # requested rebuild
    lease_handle: LeaseHandle | None = None
    logger: Any = logger       # the dbmerge logger, for the handler's own messages
    rebuild_periods: tuple[RebuildPeriod, ...] | None = None  # external half-open blocks, in caller order


def _mart_lease_label(destination: tuple[str | None, str]) -> str:
    # Escape separators in the in-memory name used by handles and logs.
    return '.'.join(part.replace('\\', '\\\\').replace('.', '\\.').replace(':', '\\:')
                    for part in destination if part is not None)


class _MartLease(Lease):
    """A lease identified by destination and phase; its ID fences each acquisition."""

    _token_column = 'id'
    _registration_id = MART_LEASE_PREFIX + 'registration'

    def __init__(self, *args, destination: tuple[str | None, str], **kwargs):
        super().__init__(*args, **kwargs)
        self._destination = destination

    def _row_metadata(self, name: str):
        schema, table_name = self._destination
        return dict(table_name=table_name, schema=schema, scope=name.rsplit(':', 1)[-1])

    def _acquisition_values(self, name: str, token: str):
        return {**self._row_metadata(name), **super()._acquisition_values(name, token)}

    def _identity_hash(self, name: str) -> str:
        identity = json.dumps((*self._destination, name.rsplit(':', 1)[-1]))
        return hashlib.sha256(identity.encode()).hexdigest()

    def _legacy_id(self, name: str) -> str:
        return MART_LEASE_PREFIX + self._identity_hash(name)[:53]

    def _id_prefix(self, name: str) -> str:
        # Preserve case-sensitive identities even on case-insensitive tracking stores.
        return MART_LEASE_PREFIX + self._identity_hash(name)[:20] + ':'

    def _new_token(self, name: str) -> str:
        return self._id_prefix(name) + super()._new_token(name)

    def _row_condition(self, name: str):
        t = self.table
        schema, table_name = self._destination
        return (t.c.row_kind == 'lease') & or_(t.c.id == self._legacy_id(name), and_(
            t.c.table_name == table_name, t.c.schema == schema, t.c.scope == name.rsplit(':', 1)[-1],
            t.c.id.startswith(self._id_prefix(name), autoescape=True)))

    def ensure(self, name: str) -> None:
        _retry_lease_deadlock(self.engine, lambda: self._ensure_once(name))

    def _ensure_once(self, name: str) -> None:
        t = self.table
        condition = self._row_condition(name)
        metadata = self._row_metadata(name)
        with self.engine.connect() as conn:
            row = conn.execute(select(t.c.id, t.c.owner, t.c.scope).where(condition)).first()
            if row is not None:
                # Normalize a free legacy row without interfering with an active old worker.
                if row.id == self._legacy_id(name) and row.owner is None and row.scope != metadata['scope']:
                    conn.execute(update(t).where(t.c.id == row.id, t.c.row_kind == 'lease',
                        t.c.owner.is_(None)).values(**metadata))
                    conn.commit()
                return
            if conn.scalar(select(t.c.id).where(t.c.id == self._registration_id)) is None:
                try:
                    conn.execute(insert(t).values(id=self._registration_id, row_kind='lease_guard',
                        table_name=self._registration_id, started_at=func.now(), heartbeat_at=func.now()))
                    conn.commit()
                except IntegrityError:
                    conn.rollback()

        # The ID can rotate, so it cannot enforce uniqueness during registration. Serialize
        # creation only; take the guard before reading the leases in this transaction.
        with self.engine.begin() as conn:
            conn.execute(update(t).where(t.c.id == self._registration_id).values(heartbeat_at=func.now()))
            if conn.scalar(select(t.c.id).where(condition)) is None:
                conn.execute(insert(t).values(id=self._new_token(name), row_kind='lease', owner=None,
                    started_at=func.now(), heartbeat_at=func.now(), **metadata))


class MartLoop:
    """Register a mart, refresh it on tracked changes, and honor rebuild requests."""

    def __init__(self, engine: Engine, tracker: MergeTracker, destination: str | tuple[str | None, str],
                 sources: Iterable[str], process_changes: Callable[[MartContext], None],
                 poll_interval: float = 2.0,
                 setup: Callable[[MartContext], None] | None = None,
                 rebuild: Callable[[MartContext], None] | None = None,
                 min_interval: float = 0.0, schema: str | None = None,
                 enabled: bool = True, lease_options: LeaseOptions | None = _DEFAULT_LEASE_OPTIONS,
                 lease_handle: LeaseHandle | None = None):
        if not isinstance(engine, Engine):
            raise IncorrectParameter("MartLoop requires a SQLAlchemy Engine")
        validate_interval('poll_interval', poll_interval)
        validate_interval('min_interval', min_interval, allow_zero=True)
        lease_options = _mart_lease_options(lease_options, lease_handle, tracker)
        self.lease_options = lease_options
        self.lease_handle = lease_handle
        self.enabled = enabled
        self._pass_lock = threading.RLock()
        self._closed = False
        self._pass_thread = None
        self.engine = engine
        self.tracker = tracker
        self.destination = _split_name(destination)
        self.sources = _sources(sources)
        self._lease_prefix = _mart_lease_label(self.destination)
        self.name = self._lease_prefix + ":rebuild"
        self.process_changes = process_changes
        self.poll_interval = poll_interval
        # The schema where the dbmerge_marts table lives (a service detail); the business
        # schemas of the mart and each source live in the tuples above.
        self.schema = tracker.schema if schema is None else schema
        self.setup = setup
        self.rebuild = rebuild
        self.min_interval = min_interval

        # Split once for the tracking reads.
        self._mart_schema, self._mart_name = self.destination
        self._source_groups: dict[str, list[str]] = {}
        for source_schema, source_name in self.sources:
            self._source_groups.setdefault(source_schema or "", []).append(source_name)

        self._owns_lease = lease_options is not None
        self._lease = (_MartLease(
            tracker.engine, tracker.table, f"mart:{uuid.uuid4().hex}",
            destination=self.destination,
            period=tracker.heartbeat_period, ttl=tracker.heartbeat_ttl,
            heartbeat_engine=tracker.heartbeat_engine)) if self._owns_lease else (
                lease_handle._lease if lease_handle is not None else None)
        self._stop_signal = threading.Event()
        self._setup_done = False
        self._next_allowed = 0.0
        self._marts_table: Table | None = None
        try:
            # Registration preserves durable progress and requests; it never
            # invokes user code or assumes a physical destination table exists.
            self._ensure_marts_row()
            if self._owns_lease:
                self._lease.ensure(self.name)
                self._lease.ensure(self._lease_prefix + ":changes")
        except Exception:
            if self._owns_lease:
                self._lease.close()
            raise
        _all_loops.add(self)
        # A process-wide stop during database registration can miss this loop
        # in the registry. Check the flag after publishing the initialized loop.
        if _stop_requested.is_set():
            self._stop_signal.set()

    def run_forever(self) -> None:
        """Blocking poll loop. Stops on request_stop() and then releases the lease."""
        stop = self._stop_signal
        try:
            while not stop.is_set():
                try:
                    self.run_if_pending()
                except Exception:
                    logger.exception("Mart %s dispatch failed", self.name)
                stop.wait(self.poll_interval)
        finally:
            self.close()

    def request_stop(self) -> None:
        if self._stop_signal is not None:
            self._stop_signal.set()

    def close(self) -> None:
        """Wait for an active pass before releasing its resources."""
        self.request_stop()
        if self._pass_thread == threading.get_ident():
            raise IncorrectParameter("Use request_stop(), not close(), inside a mart handler")
        with self._pass_lock:
            if self._closed:
                return
            self._closed = True
            if self._owns_lease:
                self._lease.close()
            _all_loops.discard(self)

    def run_if_pending(self) -> bool:
        """One exclusive pass. Disabled/stopped consumers keep their watermark for catch-up."""
        return self._run_once()

    def _run_once(self, *, rebuild: bool = False,
                  rebuild_periods: tuple[RebuildPeriod, ...] | None = None) -> bool:
        with self._pass_lock:
            if self._closed or self._stop_requested() or not self.enabled:
                return False
            if time.monotonic() < self._next_allowed:
                return False
            self._pass_thread = threading.get_ident()
            try:
                return self._run_pass(rebuild=rebuild, rebuild_periods=rebuild_periods)
            except LeaseBusy as exc:
                _ensure_logger_handler()
                logger.info("Mart %s: pass skipped because a required lease is busy (%s)", self.name, exc)
                return False
            finally:
                try:
                    if self._owns_lease:
                        self._lease.release(self.name)
                finally:
                    self._pass_thread = None

    def _run_pass(self, *, rebuild: bool, rebuild_periods: tuple[RebuildPeriod, ...] | None) -> bool:
        self.tracker.recover_abandoned()

        state = self._read_rebuild_state()
        full_rebuild = rebuild or state.full_rebuild_is_required

        stored_watermark = state.watermark
        next_watermark = self._safe_boundary()
        initialize = stored_watermark is None and not full_rebuild
        if not full_rebuild and stored_watermark is not None:
            if next_watermark <= stored_watermark:
                # A merge that started before our watermark is still running: nothing is settled yet.
                return False
            if not self._sources_changed(stored_watermark):
                return False

        self.name = self._lease_prefix + (":rebuild" if full_rebuild else ":changes")
        if not self._acquire_pass_lease(self.name):
            return False
        # Another worker may have completed a pass between our state read and
        # acquisition. Do not run a stale rebuild or consume an outdated request.
        if self._read_rebuild_state() != state:
            return False

        if initialize:
            if self._commit_watermark(next_watermark, initialize=True):
                _ensure_logger_handler()
                logger.info("Mart %s: initialized watermark at %s without loading historical data. "
                            "Run an explicit rebuild to load historical data.", self.name, next_watermark)
            return False

        context = MartContext(
            engine=self.engine, tracker=self.tracker,
            destination=self.destination, sources=self.sources,
            watermark=stored_watermark if stored_watermark is not None else EPOCH,
            next_watermark=next_watermark, full_rebuild=full_rebuild,
            lease_handle=self._current_handle(),
            rebuild_periods=(rebuild_periods if rebuild else
                             _decode_rebuild_periods(state.requested_rebuild_periods) if full_rebuild else None),
        )

        if self.setup is not None and not self._setup_done:
            setup_name = self._lease_prefix + ":setup"
            if self._owns_lease:
                self._lease.ensure(setup_name)
                if not self._lease.acquire(setup_name):
                    _ensure_logger_handler()
                    logger.info("Mart %s: skipped because the lease is busy", setup_name)
                    return False
            try:
                self.setup(context)
                self._setup_done = True
            finally:
                if self._owns_lease:
                    self._lease.release(setup_name)

        _ensure_logger_handler()
        if full_rebuild:
            self._run_rebuild(context, state.rebuild_request, queued=not rebuild)
        else:
            self._process_changes(context)
            self._commit_watermark(context.next_watermark)

        self._next_allowed = time.monotonic() + self.min_interval
        return True

    def _stop_requested(self) -> bool:
        return self._stop_signal is not None and self._stop_signal.is_set()

    def _get_marts_table(self):
        if self._marts_table is None:
            self._marts_table = _ensure_marts_table(self.tracker.engine, self.schema)
        return self._marts_table

    def _ensure_marts_row(self) -> None:
        table = self._get_marts_table()
        _ensure_state_row(self.tracker.engine, table, self._mart_schema, self._mart_name)

    def _read_rebuild_state(self):
        table = self._get_marts_table()
        with self.tracker.engine.connect() as conn:
            return conn.execute(select(table.c.full_rebuild_is_required,
                                       table.c.rebuild_request, table.c.requested_rebuild_periods,
                                       table.c.watermark)
                                .where(_marts_row_where(table, self._mart_schema, self._mart_name))).one()

    def _run_rebuild(self, context: MartContext, request_token: str | None, *, queued: bool) -> None:
        with self._operation_scope('rebuild'):
            started = time.monotonic()
            if not self._rebuild_blocks(context):
                logger.info("Mart %s: rebuild stopped", self.name)
                return
            watermark = None if context.rebuild_periods is not None else context.next_watermark
            if queued:
                self._finish_rebuild(request_token, watermark)
            elif watermark is not None:
                self._commit_watermark(watermark)
            else:
                # Check that the lease is still ours even without progress to publish.
                self._current_handle()
            logger.info("Mart %s: rebuild finished in %.1fs", self.name, time.monotonic() - started)

    @contextmanager
    def _operation_scope(self, scope):
        token = self.tracker._mart_scope.set(scope)
        try:
            yield
        finally:
            self.tracker._mart_scope.reset(token)

    def _process_changes(self, context):
        with self._operation_scope('changes'):
            logger.info("Mart %s: Change block started", self.name)
            self.process_changes(context)

    def _rebuild_blocks(self, context: MartContext) -> bool:
        """Run the blocks and report whether the rebuild completed."""
        targeted = context.rebuild_periods is not None
        if self.rebuild is None:
            if targeted:
                raise IncorrectParameter("rebuild_periods requires a rebuild callback that handles periods")
            logger.info("Mart %s: Rebuild block started", self.name)
            blocks = self.process_changes(context)
        else:
            blocks = self.rebuild(context)
        if blocks is None:
            blocks = ()
        try:
            for label in blocks:
                logger.info("Mart %s: rebuild block %s done", self.name, label)
                if self._stop_requested():
                    return False
                if not targeted:
                    self._run_increment(context.next_watermark)
        finally:
            close = getattr(blocks, "close", None)
            if close is not None:
                close()

        return True

    def _finish_rebuild(self, request_token, watermark):
        table = self._get_marts_table()

        def finish():
            with self.tracker.engine.begin() as conn:
                self._guard_progress(conn)
                if watermark is not None:
                    _advance_watermark(conn, table, self._mart_schema, self._mart_name, watermark)
                conn.execute(update(table).where(_marts_row_where(table, self._mart_schema, self._mart_name),
                                                 table.c.rebuild_request == request_token)
                             .values(full_rebuild_is_required=False, requested_rebuild_periods=None))

        _retry_lease_deadlock(self.tracker.engine, finish)

    def _run_increment(self, boundary) -> None:
        """Apply changes that arrived since the mart's watermark (between rebuild blocks)."""
        rebuild_name = self.name
        changes_name = self._lease_prefix + ":changes"
        if not self._acquire_pass_lease(changes_name):
            return
        self.name = changes_name
        try:
            self._apply_increment(boundary)
        finally:
            if self._owns_lease:
                self._lease.release(changes_name)
            self.name = rebuild_name

    def _apply_increment(self, boundary) -> None:
        table = self._get_marts_table()
        with self.tracker.engine.connect() as conn:
            watermark = conn.scalar(select(table.c.watermark).where(
                _marts_row_where(table, self._mart_schema, self._mart_name)))
        watermark = max(watermark, boundary) if watermark is not None else boundary
        next_watermark = self._safe_boundary()
        if next_watermark <= watermark:
            return
        if not self._sources_changed(watermark):
            return
        context = MartContext(
            engine=self.engine, tracker=self.tracker,
            destination=self.destination, sources=self.sources,
            watermark=watermark, next_watermark=next_watermark, full_rebuild=False,
            lease_handle=self._current_handle(),
        )
        self._process_changes(context)
        self._commit_watermark(context.next_watermark)

    def _commit_watermark(self, value, *, initialize=False):
        table = self._get_marts_table()

        def commit():
            with self.tracker.engine.begin() as conn:
                self._guard_progress(conn)
                return _advance_watermark(conn, table, self._mart_schema, self._mart_name, value,
                                          initialize=initialize)

        return _retry_lease_deadlock(self.tracker.engine, commit)

    def _current_handle(self):
        if self.lease_handle is not None:
            self.lease_handle.check()
            return self.lease_handle
        return self._lease.handle(self.name) if self._lease is not None else None

    def _acquire_pass_lease(self, name):
        if self.lease_handle is not None:
            self.lease_handle.check()
            return True
        if self._lease is None:
            return True
        self._lease.ensure(name)
        options = self.lease_options
        started = time.monotonic()
        waiting_logged = False
        while not self._lease.acquire(name):
            if self._stop_requested():
                return False
            _ensure_logger_handler()
            if not options.wait_lease:
                logger.info("Mart %s: skipped because the lease is busy", name)
                return False
            delay = options.wait_interval
            if options.wait_timeout is not None:
                remaining = options.wait_timeout - (time.monotonic() - started)
                if remaining <= 0:
                    logger.info("Mart %s: skipped after timing out waiting for the busy lease", name)
                    return False
                delay = min(delay, remaining)
            if not waiting_logged:
                logger.info("Mart %s: waiting for the busy lease", name)
                waiting_logged = True
            if self._stop_signal.wait(delay):
                return False
        return True

    def _guard_progress(self, conn):
        if self._lease is None:
            return
        self._current_handle().guard_progress(conn)

    def _safe_boundary(self) -> datetime:
        return min(self.tracker.safe_boundary(names, schema=schema)
                   for schema, names in self._source_groups.items())

    def _sources_changed(self, watermark: datetime) -> bool:
        return any(self.tracker.is_changed_since(names, since=watermark, schema=schema)
                   for schema, names in self._source_groups.items())

class MartHandler:
    """Base class for a mart: declare sources and the work, and let MartLoop drive the rest.

    Subclass and set the required ``destination`` and ``sources``, then implement ``process_changes`` (and
    optionally ``setup`` for one-time DDL and ``rebuild`` for a full rebuild; the default rebuild is
    ``process_changes`` with ``full_rebuild=True``). ``loop()`` builds a MartLoop; ``run_forever`` runs it.
    Operation scopes are assigned internally: ``rebuild`` or ``changes``.
    ``tracker=`` is required and caller-owned; it may be shared across worker threads.
    Stop and join all workers before closing the tracker or disposing the engines.
    Default lease_options coordinate rebuild and changes with separate pass leases.
    Pass ctx.lease_handle explicitly to dbmerge writes. lease_options=None disables coordination.
    """

    destination: str | tuple[str | None, str]
    sources: Iterable[str | tuple[str | None, str]]
    min_interval: float = 0.0
    enabled: bool = True

    def __init__(self, engine: Engine, *, tracker: MergeTracker, destination=None, sources=None,
                 lease_options: LeaseOptions | None = _DEFAULT_LEASE_OPTIONS,
                 lease_handle: LeaseHandle | None = None):
        if not isinstance(engine, Engine):
            raise IncorrectParameter("MartHandler requires a SQLAlchemy Engine")
        self.engine = engine
        if not isinstance(tracker, MergeTracker):
            raise IncorrectParameter("MartHandler requires a MergeTracker via tracker=")
        if tracker._closing or tracker._closed.is_set():
            raise IncorrectParameter("MartHandler requires an open tracker")
        self.tracker = tracker
        lease_options = _mart_lease_options(lease_options, lease_handle, tracker)
        self.lease_options = lease_options
        self.lease_handle = lease_handle
        self.destination = _split_name(
            destination if destination is not None else getattr(self, "destination", None))
        self.sources = _sources(sources if sources is not None else getattr(self, "sources", None))

    def setup(self, ctx: MartContext) -> None:
        """One-time preparation before the first run (e.g. create the mart table)."""

    def process_changes(self, ctx: MartContext) -> None:
        """Perform committed, idempotent work; the loop saves progress after successful return."""
        raise NotImplementedError(f"{type(self).__name__}.process_changes(ctx) is not implemented")

    def rebuild(self, ctx: MartContext) -> Iterator[str]:
        """A full rebuild, block by block: commit a block, then yield its label.

        The default is a single block: it runs process_changes() and yields "all". Subclasses that rebuild
        in chunks yield one label per committed block for logging and stop checks.
        An interrupted rebuild starts over on the next pass.
        """
        if ctx.rebuild_periods is not None:
            raise IncorrectParameter("rebuild_periods requires an overridden rebuild(ctx) that handles periods")
        ctx.logger.info("Mart %s: Rebuild block started (all)", _mart_lease_label(ctx.destination))
        self.process_changes(ctx)
        yield "all"

    def rebuild_blocks(self, ctx: MartContext) -> Iterable[RebuildPeriod]:
        """Supply the default (begin, end_exclusive) periods in execution order.

        Override this when using iter_rebuild_blocks() for a full rebuild.
        """
        raise NotImplementedError(f"{type(self).__name__}.rebuild_blocks(ctx) is not implemented")

    def iter_rebuild_blocks(self, ctx: MartContext) -> Iterator[tuple[str, date, date]]:
        """Yield and log (label, begin, end_exclusive) blocks for rebuild().

        Explicit periods take precedence and keep caller order. Otherwise
        rebuild_blocks(ctx) supplies periods in execution order. Commit each
        block before yielding its generated label from rebuild().
        """
        periods = self.rebuild_blocks(ctx) if ctx.rebuild_periods is None else ctx.rebuild_periods
        for begin, end in periods:
            label = f'{begin.isoformat()}..{end.isoformat()}'
            ctx.logger.info("Mart %s: Rebuild block started (%s)", _mart_lease_label(ctx.destination), label)
            yield label, begin, end

    def changed_since(self, ctx: MartContext, *columns) -> Any:
        """An OR of ``column > ctx.watermark`` — rows of the mart changed since the watermark."""
        return or_(*[column > ctx.watermark for column in columns])

    def execute(self, ctx: MartContext, sql: str, **params) -> None:
        """Run a SQL statement in its own transaction."""
        with ctx.engine.begin() as conn:
            if ctx.engine.dialect.name == 'postgresql':
                # Send unbound DDL batches directly, without prepared parameters.
                if not params:
                    conn.exec_driver_sql(sql)
                    return
            conn.execute(text(sql), params)

    def query(self, ctx: MartContext, sql: str, **params) -> list:
        """Run a SELECT and return all rows; the connection is released before returning."""
        with ctx.engine.connect() as conn:
            return conn.execute(text(sql), params).all()

    def loop(self, *, poll_interval: float = 2.0,
             schema: str | None = None) -> MartLoop:
        return MartLoop(self.engine, self.tracker, self.destination, self.sources,
                        self.process_changes, poll_interval=poll_interval,
                        setup=self.setup, rebuild=self.rebuild,
                        min_interval=self.min_interval, schema=schema,
                        enabled=self.enabled, lease_options=self.lease_options,
                        lease_handle=self.lease_handle)

    def run_forever(self, poll_interval: float = 2.0) -> None:
        """Poll until request_stop(); the caller owns the shared tracker and engines."""
        self._run(poll_interval, continuous=True)

    def run_once(self, *, rebuild: bool = False,
                 rebuild_periods: Iterable[RebuildPeriod] | None = None) -> bool:
        """Run one pending pass or attempt a rebuild in this call only.

        A normal pass without a saved watermark initializes it at the safe boundary
        and returns False without calling the handler. Rebuild explicitly to load history.
        A rebuild runs all blocks from the beginning.
        Passing half-open rebuild_periods implies rebuild and exposes the periods
        as ctx.rebuild_periods. A scoped rebuild does not publish a global watermark.
        False means no work ran (for example, another worker holds the lease).
        With rebuild=True or rebuild_periods, no request is queued or consumed.
        Use request_rebuild() to queue a full rebuild for any worker.
        Errors propagate; engines remain caller-owned.
        """
        if rebuild_periods is not None:
            periods = _validate_rebuild_periods(rebuild_periods)
            if type(self).rebuild is MartHandler.rebuild:
                raise IncorrectParameter("rebuild_periods requires an overridden rebuild(ctx) that handles periods")
            return self._run(continuous=False, rebuild=True, rebuild_periods=periods)
        return self._run(continuous=False, rebuild=rebuild)

    def _run(self, poll_interval=2.0, *, continuous, rebuild=False, rebuild_periods=None):
        tracker = self.tracker
        if tracker._closing or tracker._closed.is_set():
            raise IncorrectParameter("Cannot run a mart with a closed tracker")
        loop = self.loop(poll_interval=poll_interval)
        _running_loops.append(loop)
        try:
            if continuous:
                loop.run_forever()
            elif rebuild:
                return loop._run_once(rebuild=True, rebuild_periods=rebuild_periods)
            else:
                return loop.run_if_pending()
        finally:
            try:
                loop.close()
            finally:
                _running_loops.remove(loop)


# Backward-compatible alias; prefer MartHandler in new code.
Handler = MartHandler


_running_loops: list["MartLoop"] = []
_all_loops = weakref.WeakSet()
_stop_requested = threading.Event()


def request_stop(*_args) -> None:
    """Ask every mart loop to stop after its current pass.

    Accepts the two arguments a signal handler receives, so it can be passed directly to
    ``signal.signal``.
    """
    _stop_requested.set()
    for loop in list(_all_loops):
        loop.request_stop()


def reset_stop() -> None:
    """Allow new loops to start after a process-wide stop; existing stopped loops stay stopped."""
    _stop_requested.clear()


def rebuild_requested(engine: Engine, destination, *, schema: str | None = None) -> bool:
    """Whether a full rebuild was requested for a mart; its next pass will perform it."""
    table = _ensure_marts_table(engine, schema)
    destination_schema, table_name = _split_name(destination)
    with engine.connect() as conn:
        return bool(conn.scalar(select(table.c.full_rebuild_is_required)
                                .where(_marts_row_where(table, destination_schema, table_name))))


def request_rebuild(engine: Engine, destination, *, schema: str | None = None) -> None:
    """Request a full rebuild of a mart; the next pass of its MartLoop performs it."""
    _request_rebuild(engine, destination, schema, None)


def _request_rebuild(engine, destination, schema, encoded_periods):
    table = _ensure_marts_table(engine, schema)
    destination_schema, table_name = _split_name(destination)
    _ensure_state_row(engine, table, destination_schema, table_name)
    with engine.begin() as conn:
        conn.execute(update(table).where(_marts_row_where(table, destination_schema, table_name))
                     .values(full_rebuild_is_required=True, rebuild_request=str(uuid.uuid4()),
                             requested_rebuild_periods=encoded_periods))


def _ensure_state_row(engine, table, destination_schema, table_name):
    condition = _marts_row_where(table, destination_schema, table_name)
    with engine.connect() as conn:
        if conn.scalar(select(table.c.table_name).where(condition)) is not None:
            return
        try:
            conn.execute(insert(table).values(table_name=table_name, schema=destination_schema or " "))
            conn.commit()
        except IntegrityError:
            conn.rollback()
            if conn.scalar(select(table.c.table_name).where(condition)) is None:
                raise


def _advance_watermark(conn, table, destination_schema, table_name, value, *, initialize=False):
    watermark = table.c.watermark
    stamp = literal(value, type_=watermark.type)
    if conn.dialect.name == "cockroachdb":
        stamp = cast(stamp, watermark.type)
    condition = watermark.is_(None) if initialize else or_(watermark.is_(None), watermark < stamp)
    result = conn.execute(update(table).where(_marts_row_where(table, destination_schema, table_name),
                                             condition).values(watermark=stamp))
    return result.rowcount > 0
