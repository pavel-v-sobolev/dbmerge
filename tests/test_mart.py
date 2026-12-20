"""Tests for dbmerge.mart: the MartLoop and its lease."""

import threading
import time
import uuid
from datetime import datetime, timedelta

import pytest

from dbmerge import (IncorrectParameter, Lease, MartLoop, MartHandler, MergeTracker, dbmerge,
                     drop_table_if_exists, rebuild_requested, request_rebuild,
                     request_stop)

from conftest import engines, make_engine


@pytest.fixture(autouse=True)
def reset_process_stop():
    from dbmerge import reset_stop
    reset_stop()
    yield
    reset_stop()


@pytest.mark.parametrize("dialect_name", ["mssql", "oracle"])
def test_marts_boolean_default_uses_dialect_literal(dialect_name):
    import importlib
    from sqlalchemy import MetaData
    from sqlalchemy.schema import CreateTable
    from dbmerge.mart import _marts_table

    dialect = importlib.import_module(f"sqlalchemy.dialects.{dialect_name}").dialect()
    ddl = str(CreateTable(_marts_table(MetaData(), None)).compile(dialect=dialect))
    assert "DEFAULT 0" in ddl
    assert "DEFAULT false" not in ddl


def test_whole_handler_owns_watermark(engine, tracker):
    from datetime import datetime
    destination = (None, f"progress_{uuid.uuid4().hex[:8]}")
    tracker.mark_watermark(destination[1], datetime(2000, 1, 1))
    tracker.exec(lambda: 1, destination="source")
    fail = [True]

    def process_changes(ctx):
        tracker.exec(lambda: 1, destination=destination)
        assert tracker.watermark(destination[1]).year == 2000
        if fail[0]:
            raise RuntimeError("second write failed")

    loop = MartLoop(engine, tracker, destination, ["source"], process_changes)
    try:
        with pytest.raises(RuntimeError, match="second write failed"):
            loop.run_if_pending()
        assert tracker.watermark(destination[1]).year == 2000
        fail[0] = False
        assert loop.run_if_pending()
        assert tracker.watermark(destination[1]).year > 2000
        assert not loop._lease.still_mine(loop.name)
    finally:
        loop.close()


def test_rebuild_request_before_completion_is_retained(engine, tracker, monkeypatch):
    destination = (None, f"starting_{uuid.uuid4().hex[:8]}")
    loop = MartLoop(engine, tracker, destination, ["source"], lambda ctx: None)
    request_rebuild(engine, destination, schema=tracker.schema)
    guard = loop._guard_progress
    requested = threading.Event()
    errors = []

    def request():
        try:
            request_rebuild(engine, destination, schema=tracker.schema)
        except Exception as exc:
            errors.append(exc)
        finally:
            requested.set()

    def guard_with_concurrent_request(conn):
        # A newer request must survive the old pass's completion UPDATE.
        if not requested.is_set():
            thread = threading.Thread(target=request)
            thread.start()
            thread.join(10)
            assert not thread.is_alive()
            assert not errors
        guard(conn)

    monkeypatch.setattr(loop, "_guard_progress", guard_with_concurrent_request)
    try:
        assert loop.run_if_pending()
        assert rebuild_requested(engine, destination, schema=tracker.schema)
        assert loop.run_if_pending()
        assert not rebuild_requested(engine, destination, schema=tracker.schema)
    finally:
        loop.close()


def test_legacy_marts_table_requeues_unfinished_rebuild(engine, tracker, monkeypatch):
    import importlib
    from sqlalchemy import Boolean, Column, MetaData, String, Table, Text, inspect, select
    from dbmerge.mart import _ensure_marts_table

    name = f"legacy_marts_{uuid.uuid4().hex[:8]}"
    monkeypatch.setattr(importlib.import_module("dbmerge.mart"), "MARTS_TABLE", name)
    legacy = Table(name, MetaData(),
                   Column("table_name", String(255), primary_key=True),
                   Column("schema", String(255), primary_key=True),
                   Column("full_rebuild_is_required", Boolean, nullable=False),
                   Column("rebuild_cursor", String(255)), Column("active_rebuild_periods", Text),
                   schema=tracker.schema)
    try:
        legacy.create(engine)
        with engine.begin() as conn:
            conn.execute(legacy.insert(), [
                dict(table_name="mart", schema="business", rebuild_cursor="block-1",
                     active_rebuild_periods='[["2026-01-01","2026-02-01"]]', full_rebuild_is_required=False),
                dict(table_name="new_request", schema="business", rebuild_cursor="block-1",
                     active_rebuild_periods='[["2026-01-01","2026-02-01"]]', full_rebuild_is_required=True),
            ])
        table = _ensure_marts_table(engine, tracker.schema)
        _ensure_marts_table(engine, tracker.schema)  # Repeated startup must be safe.
        assert {"rebuild_request", "requested_rebuild_periods", "watermark"} <= {
            column["name"] for column in inspect(engine).get_columns(name, schema=tracker.schema)}
        with engine.connect() as conn:
            row = conn.execute(select(table).where(table.c.table_name == "mart")).one()
            assert conn.scalars(select(legacy.c.rebuild_cursor)).all() == [None, None]
            assert row.full_rebuild_is_required
            assert row.rebuild_request is None
            assert row.requested_rebuild_periods == '[["2026-01-01","2026-02-01"]]'
            assert row.watermark is None
            newer = conn.execute(select(table).where(table.c.table_name == "new_request")).one()
            assert newer.full_rebuild_is_required and newer.requested_rebuild_periods is None
        request_rebuild(engine, ("business", "mart"), schema=tracker.schema)
        assert rebuild_requested(engine, ("business", "mart"), schema=tracker.schema)
    finally:
        # Keep reflection (checkfirst's SELECT) outside the DDL transaction on CockroachDB.
        legacy.drop(engine, checkfirst=False)


def test_rebuild_restarts_in_new_process_after_crash(engine, tracker):
    import subprocess
    import sys
    from datetime import datetime
    from sqlalchemy import update

    destination = f"restart_{uuid.uuid4().hex[:8]}"
    script = """
import os, sys
from sqlalchemy import create_engine
from dbmerge import MergeTracker, MartLoop
engine = create_engine(sys.argv[1])
tracker = MergeTracker(engine, table_name=sys.argv[2], schema=sys.argv[3] or None)
def rebuild(ctx):
    print('block-1', flush=True)
    yield 'block-1'
    if sys.argv[5] == 'crash':
        os._exit(74)
    yield 'block-2'
loop = MartLoop(engine, tracker, sys.argv[4], ['source'], lambda ctx: None, rebuild=rebuild)
assert loop.run_if_pending()
loop.close()
tracker.close()
"""
    request_rebuild(engine, destination, schema=tracker.schema)
    args = [sys.executable, "-c", script, engine.url.render_as_string(hide_password=False),
            tracker.table.name, tracker.schema or "", destination]
    first = subprocess.run(args + ["crash"], capture_output=True, text=True, timeout=30)
    assert first.returncode == 74, first.stderr
    assert rebuild_requested(engine, destination, schema=tracker.schema)
    assert tracker.watermark(destination) is None
    with engine.begin() as conn:
        conn.execute(update(tracker.table).where(tracker.table.c.row_kind == "lease")
                     .values(heartbeat_at=datetime(2000, 1, 1)))
    second = subprocess.run(args + ["restart"], capture_output=True, text=True, timeout=30)
    assert second.returncode == 0, second.stderr
    assert second.stdout.splitlines() == ["block-1"]
    assert tracker.watermark(destination) is not None
    assert not rebuild_requested(engine, destination, schema=tracker.schema)


def test_disabled_scoped_consumer_catches_up(engine, tracker):
    from datetime import datetime
    destination = (None, f"scoped_{uuid.uuid4().hex[:8]}")
    tracker.mark_watermark(destination[1], datetime(2000, 1, 1))
    calls = []
    loop = MartLoop(engine, tracker, destination, ["scoped_source"], calls.append,
                    enabled=False)
    try:
        tracker.exec(lambda: 1, destination="scoped_source", scope="full_load")
        assert not loop.run_if_pending()
        loop.enabled = True
        assert loop.run_if_pending()
        calls.clear()
        loop.enabled = False
        if engine.dialect.name in ("sqlite", "mysql", "mariadb", "oracle"):
            time.sleep(1.1)
        tracker.exec(lambda: 1, destination="scoped_source", scope="changes")
        tracker.exec(lambda: False, destination="scoped_source", scope="changes")
        assert not loop.run_if_pending()
        loop.enabled = True
        assert loop.run_if_pending()
        assert len(calls) == 1
    finally:
        loop.close()


def test_rebuild_request_during_failing_pass_is_retained(engine, tracker):
    destination = (None, f"repeat_{uuid.uuid4().hex[:8]}")
    fail = [True]
    starts = []

    def rebuild(ctx):
        starts.append(ctx.full_rebuild)
        if fail[0]:
            fail[0] = False
            request_rebuild(engine, destination, schema=tracker.schema)
            raise RuntimeError("before first block")
        yield "block"

    loop = MartLoop(engine, tracker, destination, ["source"], lambda ctx: None, rebuild=rebuild)
    try:
        request_rebuild(engine, destination, schema=tracker.schema)
        with pytest.raises(RuntimeError, match="before first block"):
            loop.run_if_pending()
        assert rebuild_requested(engine, destination, schema=tracker.schema)
        assert loop.run_if_pending()
        assert not rebuild_requested(engine, destination, schema=tracker.schema)
        assert starts == [True, True]
    finally:
        loop.close()


def test_lease_loss_does_not_commit_watermark(engine, tracker):
    from datetime import datetime
    from sqlalchemy import update
    from dbmerge import LeaseLost
    destination = (None, f"lost_{uuid.uuid4().hex[:8]}")
    tracker.mark_watermark(destination[1], datetime(2000, 1, 1))
    tracker.exec(lambda: 1, destination="source")

    def process_changes(ctx):
        with engine.begin() as conn:
            conn.execute(update(tracker.table).where(
                tracker.table.c.id == ctx.lease_handle.token).values(owner="successor"))

    loop = MartLoop(engine, tracker, destination, ["source"], process_changes)
    try:
        # The heartbeat can notice the successor before the foreground guard,
        # so assert the public exception type rather than a timing-specific text.
        with pytest.raises(LeaseLost):
            loop.run_if_pending()
        assert tracker.watermark(destination[1]).year == 2000
    finally:
        loop.close()


def test_process_stop_reaches_direct_and_future_loops(engine, tracker):
    from dbmerge import reset_stop
    loop = RecordingHandler(engine, tracker=tracker).loop()
    request_stop()
    future = RecordingHandler(engine, tracker=tracker).loop()
    try:
        assert not loop.run_if_pending()
        assert not future.run_if_pending()
        reset_stop()
        assert loop._stop_requested() and future._stop_requested()
    finally:
        loop.close()
        future.close()


def test_process_stop_during_mart_registration_is_not_lost(engine, tracker, monkeypatch):
    register = MartLoop._ensure_marts_row

    def register_and_stop(loop):
        register(loop)
        request_stop()

    monkeypatch.setattr(MartLoop, '_ensure_marts_row', register_and_stop)
    loop = RecordingHandler(engine, tracker=tracker).loop()
    try:
        assert loop._stop_requested()
    finally:
        loop.close()


def test_scope_filter_does_not_exclude_full_load_from_boundary(engine, tracker):
    from datetime import datetime
    # This tests scope, not expiry. SQLite's second-resolution clock can make a
    # one-second test TTL expire across a second boundary before its next heartbeat.
    tracker.heartbeat_ttl = 60.0
    destination = (None, f"boundary_{uuid.uuid4().hex[:8]}")
    tracker.mark_watermark(destination[1], datetime(2000, 1, 1))
    active, started = tracker._begin("source", "", "full_load")
    # Compare against the stored value: Oracle DATE rounds away fractional seconds.
    from sqlalchemy import select
    with engine.connect() as conn:
        started = conn.scalar(select(tracker.table.c.started_at).where(tracker.table.c.id == active))
    tracker.exec(lambda: 1, destination="source", scope="changes")
    seen = []
    loop = MartLoop(engine, tracker, destination, ["source"], seen.append)
    try:
        assert loop.run_if_pending()
        assert seen[0].next_watermark == started
    finally:
        tracker._abandon(active)
        loop.close()


def test_plain_handler_consumes_explicit_rebuild(engine, tracker, caplog):
    destination = (None, f"plain_{uuid.uuid4().hex[:8]}")
    seen = []

    def process(ctx):
        assert caplog.messages[-1].endswith('Rebuild block started')
        seen.append(ctx)

    loop = MartLoop(engine, tracker, destination, ["source"], process)
    try:
        request_rebuild(engine, destination, schema=tracker.schema)
        with caplog.at_level('INFO', logger='dbmerge'):
            assert loop.run_if_pending()
        assert seen[0].full_rebuild
        assert not rebuild_requested(engine, destination, schema=tracker.schema)
        assert not loop.run_if_pending()
    finally:
        loop.close()


def test_close_waits_for_pass_without_releasing_lease_early(engine, tracker):
    destination = (None, f"close_{uuid.uuid4().hex[:8]}")
    tracker.mark_watermark(destination[1], datetime(2000, 1, 1))
    started, finish, closed = threading.Event(), threading.Event(), threading.Event()
    errors = []
    tracker.exec(lambda: 1, destination="source")

    def process_changes(ctx):
        started.set()
        assert finish.wait(timeout=10)

    loop = MartLoop(engine, tracker, destination, ["source"], process_changes)

    def run():
        try:
            loop.run_if_pending()
        except BaseException as exc:
            errors.append(exc)

    worker = threading.Thread(target=run, daemon=True)
    closer = threading.Thread(target=lambda: (loop.close(), closed.set()), daemon=True)
    worker.start()
    assert started.wait(timeout=5)
    closer.start()
    try:
        assert not closed.wait(timeout=0.1)
        assert loop._lease.still_mine(loop.name)
    finally:
        finish.set()
        worker.join(timeout=10)
        closer.join(timeout=10)
    assert closed.is_set() and errors == []
    assert not loop.run_if_pending()

_TRACKING_ENGINES = [name for name in engines if name not in ("clickhouse", "duckdb")]


def _schema(engine):
    return None if engine.dialect.name == "sqlite" else "target"


def _dbmerge(engine, **kwargs):
    return dbmerge(engine, schema=_schema(engine), **kwargs)


@pytest.fixture(params=_TRACKING_ENGINES)
def engine(request):
    eng = make_engine(request.param)
    drop_table_if_exists(eng, "orders", schema=_schema(eng))
    drop_table_if_exists(eng, "mart", schema=_schema(eng))
    # Mart state is shared across trackers, unlike their UUID-named journals.
    # Do not let an earlier test's watermark/cursor suppress the next rebuild.
    drop_table_if_exists(eng, "dbmerge_marts", schema=_schema(eng))
    return eng


@pytest.fixture()
def tracker(engine):
    # Functional mart tests must tolerate CI scheduling pauses. Expiry contracts
    # are tested separately with explicitly aged heartbeats in test_tracking.py.
    tr = MergeTracker(engine, table_name=f"tracking_{uuid.uuid4().hex[:8]}",
                      schema=_schema(engine), heartbeat_period=0.05, heartbeat_ttl=30.0)
    yield tr
    tr.close()


def _rows(name="a"):
    return [{"id": 1, "name": name}, {"id": 2, "name": name}]


@pytest.mark.parametrize('tracked', [False, True])
def test_first_pass_initializes_without_backfill(engine, tracker, caplog, tracked):
    with _dbmerge(engine, table_name='orders', data=_rows(), key=['id']) as merge:
        tracker.exec_merge(merge) if tracked else merge.exec()

    def unexpected(ctx):
        pytest.fail('Initialization must not run callbacks')

    destination = f'initial_{uuid.uuid4().hex[:8]}'
    loop = MartLoop(engine, tracker, destination, [(_schema(engine), 'orders')],
                    unexpected, setup=unexpected, rebuild=unexpected)
    try:
        before = tracker.safe_boundary('orders', schema=_schema(engine) or '')
        with caplog.at_level('INFO', logger='dbmerge'):
            assert not loop.run_if_pending()
            watermark = tracker.watermark(destination)
            after = tracker.safe_boundary('orders', schema=_schema(engine) or '')
            # Some journals store timestamps with less precision than the database clock.
            precision = timedelta(seconds=1)
            assert before - precision < watermark < after + precision
            assert not loop.run_if_pending()
        assert tracker.watermark(destination) == watermark
        assert sum(record.levelname == 'INFO' and 'Run an explicit rebuild' in record.getMessage()
                   for record in caplog.records) == 1
        assert not any('block started' in message for message in caplog.messages)
        assert not rebuild_requested(engine, destination, schema=tracker.schema)
    finally:
        loop.close()


def test_initialization_respects_active_source_write(engine, tracker):
    seen = []
    loop = MartLoop(engine, tracker, 'active_source_mart', ['active_source'], seen.append)

    def write():
        time.sleep(2.1)  # Distinguish the write's start from now even after rounding to seconds.
        assert not loop.run_if_pending()
        assert not seen
        return 1

    try:
        record, _ = tracker.exec(write, destination='active_source')
        initial = tracker.watermark('active_source_mart')
        assert abs(initial - record.started_at) < timedelta(seconds=1)
        assert loop.run_if_pending()
        assert len(seen) == 1 and seen[0].watermark == initial
    finally:
        loop.close()


def test_failed_increment_does_not_advance_initial_watermark(engine, tracker):
    tracker.heartbeat_ttl = 30.0
    destination = f'initial_fail_{uuid.uuid4().hex[:8]}'
    attempts = []

    def process(ctx):
        attempts.append(ctx.full_rebuild)
        if len(attempts) == 1:
            raise RuntimeError('source not ready')

    loop = MartLoop(engine, tracker, destination, ['unready_source'], process)
    try:
        assert not loop.run_if_pending()
        initial = tracker.watermark(destination)
        time.sleep(1.1)
        tracker.exec(lambda: 1, destination='unready_source')
        with pytest.raises(RuntimeError, match='source not ready'):
            loop.run_if_pending()
        assert tracker.watermark(destination) == initial
        assert loop.run_if_pending()
        assert attempts == [False, False]
        assert tracker.watermark(destination) > initial
    finally:
        loop.close()


@pytest.mark.parametrize('disabled', [False, True])
def test_loop_registers_without_resetting_existing_state(engine, tracker, disabled):
    from datetime import datetime
    from sqlalchemy import select, update
    from dbmerge.mart import _ensure_marts_table, _marts_row_where
    destination = ('logical_schema', f'registered_{uuid.uuid4().hex[:8]}')
    table = _ensure_marts_table(tracker.engine, tracker.schema)
    where = _marts_row_where(table, *destination)
    callback = lambda ctx: pytest.fail('registration must not calculate data')
    loop = MartLoop(engine, tracker, destination, ['source'], callback, enabled=not disabled)
    try:
        with engine.connect() as conn:
            row = conn.execute(select(table).where(where)).one()
        assert not row.full_rebuild_is_required
        assert row.rebuild_request is None
        assert tracker.watermark(destination[1], schema=destination[0]) is None
        if disabled:
            assert not loop.run_if_pending()
        else:
            loop.request_stop()
            assert not loop.run_if_pending()
    finally:
        loop.close()
    boundary = datetime(2000, 1, 1)
    with engine.begin() as conn:
        conn.execute(update(table).where(where).values(full_rebuild_is_required=True,
                     rebuild_request='existing-token'))
    tracker.mark_watermark(destination[1], boundary, schema=destination[0])
    second = MartLoop(engine, tracker, destination, ['source'], callback, enabled=False)
    try:
        with engine.connect() as conn:
            row = conn.execute(select(table).where(where)).one()
        assert row.full_rebuild_is_required
        assert row.rebuild_request == 'existing-token'
        assert tracker.watermark(destination[1], schema=destination[0]).replace(tzinfo=None) == boundary
    finally:
        second.close()


def test_registration_with_existing_watermark_does_not_rebuild(engine, tracker):
    from datetime import datetime
    destination = f'existing_{uuid.uuid4().hex[:8]}'
    tracker.mark_watermark(destination, datetime(2000, 1, 1))
    loop = MartLoop(engine, tracker, destination, ['unchanged'], lambda ctx: pytest.fail('unexpected rebuild'))
    try:
        assert not loop.run_if_pending()
        assert tracker.watermark(destination).year == 2000
    finally:
        loop.close()


def test_failed_loop_constructor_closes_only_owned_resources(engine, tracker, monkeypatch):
    from unittest.mock import patch
    from dbmerge.mart import _all_loops
    before = set(_all_loops)

    def fail(self):
        raise RuntimeError('registration failed')

    monkeypatch.setattr(MartLoop, '_ensure_marts_row', fail)
    with patch.object(Lease, 'close', autospec=True) as close:
        with pytest.raises(RuntimeError, match='registration failed'):
            MartLoop(engine, tracker, 'failed', ['source'], lambda ctx: None)
        close.assert_called_once()
    assert set(_all_loops) == before
    lease = tracker._get_lease()
    lease.ensure('borrowed_initialization')
    assert lease.acquire('borrowed_initialization')
    try:
        handle = lease.handle('borrowed_initialization')
        with patch.object(lease, 'close') as close:
            with pytest.raises(RuntimeError, match='registration failed'):
                MartLoop(engine, tracker, 'failed', ['source'], lambda ctx: None, lease_handle=handle)
            close.assert_not_called()
        handle.check()
    finally:
        lease.release('borrowed_initialization')
    assert set(_all_loops) == before


def test_mart_runs_when_source_changed(engine, tracker, caplog):
    seen = []

    def process_changes(ctx):
        assert caplog.messages[-1].endswith('Change block started')
        seen.append(ctx)
        with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                     data=[{"id": 1}], key=["id"]) as merge:
            ctx.tracker.exec_merge(merge)

    mart = MartLoop(engine, tracker, destination=(_schema(engine), "mart"),
                    sources=[(_schema(engine), "orders")], process_changes=process_changes)

    assert not mart.run_if_pending()
    initial = tracker.watermark('mart', schema=_schema(engine))
    time.sleep(1.1)
    with _dbmerge(engine, table_name="orders", data=_rows(), key=["id"]) as merge:
        tracker.exec_merge(merge)
    time.sleep(1.1)
    caplog.set_level('INFO', logger='dbmerge')
    assert mart.run_if_pending() is True
    assert len(seen) == 1 and seen[0].full_rebuild is False
    assert seen[0].watermark == initial

    assert mart.run_if_pending() is False          # nothing new since
    assert len(seen) == 1

    time.sleep(1.1)
    with _dbmerge(engine, table_name="orders", data=_rows("changed"), key=["id"]) as merge:
        tracker.exec_merge(merge)
    # A subsequent no-op must not hide the change before the mart observes it.
    with _dbmerge(engine, table_name="orders", data=_rows("changed"), key=["id"]) as merge:
        record, _ = tracker.exec_merge(merge)
    assert not record.changed
    time.sleep(1.1)
    assert mart.run_if_pending() is True           # a real change: incremental
    assert len(seen) == 2 and seen[1].full_rebuild is False

    mart.close()


def test_mart_lease_exclusivity(engine, tracker):
    lease1 = Lease(engine, tracker.table, "owner1")
    lease2 = Lease(engine, tracker.table, "owner2")
    ran = []
    tracker.mark_watermark('mart', datetime(2000, 1, 1), schema=_schema(engine))

    with _dbmerge(engine, table_name="orders", data=_rows(), key=["id"]) as merge:
        tracker.exec_merge(merge)

    m1 = MartLoop(engine, tracker, (_schema(engine), "mart"), [(_schema(engine), "orders")],
                  lambda ctx: ran.append("m1"))
    m2 = MartLoop(engine, tracker, (_schema(engine), "mart"), [(_schema(engine), "orders")],
                  lambda ctx: ran.append("m2"))

    assert m1.run_if_pending() is True
    assert m2.run_if_pending() is False
    assert ran == ["m1"]

    m1.close()
    m2.close()
    lease1.close()
    lease2.close()


class RecordingHandler(MartHandler):
    destination = "mart"
    sources = ["orders"]

    def __init__(self, engine, *, tracker):
        super().__init__(engine, tracker=tracker, destination=(_schema(engine), "mart"),
                         sources=[(_schema(engine), "orders")])
        self.setup_calls = 0
        self.process_changes_calls = 0
        self.rebuild_calls = 0

    def setup(self, ctx):
        self.setup_calls += 1

    def process_changes(self, ctx):
        self.process_changes_calls += 1
        with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                     data=[{"id": 1}], key=["id"]) as merge:
            ctx.tracker.exec_merge(merge)

    def rebuild(self, ctx):
        self.rebuild_calls += 1
        self.process_changes(ctx)


def test_handler_setup_and_rebuild(engine, tracker):
    h = RecordingHandler(engine, tracker=tracker)
    mart = h.loop()

    request_rebuild(engine, h.destination, schema=tracker.schema)
    assert mart.run_if_pending() is True
    assert (h.setup_calls, h.rebuild_calls, h.process_changes_calls) == (1, 1, 1)

    assert mart.run_if_pending() is False                 # no new change
    assert (h.setup_calls, h.rebuild_calls, h.process_changes_calls) == (1, 1, 1)

    time.sleep(1.1)
    with _dbmerge(engine, table_name="orders", data=_rows("changed"), key=["id"]) as merge:
        tracker.exec_merge(merge)
    time.sleep(1.1)
    assert mart.run_if_pending() is True                  # incremental: process_changes, not rebuild
    assert h.setup_calls == 1
    assert h.rebuild_calls == 1
    assert h.process_changes_calls == 2
    mart.close()


@pytest.mark.parametrize("kwargs", [
    {}, {"destination": "mart"}, {"sources": ["orders"]},
    {"destination": "", "sources": ["orders"]},
    {"destination": "mart", "sources": []},
    {"destination": "mart", "sources": "orders"},
    {"destination": ("invalid",), "sources": ["orders"]},
])
def test_handler_requires_destination_and_sources(engine, tracker, kwargs):
    with pytest.raises(IncorrectParameter):
        MartHandler(engine, tracker=tracker, **kwargs)


def test_handler_requires_engine():
    with pytest.raises(TypeError):
        MartHandler()
    with pytest.raises(IncorrectParameter):
        MartHandler(None, tracker=None, destination="mart", sources=["orders"])


def test_sources_are_isolated_per_instance(engine, tracker):
    first = RecordingHandler(engine, tracker=tracker)
    second = RecordingHandler(engine, tracker=tracker)
    assert first.sources == second.sources == frozenset({(_schema(engine), "orders")})
    assert first.destination == (_schema(engine), "mart")
    assert not hasattr(first, "name")


def test_default_lease_is_destination_scoped(engine, tracker):
    first = MartLoop(engine, tracker, ("a", "mart"), ["orders"], lambda ctx: None)
    second = MartLoop(engine, tracker, ("a", "mart"), ["orders"], lambda ctx: None)
    other = MartLoop(engine, tracker, ("b", "mart"), ["orders"], lambda ctx: None)
    try:
        assert first._lease.acquire(first.name)
        assert not second._lease.acquire(second.name)
        assert other._lease.acquire(other.name)
    finally:
        first.close()
        second.close()
        other.close()


@pytest.mark.parametrize('destination', [
    (None, 'daily_sales'),
    'sales.daily_sales',
    ('sales.eu', r'daily.sales:raw\v1'),
])
def test_mart_lease_fields_in_tracking_table(engine, tracker, destination):
    from sqlalchemy import select

    def process(ctx):
        t = tracker.table
        schema, name = ctx.destination
        with engine.connect() as conn:
            row = conn.execute(select(t.c.schema, t.c.table_name, t.c.scope, t.c.id)
                               .where(t.c.row_kind == 'lease', t.c.owner.is_not(None))).one()
        assert row == (schema, name, 'rebuild', ctx.lease_handle.token)

    loop = MartLoop(engine, tracker, destination, ['orders'], process, setup=lambda ctx: None)
    try:
        request_rebuild(engine, destination, schema=tracker.schema)
        assert loop.run_if_pending()
        t = tracker.table
        with engine.connect() as conn:
            rows = conn.execute(select(t.c.id, t.c.schema, t.c.table_name, t.c.scope, t.c.owner)
                                .where(t.c.row_kind == 'lease')).all()
        assert {(row.schema, row.table_name, row.scope) for row in rows} == {
            (*loop.destination, phase) for phase in ('rebuild', 'changes', 'setup')}
        assert len({row.id for row in rows}) == 3
        assert all(row.owner is None for row in rows)
    finally:
        loop.close()


def test_legacy_mart_lease_is_normalized_without_interrupting_its_owner(engine, tracker):
    from sqlalchemy import select, update
    from dbmerge import LeaseLost

    loop = MartLoop(engine, tracker, 'sales.daily_sales', ['orders'], lambda ctx: None)
    lease, name = loop._lease, loop.name
    t = tracker.table
    legacy_id = lease._legacy_id(name)
    condition = t.c.id == legacy_id
    try:
        # Simulate the row left by a worker that used scope as its acquisition token.
        with engine.begin() as conn:
            conn.execute(update(t).where(lease._row_condition(name)).values(
                id=legacy_id, table_name='sales.daily_sales:rebuild', schema=None,
                scope='a' * 32, owner='old-worker'))
            legacy = conn.execute(select(t).where(condition)).one()
        lease.ensure(name)
        assert not lease.acquire(name)
        with engine.begin() as conn:
            assert conn.execute(select(t).where(condition)).one() == legacy
            conn.execute(update(t).where(condition).values(owner=None))

        lease.ensure(name)
        with engine.connect() as conn:
            assert conn.execute(select(t.c.schema, t.c.table_name, t.c.scope)
                                .where(condition)).one() == ('sales', 'daily_sales', 'rebuild')
        assert lease.acquire(name)
        old_handle = lease.handle(name)
        assert old_handle.token != legacy_id
        lease.release(name)
        assert lease.acquire(name)
        new_handle = lease.handle(name)
        assert old_handle.token != new_handle.token
        with pytest.raises(LeaseLost):
            old_handle.check()
        with engine.connect() as conn:
            assert conn.scalar(select(t.c.id).where(lease._row_condition(name))) == new_handle.token
            assert conn.scalar(select(1).where(old_handle.sql_condition())) is None
        with pytest.raises(LeaseLost), engine.begin() as conn:
            old_handle.guard_progress(conn)
        new_handle.check()
    finally:
        loop.close()


@pytest.mark.parametrize(('dialect', 'driver', 'args', 'attempts'), [
    ('mssql', 'pymssql', (1205, b'Transaction was deadlocked'), 5),
    ('mssql', 'pyodbc', ('40001', 'Transaction was chosen as the deadlock victim. (1205)'), 5),
    ('mssql', 'mssqlpython', ('Driver Error: Serialization failure; DDBC Error: '
                            'Transaction (Process ID 71) was deadlocked on lock resources with another '
                            'process and has been chosen as the deadlock victim. Rerun the transaction.',), 5),
    ('mssql', 'mssqlpython', ('Driver Error: Serialization failure',), 1),
    ('mssql', 'pyodbc', ('40001', 'Serialization failure'), 1),
    ('mssql', 'pymssql', (1222, b'Lock request time out period exceeded'), 1),
    ('mysql', 'pymysql', (1213, 'Deadlock found when trying to get lock'), 5),
    ('mariadb', 'mariadbconnector', ('Deadlock found when trying to get lock; try restarting transaction',), 5),
    ('mysql', 'mysqlconnector', (1205, 'Lock wait timeout exceeded'), 1),
    ('postgresql', 'psycopg', (1205, b'Transaction was deadlocked'), 1),
])
def test_lease_deadlock_retry_is_specific_and_bounded(dialect, driver, args, attempts, monkeypatch):
    from types import SimpleNamespace
    from unittest.mock import Mock
    from sqlalchemy.exc import DBAPIError
    from dbmerge.lease import _retry_lease_deadlock

    engine = SimpleNamespace(dialect=SimpleNamespace(name=dialect, driver=driver))
    exc = DBAPIError(None, None, Exception(*args))
    sleep = Mock()
    monkeypatch.setattr('dbmerge.lease.time.sleep', sleep)
    operation = Mock(side_effect=exc)
    with pytest.raises(DBAPIError) as raised:
        _retry_lease_deadlock(engine, operation)
    assert raised.value is exc
    assert operation.call_count == attempts
    assert sleep.call_count == attempts - 1
    if attempts > 1:
        operation = Mock(side_effect=[exc, False])
        assert _retry_lease_deadlock(engine, operation) is False
        assert operation.call_count == 2


def test_parallel_mart_registration_creates_one_lease_per_phase(engine, tracker):
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy import select

    # Precreate mart state so the race is on lease registration, not on schema DDL.
    destination = ('sales', 'daily_sales')
    idle = MartLoop(engine, tracker, destination, ['orders'], lambda ctx: None, lease_options=None)
    idle.close()
    start = threading.Barrier(4)

    def run():
        start.wait(timeout=10)
        loop = MartLoop(engine, tracker, destination, ['orders'], lambda ctx: None)
        try:
            return loop, loop._lease.acquire(loop.name)
        except BaseException:
            loop.close()
            raise

    futures = []
    try:
        with ThreadPoolExecutor(max_workers=4) as executor:
            for _ in range(4):
                futures.append(executor.submit(run))
            # Keep successful leases held until all workers are done, even if a peer
            # fails. A second barrier would mask the peer's error as BrokenBarrierError.
            assert sum(future.result(timeout=25)[1] for future in futures) == 1
    finally:
        for future in futures:
            if future.exception() is None:
                future.result()[0].close()
    t = tracker.table
    with engine.connect() as conn:
        rows = conn.execute(select(t.c.schema, t.c.table_name, t.c.scope)
                            .where(t.c.row_kind == 'lease')).all()
    assert sorted(rows) == [('sales', 'daily_sales', 'changes'), ('sales', 'daily_sales', 'rebuild')]


def test_mart_lease_does_not_acquire_an_operation_row_with_the_same_name(engine, tracker):
    from datetime import datetime
    from unittest.mock import patch
    from sqlalchemy import select, update

    t = tracker.table
    label = 'daily_sales'
    # Prevent a pending operation heartbeat from racing the deliberate backdate below.
    with patch.object(MergeTracker, '_ensure_heartbeat'):
        tracker.exec(lambda: False, destination=label)
    operation = (t.c.row_kind == 'operation') & (t.c.table_name == label)

    with engine.begin() as conn:
        # An expired heartbeat would let a table_name-only acquisition modify the operation.
        conn.execute(update(t).where(operation).values(heartbeat_at=datetime(2000, 1, 1)))
        before = conn.execute(select(t).where(operation)).one()

    loop = MartLoop(engine, tracker, 'daily_sales', ['orders'], lambda ctx: None)
    try:
        assert loop._lease.acquire(loop.name)
        handle = loop._lease.handle(loop.name)
        assert loop._lease.renew(loop.name)
        with engine.begin() as conn:
            assert conn.scalar(select(1).where(handle.sql_condition())) == 1
            handle.guard_progress(conn)
        loop._lease.release(loop.name)
        with engine.connect() as conn:
            assert conn.execute(select(t).where(operation)).one() == before
            assert conn.scalar(select(1).where(handle.sql_condition())) is None
    finally:
        loop.close()


def test_mart_leases_store_long_destinations_without_truncation(engine, tracker):
    from sqlalchemy import select

    # Each component fits in dbmerge_marts; the qualified label does not fit in the journal.
    schema = 's' * 200
    prefix = 'a' * 100
    first = MartLoop(engine, tracker, (schema, prefix + 'x'), ['orders'], lambda ctx: None)
    second = MartLoop(engine, tracker, (schema, prefix + 'y'), ['orders'], lambda ctx: None)
    try:
        assert first._lease.acquire(first.name)
        assert second._lease.acquire(second.name)
        assert first._lease.still_mine(first.name)
        assert second._lease.still_mine(second.name)
        t = tracker.table
        with engine.connect() as conn:
            rows = conn.execute(select(t.c.id, t.c.schema, t.c.table_name, t.c.scope).where(
                t.c.row_kind == 'lease', t.c.owner.is_not(None))).all()
        assert len(rows) == 2
        assert rows[0].id != rows[1].id
        assert {(row.schema, row.table_name, row.scope) for row in rows} == {
            (schema, prefix + 'x', 'rebuild'), (schema, prefix + 'y', 'rebuild')}
    finally:
        first.close()
        second.close()


def test_handler_constructor_no_lease(engine, tracker):
    from sqlalchemy import select, true

    seen = []

    class M(MartHandler):
        destination = 'without_lease'
        sources = ['source_without_lease']

        def process_changes(self, ctx):
            assert ctx.lease_handle is None
            seen.append(ctx.full_rebuild)

    handler = M(engine, tracker=tracker, lease_options=None)
    loop = handler.loop()
    try:
        assert not hasattr(handler, 'scope')
        assert not hasattr(loop, 'scope')
        assert loop._lease is None
        assert not loop.run_if_pending()
        if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
            time.sleep(1.1)
        tracker.exec(lambda: 1, destination='source_without_lease', scope='changes')
        if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
            time.sleep(1.1)
        assert loop.run_if_pending()
        assert seen == [False]
        assert not loop.run_if_pending()
        if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
            time.sleep(1.1)  # These tracking clocks/columns have second precision.
        tracker.exec(lambda: 1, destination='source_without_lease', scope='changes')
        assert loop.run_if_pending()
        assert seen == [False, False]
    finally:
        loop.close()


def test_operation_scopes_follow_callbacks_and_restore_on_failure(engine, tracker):
    # Scope propagation is independent of expiry; the callback deliberately
    # sleeps across a coarse-clock tick and must retain its lease under load.
    tracker.heartbeat_ttl = 30.0
    records = []

    class M(MartHandler):
        destination = f'auto_scope_{uuid.uuid4().hex[:8]}'
        sources = ['auto_scope_source']

        def process_changes(self, ctx):
            record, _ = ctx.tracker.exec(lambda: 1, destination='auto_scope_output', scope='ignored')
            records.append(record.scope)

        def rebuild(self, ctx):
            record, _ = ctx.tracker.exec(lambda: 1, destination='auto_scope_output')
            records.append(record.scope)
            self.process_changes(ctx)  # Direct helper call remains part of this rebuild.
            if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
                time.sleep(1.1)
            ctx.tracker.exec(lambda: 1, destination='auto_scope_source')
            yield 'first'
            record, _ = ctx.tracker.exec(lambda: 1, destination='auto_scope_output')
            records.append(record.scope)
            raise RuntimeError('scope failure')

    loop = M(engine, tracker=tracker).loop()
    try:
        request_rebuild(tracker.engine, loop.destination, schema=tracker.schema)
        with pytest.raises(RuntimeError, match='scope failure'):
            loop.run_if_pending()
        assert records == ['rebuild', 'rebuild', 'changes', 'rebuild']
        record, _ = tracker.exec(lambda: 1, destination='outside', scope='custom')
        assert record.scope == 'custom'
        assert tracker._mart_scope.get() is None
    finally:
        loop.close()


def test_rebuild_and_changes_use_separate_leases(engine, tracker):
    names = []

    class M(MartHandler):
        destination = 'operation_leases'
        sources = ['operation_source']

        def process_changes(self, ctx):
            names.append(loop.name)
            assert loop._lease.still_mine(loop.name)

        def rebuild(self, ctx):
            names.append(loop.name)
            if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
                time.sleep(1.1)
            tracker.exec(lambda: 1, destination='operation_source', scope='changes')
            yield 'block'

    handler = M(engine, tracker=tracker)
    loop = handler.loop()
    try:
        request_rebuild(engine, loop.destination, schema=tracker.schema)
        assert loop.run_if_pending()
        # A standalone incremental pass uses a different key than the rebuild.
        if engine.dialect.name in ('sqlite', 'mysql', 'mariadb', 'oracle'):
            time.sleep(1.1)
        tracker.exec(lambda: 1, destination='operation_source', scope='changes')
        assert loop.run_if_pending()
        assert names[0].endswith(':rebuild')
        assert names[1].endswith(':changes')  # Increment between rebuild blocks.
        assert names[-1].endswith(':changes')
        assert names[0] != names[-1]
        assert not loop._lease.still_mine(names[0])
        assert not loop._lease.still_mine(names[-1])
    finally:
        loop.close()


def test_handler_rejects_invalid_lease_configuration(engine, tracker):
    from dbmerge import LeaseOptions
    with pytest.raises(IncorrectParameter, match='managed internally'):
        MartHandler(engine, tracker=tracker, destination='mart', sources=['source'],
                    lease_options=LeaseOptions(scope='custom'))
    with pytest.raises(IncorrectParameter, match='lease_options'):
        MartHandler(engine, tracker=tracker, destination='mart', sources=['source'], lease_options='yes')
    with pytest.raises(TypeError, match='scope'):
        MartHandler(engine, tracker=tracker, destination='mart', sources=['source'], scope=' ')
    lease = Lease(engine, tracker.table, 'invalid_combination')
    try:
        with pytest.raises(IncorrectParameter, match='lease_handle'):
            MartLoop(engine, tracker, 'mart', ['source'], lambda ctx: None,
                     lease_handle=lease, lease_options=None)
    finally:
        lease.close()


def test_busy_merge_does_not_advance_mart_progress(engine, tracker, caplog):
    from dbmerge import LeaseOptions
    from dbmerge.tracking import _lease_name
    source = 'busy_source'
    initial = datetime(2000, 1, 1)
    tracker.mark_watermark('busy_mart', initial)
    tracker.exec(lambda: 1, destination=source)
    lease = tracker._get_lease()
    name = _lease_name(_schema(engine) or '', 'orders', 'changes')
    lease.ensure(name)
    assert lease.acquire(name)
    def process(ctx):
        with _dbmerge(engine, tracker=tracker, lease_options=LeaseOptions(scope='changes'),
                      table_name='orders', key=['id'], data=_rows()) as merge:
            merge.exec()  # Even an ignored return must not publish progress.
    loop = MartLoop(engine, tracker, 'busy_mart', [source], process)
    try:
        with caplog.at_level('INFO', logger='dbmerge'):
            assert not loop.run_if_pending()
        assert any(record.levelname == 'INFO' and record.getMessage().startswith(
            'Mart busy_mart:changes: pass skipped because a required lease is busy') for record in caplog.records)
        assert tracker.watermark('busy_mart').replace(tzinfo=None) == initial
        lease.release(name)
        assert loop.run_if_pending()
        assert tracker.watermark('busy_mart').replace(tzinfo=None) > initial
    finally:
        loop.close()
        lease.release(name)


@pytest.mark.parametrize('explicit_none', [False, True])
def test_mart_borrows_explicit_handle_without_releasing_it(engine, tracker, explicit_none):
    tracker.mark_watermark('borrowed_mart', datetime(2000, 1, 1))
    tracker.exec(lambda: 1, destination='borrowed_source')
    lease = tracker._get_lease()
    lease.ensure('external_pass')
    assert lease.acquire('external_pass')
    handle = lease.handle('external_pass')
    seen = []
    loop = MartLoop(engine, tracker, 'borrowed_mart', ['borrowed_source'],
                    lambda ctx: seen.append(ctx.lease_handle),
                    lease_handle=handle, **({'lease_options': None} if explicit_none else {}))
    try:
        assert loop.run_if_pending()
        assert seen and all(item is handle for item in seen)
    finally:
        loop.close()
    handle.check()
    lease.release('external_pass')


def test_borrowed_mart_handle_loss_keeps_progress_and_successor(engine, tracker):
    from dbmerge import LeaseLost

    initial = datetime(2000, 1, 1)
    tracker.mark_watermark('borrowed_lost_mart', initial)
    tracker.exec(lambda: 1, destination='borrowed_source')
    lease = tracker._get_lease()
    name = 'borrowed_lost_pass'
    lease.ensure(name)
    assert lease.acquire(name)
    handle = lease.handle(name)

    def process(ctx):
        assert ctx.lease_handle is handle
        lease.release(name)
        assert lease.acquire(name)

    loop = MartLoop(engine, tracker, 'borrowed_lost_mart', ['borrowed_source'],
                    process, lease_handle=handle)
    try:
        with pytest.raises(LeaseLost):
            loop.run_if_pending()
        assert tracker.watermark('borrowed_lost_mart').replace(tzinfo=None) == initial
    finally:
        loop.close()
    lease.handle(name).check()  # Closing the borrower must not release the successor.
    lease.release(name)


def test_sources_in_multiple_schemas(engine, tracker):
    from datetime import datetime, timedelta
    from unittest.mock import patch

    loop = MartLoop(engine, tracker, "mart", [(None, "orders"), ("other", "items")],
                    lambda ctx: None)
    now = datetime(2026, 1, 1)
    try:
        with patch.object(tracker, "safe_boundary", side_effect=lambda names, schema: (
                now if schema == "" else now - timedelta(seconds=10))) as boundary:
            assert loop._safe_boundary() == now - timedelta(seconds=10)
            assert {call.kwargs["schema"] for call in boundary.call_args_list} == {"", "other"}
        with patch.object(tracker, "is_changed_since", side_effect=lambda names, since, schema: (
                schema == "other")):
            assert loop._sources_changed(now)
    finally:
        loop.close()


def test_rebuild_state_uses_tracking_engine(engine, tracker, tmp_path):
    from sqlalchemy import create_engine, inspect

    destination_engine = create_engine(f"sqlite:///{tmp_path / 'destination.sqlite'}")
    destination = (None, f"logical_export_{uuid.uuid4().hex[:8]}")
    loop = MartLoop(destination_engine, tracker, destination, ["orders"], lambda ctx: None)
    try:
        request_rebuild(tracker.engine, destination, schema=tracker.schema)
        assert rebuild_requested(tracker.engine, destination, schema=tracker.schema)
        assert loop.run_if_pending()
        assert not rebuild_requested(tracker.engine, destination, schema=tracker.schema)
        assert not inspect(destination_engine).has_table("dbmerge_marts")
    finally:
        loop.close()
        destination_engine.dispose()


def test_stop_requested_before_run_is_not_lost(engine, tracker):
    from unittest.mock import patch

    loop = RecordingHandler(engine, tracker=tracker).loop()
    loop.request_stop()
    with patch.object(loop, "run_if_pending") as run:
        loop.run_forever()
        run.assert_not_called()


def test_handler_uses_caller_tracker(engine, tracker):
    from unittest.mock import patch

    handler = RecordingHandler(engine, tracker=tracker)
    with patch('dbmerge.mart.MergeTracker') as create, \
            patch('dbmerge.mart.MartLoop.run_forever'), patch.object(tracker, 'close') as close:
        handler.run_forever(poll_interval=0.5)
        create.assert_not_called()
        close.assert_not_called()
    assert handler.tracker is tracker
    loop = handler.loop()
    try:
        assert loop._lease.period == tracker.heartbeat_period
        assert loop._lease.ttl == tracker.heartbeat_ttl
    finally:
        loop.close()


def test_shared_tracker_parallel_marts_keep_scopes_and_ownership(engine, tracker):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from datetime import datetime
    from unittest.mock import patch

    barrier = Barrier(2)
    seen = []

    # This checks shared ownership/scope isolation, not lease expiry.

    class M(MartHandler):
        sources = ['shared_source']

        def process_changes(self, ctx):
            barrier.wait(timeout=10)
            record, _ = ctx.tracker.exec(lambda: 1, destination=self.destination)
            seen.append(record.scope)

        def rebuild(self, ctx):
            barrier.wait(timeout=10)
            record, _ = ctx.tracker.exec(lambda: 1, destination=self.destination)
            seen.append(record.scope)
            yield 'all'

    rebuild = M(engine, tracker=tracker, destination=f'parallel_rebuild_{uuid.uuid4().hex[:8]}')
    changes = M(engine, tracker=tracker, destination=f'parallel_changes_{uuid.uuid4().hex[:8]}')
    tracker.mark_watermark(changes.destination[1], datetime(2000, 1, 1))
    tracker.exec(lambda: 1, destination='shared_source')
    with patch.object(tracker, 'close', wraps=tracker.close) as close:
        with ThreadPoolExecutor(max_workers=2) as executor:
            futures = [executor.submit(rebuild.run_once, rebuild=True), executor.submit(changes.run_once)]
            assert all(future.result(timeout=15) for future in futures)
        close.assert_not_called()
    assert sorted(seen) == ['changes', 'rebuild']
    assert tracker._mart_scope.get() is None
    assert tracker.exec(lambda: 1, destination='after_parallel')[0].scope is None


def test_handler_requires_open_tracker(engine, tracker):
    with pytest.raises(TypeError, match='tracker'):
        MartHandler(engine, destination='mart', sources=['orders'])
    for value in (None, object()):
        with pytest.raises(IncorrectParameter, match='tracker='):
            MartHandler(engine, tracker=value, destination='mart', sources=['orders'])
    tracker.close()
    with pytest.raises(IncorrectParameter, match='open tracker'):
        RecordingHandler(engine, tracker=tracker)


def test_handler_run_methods(engine, tracker):
    from unittest.mock import patch

    handler = RecordingHandler(engine, tracker=tracker)
    with patch.object(handler, '_run', return_value=True) as run:
        handler.run_forever(poll_interval=0.5)
        run.assert_called_once_with(0.5, continuous=True)
        run.reset_mock()
        assert handler.run_once(rebuild=True)
        run.assert_called_once_with(continuous=False, rebuild=True)


def test_handler_keeps_tracker_when_loop_creation_fails(engine, tracker):
    from unittest.mock import patch

    handler = RecordingHandler(engine, tracker=tracker)
    with patch.object(handler, 'loop', side_effect=RuntimeError('cannot create loop')), \
            patch.object(tracker, 'close') as close:
        with pytest.raises(RuntimeError, match='cannot create loop'):
            handler.run_once()
        close.assert_not_called()


@pytest.mark.parametrize('separate_tracking', [False, True])
def test_handler_run_once_rebuild_without_source_changes(engine, tracker, separate_tracking, tmp_path):
    from sqlalchemy import create_engine

    seen = []

    class RebuildMart(MartHandler):
        destination = f"manual_{uuid.uuid4().hex[:8]}"
        sources = ['unchanged_source']

        def rebuild(self, ctx):
            assert ctx.full_rebuild
            assert ctx.engine is engine
            assert ctx.rebuild_periods is None
            assert not rebuild_requested(ctx.tracker.engine, ctx.destination, schema=ctx.tracker.schema)
            seen.append('first')
            yield 'first'
            seen.append('second')
            yield 'second'

    tracking_engine = create_engine(f"sqlite:///{tmp_path / 'rebuild.sqlite'}") if separate_tracking else engine
    tracking_schema = None if separate_tracking else tracker.schema
    tracking = MergeTracker(tracking_engine, schema=tracking_schema)
    try:
        mart = RebuildMart(engine, tracker=tracking, lease_options=None)
        assert mart.run_once(rebuild=True)
        assert seen == ['first', 'second']
        assert not rebuild_requested(tracking_engine, mart.destination, schema=tracking_schema)
        assert tracking.watermark(mart.destination[1]) is not None
        assert not mart.run_once()
    finally:
        tracking.close()
        if separate_tracking:
            tracking_engine.dispose()


def test_handler_rebuild_periods_retry_is_local_and_restarts_from_first_block(engine, tracker, caplog):
    from datetime import date

    periods = ((date(2026, 2, 1), date(2026, 2, 3)), (date(2026, 1, 1), date(2026, 1, 2)))
    seen = []

    class PeriodMart(MartHandler):
        destination = 'period_mart'
        sources = ['period_source']

        def rebuild_blocks(self, ctx):
            raise AssertionError('explicit periods must bypass the default plan')

        def rebuild(self, ctx):
            assert ctx.full_rebuild and ctx.rebuild_periods == periods
            assert not rebuild_requested(ctx.tracker.engine, ctx.destination, schema=ctx.tracker.schema)
            for label, begin, end in self.iter_rebuild_blocks(ctx):
                seen.append((label, begin, end))
                yield label
                if len(seen) == 1:
                    raise RuntimeError('interrupted')

    mart = PeriodMart(engine, tracker=tracker)
    with caplog.at_level('INFO', logger='dbmerge'), pytest.raises(RuntimeError, match='interrupted'):
        mart.run_once(rebuild_periods=iter(periods))
    assert not rebuild_requested(engine, mart.destination, schema=tracker.schema)
    assert tracker.watermark('period_mart') is None
    with caplog.at_level('INFO', logger='dbmerge'):
        assert mart.run_once(rebuild_periods=periods)
    labels = ['[2026-02-01, 2026-02-03)', '[2026-01-01, 2026-01-02)']
    assert seen == [(label, begin, end)
                    for label, (begin, end) in zip(labels[:1] + labels, (periods[0], *periods))]
    prefix = 'Mart period_mart: Rebuild block started '
    assert [message for message in caplog.messages if message.startswith(prefix)] == [
        prefix + label for label in labels[:1] + labels]
    assert tracker.watermark('period_mart') is None
    assert not rebuild_requested(engine, 'period_mart', schema=tracker.schema)


def test_handler_rebuild_periods_validate_before_running(engine, tracker):
    from datetime import date, datetime, timezone

    handler = RecordingHandler(engine, tracker=tracker)
    begin, end = date(2026, 1, 1), date(2026, 1, 2)
    for periods in ([], [(end, begin)], [(begin, begin)], [(begin,)],
                    [(begin, datetime(2026, 1, 2))],
                    [(datetime(2026, 1, 1), datetime(2026, 1, 2, tzinfo=timezone.utc))]):
        with pytest.raises(IncorrectParameter, match='rebuild_periods'):
            handler.run_once(rebuild_periods=periods)
    assert not rebuild_requested(engine, handler.destination, schema=tracker.schema)


def test_local_full_rebuild_preserves_queued_periods(engine, tracker):
    from datetime import date
    from dbmerge.mart import _request_rebuild

    periods = ((date(2026, 1, 1), date(2026, 2, 1)),)
    periods = ((date(2026, 1, 1), date(2026, 2, 1)),)
    seen = []

    class PeriodMart(MartHandler):
        destination = 'queued_rebuild'
        sources = ['source']

        def rebuild(self, ctx):
            seen.append(ctx.rebuild_periods)
            yield 'block'

    mart = PeriodMart(engine, tracker=tracker)
    # Older versions could leave a selective request in the shared queue.
    _request_rebuild(engine, mart.destination, tracker.schema, '[["2026-01-01", "2026-02-01"]]')
    loop = mart.loop()
    try:
        before = loop._read_rebuild_state()
        assert mart.run_once(rebuild=True)
        after = loop._read_rebuild_state()
        assert after[:3] == before[:3]
        assert after.watermark is not None
        assert loop.run_if_pending()
        assert loop._read_rebuild_state().watermark == after.watermark
    finally:
        loop.close()
    assert not rebuild_requested(engine, mart.destination, schema=tracker.schema)
    assert seen == [None, periods]


@pytest.mark.parametrize('selective', [False, True])
@pytest.mark.parametrize('queued', [False, True])
def test_handler_local_rebuild_busy_lease_does_not_change_queue(engine, tracker, caplog, selective, queued):
    from datetime import date

    seen = []

    class RebuildMart(RecordingHandler):
        def rebuild(self, ctx):
            seen.append(ctx.rebuild_periods)
            yield 'block'

    handler = RebuildMart(engine, tracker=tracker)
    loop = handler.loop()
    name = loop._lease_prefix + ':rebuild'
    try:
        if queued:
            request_rebuild(engine, handler.destination, schema=tracker.schema)
        before = loop._read_rebuild_state()
        assert loop._lease.acquire(name)
        with caplog.at_level('INFO', logger='dbmerge'):
            args = {'rebuild_periods': [(date(2026, 1, 1), date(2026, 2, 1))]} if selective else {'rebuild': True}
            assert RebuildMart(engine, tracker=tracker).run_once(**args) is False
        assert any(record.levelname == 'INFO' and record.getMessage() ==
                   f'Mart {name}: skipped because the lease is busy' for record in caplog.records)
        assert loop._read_rebuild_state() == before
        assert not seen
        loop._lease.release(name)
        assert loop.run_if_pending() is queued
        assert seen == ([None] if queued else [])
    finally:
        loop._lease.release(name)
        loop.close()


def test_busy_setup_lease_is_logged(engine, tracker, caplog):
    tracker.mark_watermark('busy_setup_mart', datetime(2000, 1, 1))
    tracker.exec(lambda: 1, destination='busy_setup_source')

    def unexpected(ctx):
        pytest.fail('A busy setup lease must prevent callbacks')

    holder = MartLoop(engine, tracker, 'busy_setup_mart', ['busy_setup_source'], unexpected)
    contender = MartLoop(engine, tracker, 'busy_setup_mart', ['busy_setup_source'], unexpected, setup=unexpected)
    name = holder._lease_prefix + ':setup'
    try:
        holder._lease.ensure(name)
        assert holder._lease.acquire(name)
        with caplog.at_level('INFO', logger='dbmerge'):
            assert not contender.run_if_pending()
        assert any(record.levelname == 'INFO' and record.getMessage() ==
                   f'Mart {name}: skipped because the lease is busy' for record in caplog.records)
    finally:
        contender.close()
        holder.close()


def test_busy_lease_wait_is_logged_once(engine, tracker, caplog, monkeypatch):
    from unittest.mock import Mock
    from dbmerge import LeaseOptions

    loop = MartLoop(engine, tracker, 'waiting_mart', ['orders'], lambda ctx: None,
                    lease_options=LeaseOptions(wait_lease=True))
    try:
        monkeypatch.setattr(loop._lease, 'acquire', Mock(side_effect=[False, False, True]))
        wait = Mock(return_value=False)
        monkeypatch.setattr(loop._stop_signal, 'wait', wait)
        with caplog.at_level('INFO', logger='dbmerge'):
            assert loop._acquire_pass_lease(loop.name)
        assert wait.call_count == 2
        assert sum(record.levelname == 'INFO' and record.getMessage() ==
                   f'Mart {loop.name}: waiting for the busy lease' for record in caplog.records) == 1
    finally:
        loop.close()


@pytest.mark.parametrize("example", ["product_daily_sales", "product_daily_sales_clickhouse", "rebuild_mart"])
def test_example_entry_point_one_pass(example, tmp_path, monkeypatch):
    import runpy
    from pathlib import Path
    from unittest.mock import patch

    from sqlalchemy import create_engine

    path = Path(__file__).resolve().parents[1] / "examples" / f"{example}.py"
    monkeypatch.syspath_prepend(str(path.parent))
    destination_engine = create_engine(f"sqlite:///{tmp_path / 'destination.sqlite'}")
    example_engines = [destination_engine]
    if example.endswith("clickhouse"):
        example_engines.append(create_engine(f"sqlite:///{tmp_path / 'tracking.sqlite'}"))
    try:
        run_method = '_run_once' if example == 'rebuild_mart' else 'run_if_pending'
        with patch("sqlalchemy.create_engine", side_effect=example_engines) as create, \
                patch.object(MartLoop, run_method, autospec=True, return_value=False) as run:
            runpy.run_path(str(path), run_name="__main__")
            assert create.call_count == len(example_engines)
            run.assert_called_once()
            assert run.call_args.args[0].engine is destination_engine
            if example == 'rebuild_mart':
                assert run.call_args.kwargs == {'rebuild': True, 'rebuild_periods': None}
                assert not rebuild_requested(destination_engine, ('target', 'product_daily_sales'))
    finally:
        for engine in example_engines:
            engine.dispose()


@pytest.mark.parametrize("outcome", [False, True, RuntimeError("debug failure")])
def test_handler_single_pass_cleanup(engine, tracker, outcome):
    from unittest.mock import patch
    from dbmerge import mart as mart_module

    handler = RecordingHandler(engine, tracker=tracker)
    loop = handler.loop()
    with patch("dbmerge.mart.MergeTracker", return_value=tracker), \
            patch.object(handler, "loop", return_value=loop), \
            patch.object(loop, "run_if_pending", side_effect=(
                outcome if isinstance(outcome, Exception) else None), return_value=outcome) as run, \
            patch.object(loop, "run_forever") as forever, \
            patch.object(loop, "close", wraps=loop.close) as close_loop, \
            patch.object(tracker, "close", wraps=tracker.close) as close_tracker:
        if isinstance(outcome, Exception):
            with pytest.raises(RuntimeError, match="debug failure"):
                handler.run_once()
        else:
            assert handler.run_once() is outcome
        run.assert_called_once()
        forever.assert_not_called()
        close_loop.assert_called_once()
        close_tracker.assert_not_called()
        assert loop not in mart_module._running_loops
        assert not loop._lease.still_mine(loop.name)


def test_handler_min_interval_throttles(engine, tracker):
    h = RecordingHandler(engine, tracker=tracker)
    h.min_interval = 10.0
    tracker.mark_watermark('mart', datetime(2000, 1, 1), schema=_schema(engine))
    mart = h.loop()

    with _dbmerge(engine, table_name="orders", data=_rows(), key=["id"]) as merge:
        tracker.exec_merge(merge)
    time.sleep(1.1)
    assert mart.run_if_pending() is True

    # A new change arrives, but min_interval has not elapsed → throttled.
    time.sleep(1.1)
    with _dbmerge(engine, table_name="orders", data=_rows("changed"), key=["id"]) as merge:
        tracker.exec_merge(merge)
    assert mart.run_if_pending() is False
    assert h.process_changes_calls == 1
    mart.close()



def test_process_changes_api_has_no_handle_alias(engine, tracker):
    from inspect import signature

    assert "process_changes" in signature(MartLoop).parameters
    assert "handle" not in signature(MartLoop).parameters
    assert not hasattr(MartHandler, "handle")
    tracker.mark_watermark('renamed', datetime(2000, 1, 1))
    calls = []
    loop = MartLoop(engine, tracker, destination="renamed", sources=["source"],
                    process_changes=calls.append)
    try:
        tracker.exec(lambda: 1, destination="source")
        assert loop.run_if_pending()
        assert not calls[-1].full_rebuild
    finally:
        loop.close()


def test_handler_and_request_stop(engine, tracker):
    class M(MartHandler):
        destination = "mart"
        sources = ["orders"]

        def process_changes(self, ctx):
            with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                         data=[{"id": 1}], key=["id"]) as merge:
                ctx.tracker.exec_merge(merge)

    thread = threading.Thread(target=M(engine, tracker=tracker).run_forever,
                              kwargs={"poll_interval": 0.05}, daemon=True)
    thread.start()
    time.sleep(0.2)          # let the handler register its loop before stopping it
    request_stop()
    thread.join(timeout=5)
    assert not thread.is_alive()


def test_rebuild_blocks_restart_from_first_block(engine, tracker):
    seen = []

    class M(MartHandler):
        destination = "mart"
        sources = ["orders"]
        crash = True

        def process_changes(self, ctx):
            seen.append("process_changes")
            with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                         data=[{"id": 1}], key=["id"]) as merge:
                ctx.tracker.exec_merge(merge)

        def rebuild(self, ctx):
            seen.append("b1")
            with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                         data=[{"id": 1}], key=["id"]) as merge:
                merge.exec()
            yield "b1"
            if self.crash:
                self.crash = False
                raise RuntimeError("simulated crash")
            seen.append("b2")
            with _dbmerge(ctx.engine, table_name=ctx.destination[1],
                         data=[{"id": 2}], key=["id"]) as merge:
                merge.exec()
            yield "b2"

    with _dbmerge(engine, table_name="orders", data=_rows(), key=["id"]) as merge:
        tracker.exec_merge(merge)

    mart = M(engine, tracker=tracker, destination=(_schema(engine), "mart"),
             sources=[(_schema(engine), "orders")]).loop(poll_interval=0.05)
    request_rebuild(engine, mart.destination, schema=tracker.schema)
    with pytest.raises(RuntimeError):
        mart.run_if_pending()

    assert tracker.watermark("mart", schema=_schema(engine) or "") is None

    assert mart.run_if_pending() is True
    assert seen == ["b1", "b1", "b2"]

    # A finished rebuild leaves nothing pending.
    assert mart.run_if_pending() is False
    mart.close()
