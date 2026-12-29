import pandas as pd
import polars as pl
import numpy as np
from contextlib import nullcontext
from datetime import date, datetime, timezone, timedelta
import time
import os
import sys
import importlib.util
import re
import uuid
import decimal
import pytest
import logging

from sqlalchemy import create_engine, text, select, schema, func, exists, and_, or_, cast, type_coerce, case, inspect, event
from sqlalchemy import Table, MetaData, Column, String, Date, DateTime, Integer, Numeric, Double, JSON, Uuid, StaticPool, Computed
from sqlalchemy import types
from sqlalchemy.engine import make_url
from sqlalchemy.exc import NoSuchModuleError, DBAPIError

from sample_data_in_sqlite import get_data, get_modified_data
import urllib
from dbmerge import DBMerge, MergeChanges, dbmerge, drop_table_if_exists, format_ms
from dbmerge.duckdb import read_table as read_duckdb_table
# Through the module: the constants live only there (the exceptions are in the package root as well).
from dbmerge.dbmerge import (IncorrectParameter, IncorrectDataError, NoKeyError,
                            MAX_TEMP_TABLE_NAME_LEN, TEMP_TABLE_TIMESTAMP_FORMAT)
from dbmerge import cockroach as cockroach_retry
from db_hooks import dialect_hook

logging.basicConfig(level=logging.DEBUG, format="%(levelname)s - %(message)s")

logger = logging.getLogger()
logger.setLevel(level=logging.DEBUG)

from conftest import engines, all_engine_urls, make_engine, _made_engines


def _to_polars(frame):
    # pl.from_pandas needs pyarrow for columns of Python objects (strings, dates). Without it the frame is
    # built from plain lists, NaN - the missing value of pandas - turned into null, as from_pandas does.
    if importlib.util.find_spec('pyarrow') is not None:
        return pl.from_pandas(frame)
    return pl.DataFrame({c: [None if isinstance(v, float) and v != v else v for v in frame[c].tolist()]
                         for c in frame.columns})


def test_cockroach_retry_recognizes_only_serialization_failures():
    class PgError(Exception):
        sqlstate = '40001'

    class OtherPgError(Exception):
        sqlstate = '23505'

    assert cockroach_retry._is_retryable(DBAPIError.instance('statement', {}, PgError(), Exception))
    assert not cockroach_retry._is_retryable(DBAPIError.instance('statement', {}, OtherPgError(), Exception))


@pytest.fixture
def retry_delays(monkeypatch):
    delays = []
    monkeypatch.setattr('dbmerge._retry.sleep', delays.append)
    return delays


@pytest.mark.parametrize('factor', [0.8, 1.2])
def test_retry_backoff_bounds(monkeypatch, retry_delays, factor):
    from types import SimpleNamespace
    from dbmerge import _retry

    merge = SimpleNamespace(table_full_name='target.t', _retry_phase='UPDATE', retry_count=7)
    monkeypatch.setattr(_retry, 'uniform', lambda low, high: low if factor < 1 else high)
    for attempt in range(7):
        assert _retry.wait_for_retry(merge, 'ClickHouse', attempt, 'TimeoutError', 5, 60)
    assert retry_delays == pytest.approx([factor * s for s in (5, 10, 20, 40, 60, 60, 60)])


def test_cockroach_retry_retries_whole_merge_and_resets_statistics(monkeypatch, retry_delays, caplog):
    class PgError(Exception):
        sqlstate = '40001'

    class FakeConnection:
        closed = False

        def commit(self):
            pass

        def rollback(self):
            pass

        def close(self):
            self.closed = True

    class FakeEngine:
        def connect(self):
            return FakeConnection()

    class FakeMerge:
        table_full_name = 'target.t'
        _retry_phase = 'COMMIT'
        _reset_statistics = DBMerge._reset_statistics
        engine = FakeEngine()
        conn = FakeConnection()
        source_table = None
        temp_table = Table('staging', MetaData())
        total_row_count = inserted_row_count = updated_row_count = deleted_row_count = 9
        total_time = temp_insert_time = insert_time = update_time = delete_time = 9

        def _close_connection(self):
            pass

        def _drop_temp_table(self):
            self.temp_table = None

    merge = FakeMerge()
    merge._changes = MergeChanges(inserted=[{'id': 1}], updated=[{'id': 2}], deleted=[{'id': 3}])
    staging = merge.temp_table
    created = []
    monkeypatch.setattr(staging, 'create', lambda conn, checkfirst: created.append(conn))
    merge.retry_count = 1
    calls = []

    def run_steps():
        calls.append(True)
        if len(calls) == 1:
            raise DBAPIError.instance('statement', {}, PgError(), Exception)
        assert merge._changes == MergeChanges()
        return 'complete'

    assert cockroach_retry.execute_merge(merge, run_steps) == 'complete'
    assert len(calls) == 2
    assert created == [merge.conn]
    assert merge.temp_table is staging
    assert merge.total_row_count == 9
    assert merge.inserted_row_count == merge.updated_row_count == merge.deleted_row_count == 0

    def always_conflicts():
        calls.append(True)
        raise DBAPIError.instance('statement', {}, PgError(), Exception)

    calls.clear()
    caplog.clear()
    with pytest.raises(DBAPIError):
        cockroach_retry.execute_merge(merge, always_conflicts)
    assert len(calls) == 2
    assert len(retry_delays) == 2 and all(0.04 <= s <= 0.06 for s in retry_delays)
    assert [r.levelname for r in caplog.records] == ['WARNING', 'ERROR']
    assert all('target.t' in msg and 'PgError (SQLSTATE 40001) during COMMIT' in msg for msg in caplog.messages)


@pytest.mark.parametrize('engine_name', [name for name in engines if name.startswith('cockroachdb')])
def test_cockroach_retry_reloads_input_before_marking_missing_rows(engine_name, monkeypatch):
    class PgError(Exception):
        sqlstate = '40001'

    engine = make_engine(engine_name)
    name = 'retry_mark_input'
    drop_table_if_exists(engine, name, schema='target')
    try:
        rows = [{'id': 1, 'qty': 10}, {'id': 2, 'qty': 20}]
        with dbmerge(engine=engine, table_name=name, schema='target', data=rows,
                     key=['id'], delete_mark_field='deleted') as merge:
            merge.exec()
        with dbmerge(engine=engine, table_name=name, schema='target', data=pl.DataFrame({'id': [1], 'qty': [11]}),
                     delete_mode='mark', delete_mark_field='deleted') as merge:
            update = merge._update_not_matching_data
            attempts = []

            def update_with_retry():
                attempts.append(merge.total_row_count)
                if len(attempts) == 1:
                    raise DBAPIError.instance('UPDATE', {}, PgError(), Exception)
                return update()

            monkeypatch.setattr(merge, '_update_not_matching_data', update_with_retry)
            assert merge._retry_count == 5
            result = merge.exec(retry_count=1, update_condition=merge.temp_table.c.qty > merge.table.c.qty)
            table = merge.table
        assert attempts == [1, 1]
        assert (result.total_row_count, result.updated_row_count, result.deleted_row_count) == (1, 1, 1)
        with engine.connect() as conn:
            assert conn.execute(select(table.c.id, table.c.qty, table.c.deleted).order_by(table.c.id)).all() == [
                (1, 11, False), (2, 20, True)]
    finally:
        drop_table_if_exists(engine, name, schema='target')







key = ['Shop','Product','Date']
data_types = {'Shop':String(100),'Product':String(100)}


@pytest.mark.parametrize('engine_name', [name for name in engines if name == 'clickhouse'])
def test_clickhouse_retry_reloads_staging(engine_name, monkeypatch, retry_delays, caplog):
    from clickhouse_connect.driver.exceptions import OperationalError
    from urllib3.exceptions import ProtocolError

    engine = make_engine(engine_name)
    options = dict(engine=engine, table_name='retry_input', schema='target', key=['id'])
    drop_table_if_exists(engine, 'retry_input', schema='target')
    try:
        with DBMerge(**options, data=[dict(id=1, qty=1)]) as seed:
            seed.exec()
        with DBMerge(**options, data=[dict(id=1, qty=2), dict(id=2, qty=3)]) as merge:
            load = merge._insert_data_to_temp
            attempts = []

            def interrupted():
                load()
                attempts.append(True)
                if len(attempts) == 1:
                    raise OperationalError('lost response') from ProtocolError('connection reset')

            monkeypatch.setattr(merge, '_insert_data_to_temp', interrupted)
            result = merge.exec(update_condition=merge.temp_table.c.qty > merge.table.c.qty)
            assert merge.retry_count == 3 and len(attempts) == 2
            assert any('retry 1/3' in msg and 'ProtocolError during STAGING' in msg for msg in caplog.messages)
            assert (result.updated_row_count, result.inserted_row_count) == (1, 1)
    finally:
        drop_table_if_exists(engine, 'retry_input', schema='target')


@pytest.mark.parametrize('engine_name', [name for name in engines if name == 'clickhouse'])
@pytest.mark.parametrize('phase, force', [('update', False), ('insert', False), ('delete', False),
                                          ('mark', False), ('insert', True)])
def test_clickhouse_retry_after_target_write(engine_name, monkeypatch, tmp_path, phase, force, retry_delays, caplog):
    from dbmerge import MergeTracker

    engine = make_engine(engine_name)
    name = 'retry_' + uuid.uuid4().hex[:10]
    options = dict(engine=engine, table_name=name, schema='target', key=['id'], merged_on_field='stamp')
    mode = phase if phase in ('delete', 'mark') else 'no'
    if mode == 'mark':
        options['delete_mark_field'] = 'deleted'
    method = {'update': '_update_not_matching_data', 'insert': '_insert_missing_data',
              'delete': '_delete_rows', 'mark': '_mark_rows_missing_in_source'}[phase]
    journal = create_engine(f'sqlite:///{tmp_path}/journal.db')
    try:
        seed_rows = [dict(id=1, qty=1)]
        if mode != 'no':
            seed_rows.append(dict(id=3, qty=3))
        with DBMerge(**options, data=seed_rows) as seed:
            seed.exec()
        with MergeTracker(journal) as tracker, DBMerge(
                **options, data=[dict(id=1, qty=4), dict(id=2, qty=2)], retry_count=1,
                tracker=tracker, delete_mode=mode, force_update=force) as merge:
            write = getattr(merge, method)
            load = merge._insert_data_to_temp
            loads = []
            writes = []

            def reload():
                loads.append(True)
                load()

            def lost_ack():
                write()
                writes.append((merge.updated_row_count, merge.inserted_row_count, merge.deleted_row_count))
                if len(writes) == 1:
                    raise TimeoutError('target response lost')

            monkeypatch.setattr(merge, '_insert_data_to_temp', reload)
            monkeypatch.setattr(merge, method, lost_ack)
            result = merge.exec()
            assert len(loads) == len(writes) == 2
            assert len(retry_delays) == 1 and 4 <= retry_delays[0] <= 6
            assert any(f'"target.{name}" after TimeoutError during {phase.upper()};' in msg for msg in caplog.messages)
            assert not any(r.levelname == 'ERROR' for r in caplog.records)
            assert writes[0] == (1, int(phase != 'update'), int(mode != 'no'))
            assert (result.updated_row_count, result.inserted_row_count, result.deleted_row_count) == (
                2 if force else 0, int(phase == 'update'), 0)
            assert merge.tracking_record.changed
            table = merge.table
        stmt = select(table.c.id, table.c.qty).order_by(table.c.id)
        if mode == 'mark':
            stmt = stmt.where(table.c.deleted == False)
        with engine.connect() as conn:
            assert conn.execute(_final_on_clickhouse(engine, stmt, table)).all() == [(1, 4), (2, 2)]
    finally:
        journal.dispose()
        drop_table_if_exists(engine, name, schema='target')


@pytest.mark.parametrize('engine_name', [name for name in engines if name == 'clickhouse'])
@pytest.mark.parametrize('override, error, expected', [
    (0, TimeoutError, 1), (None, ConnectionResetError, 2), (2, TimeoutError, 3), (2, ValueError, 1),
])
def test_clickhouse_retry_budget(engine_name, monkeypatch, override, error, expected, retry_delays, caplog):
    engine = make_engine(engine_name)
    name = 'retry_' + uuid.uuid4().hex[:10]
    try:
        with DBMerge(engine, name, [dict(id=1)], key=['id'], schema='target', retry_count=1) as merge:
            attempts = []

            def fail():
                attempts.append(True)
                raise error('staging failed')

            monkeypatch.setattr(merge, '_insert_data_to_temp', fail)
            with pytest.raises(error, match='staging failed'):
                merge.exec(retry_count=override)
            assert len(attempts) == expected
            assert len(retry_delays) == expected - 1
            logs = [r for r in caplog.records if r.getMessage().startswith('ClickHouse merge ')]
            levels = ['WARNING'] * (expected - 1) + ['ERROR'] if expected > 1 else []
            assert [r.levelname for r in logs] == levels
            assert all(f'{error.__name__} during STAGING' in r.getMessage() for r in logs)
            assert all('staging failed' not in r.getMessage() for r in logs)
    finally:
        drop_table_if_exists(engine, name, schema='target')


@pytest.mark.parametrize('value', [-1, True, False, '2', 1.5, 1])
def test_retry_count_validation(value):
    engine = create_engine('sqlite://')
    options = dict(engine=engine, table_name='facts', key=['id'], data=[dict(id=1)])
    try:
        # SQLite rejects positive counts too: no supported retry policy.
        with pytest.raises(IncorrectParameter, match='retry_count'):
            DBMerge(**options, retry_count=value)
        with DBMerge(**options, retry_count=0) as merge:
            with pytest.raises(IncorrectParameter, match='retry_count'):
                merge.exec(retry_count=value)
    finally:
        engine.dispose()


@pytest.mark.parametrize('defaults, overrides, expected', [
    ({}, {}, 1), ({'commit_all_steps': True}, {}, 2),
    ({'commit_all_steps': True}, {'commit_all_steps': False}, 1),
    ({}, {'commit_all_steps': True}, 2),
])
def test_commit_default_rolls_back_update_on_later_failure(monkeypatch, defaults, overrides, expected):
    engine = create_engine('sqlite://')
    try:
        with DBMerge(engine, 'facts', [dict(id=1, qty=1)], key=['id']) as seed:
            seed.exec()
        with DBMerge(engine, 'facts', [dict(id=1, qty=2)], key=['id'], **defaults) as merge:
            def fail_insert():
                assert merge.updated_row_count == 1
                raise RuntimeError('insert failed')

            monkeypatch.setattr(merge, '_insert_missing_data', fail_insert)
            with pytest.raises(RuntimeError, match='insert failed'):
                merge.exec(**overrides)
        with engine.connect() as conn:
            assert conn.scalar(select(seed.table.c.qty)) == expected
    finally:
        engine.dispose()


def _reflect_facts(engine, table_name='Facts'):
    # sqlite does not support schemas - dbmerge stores the table without one there.
    schema = None if engine.dialect.name=='sqlite' else 'target'
    if engine.dialect.name == 'duckdb':
        # SQLAlchemy can not reflect a DuckDB table correctly, so it is read the way dbmerge reads it.
        with engine.connect() as conn:
            return read_duckdb_table(conn, MetaData(), table_name, schema)
    return Table(table_name, MetaData(), autoload_with=engine, schema=schema)


def _final_on_clickhouse(engine, stmt, tbl):
    # ReplacingMergeTree keeps the replaced versions of a row until its parts are merged, so on
    # ClickHouse the rows are read as they are now: FINAL.
    if engine.dialect.name == 'clickhousedb':
        from clickhouse_connect.cc_sqlalchemy.sql import final
        return final(stmt, tbl)
    return stmt



def _coordinate_rows(merge):
    stmt = _final_on_clickhouse(merge.engine, select(merge.table), merge.table)
    with merge.engine.connect() as conn:
        return [tuple(row) for row in conn.execute(stmt)]


def _drop_coordinate_table(engine, name, schema=None):
    # No reflection is needed to drop a point column. Check separately so
    # CockroachDB executes DROP in a transaction of its own.
    if inspect(engine).has_table(name, schema):
        Table(name, MetaData(), schema=schema).drop(engine, checkfirst=False)


@pytest.mark.parametrize('engine_name', list(engines))
@pytest.mark.parametrize('borrowed', [False, True], ids=['con-engine', 'con-idle-connection'])
def test_con_managed_transaction_smoke(engine_name, borrowed, monkeypatch):
    engine = make_engine(engine_name)
    name = 'con_' + uuid.uuid4().hex[:12]
    target_schema = None if engine.dialect.name == 'sqlite' else 'target'
    try:
        if borrowed and engine.dialect.name == 'mssql' and engine.dialect.driver == 'mssqlpython':
            from dbmerge import _bulk_load

            def unexpected_bulk_copy(*args, **kwargs):
                pytest.fail('A borrowed connection must not use bulk copy on another session')

            monkeypatch.setattr(_bulk_load, '_mssql_python_bulkcopy', unexpected_bulk_copy)

        with (engine.connect() if borrowed else nullcontext(engine)) as con:
            if borrowed:
                assert not con.in_transaction()
            with DBMerge(con=con, table_name=name, schema=target_schema,
                         key=['id'], data=[{'id': 1, 'qty': 10}]) as merge:
                if borrowed:
                    assert merge.conn is con
                assert merge.exec().inserted_row_count == 1
            if borrowed:
                assert not con.closed and not con.in_transaction()
            else:
                assert merge.conn.closed

        table = merge.table
        stmt = _final_on_clickhouse(engine, select(table.c.id, table.c.qty), table)
        with engine.connect() as conn:
            assert conn.execute(stmt).all() == [(1, 10)]
    finally:
        _drop_coordinate_table(engine, name, target_schema)


_EXTERNAL_CON_DIALECTS = ('postgresql', 'sqlite')


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() not in _EXTERNAL_CON_DIALECTS])
def test_con_rejects_external_transaction_on_other_dialects_before_sql(engine_name):
    engine = make_engine(engine_name)
    statements = []

    @event.listens_for(engine, 'before_cursor_execute')
    def record_sql(connection, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    with engine.begin() as conn:
        transaction = conn.get_transaction()
        statements.clear()
        with pytest.raises(IncorrectParameter, match='only on PostgreSQL and SQLite'):
            DBMerge(con=conn, table_name='unused', key=['id'], data=[{'id': 1}])
        assert statements == []
        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.get_nested_transaction() is None


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() in _EXTERNAL_CON_DIALECTS])
def test_con_external_transaction_rejects_target_ddl(engine_name):
    engine = make_engine(engine_name)
    target = 'con_' + uuid.uuid4().hex[:12]
    missing = target + '_missing'
    ddl = []

    @event.listens_for(engine, 'before_cursor_execute')
    def record_ddl(connection, cursor, statement, parameters, context, executemany):
        if re.match(r'^\s*(CREATE|ALTER|DROP|TRUNCATE|RENAME)\b', statement, re.I):
            ddl.append(statement.strip())

    with engine.connect() as conn:
        transaction = conn.begin()
        if engine.dialect.name == 'sqlite' and not conn.connection.dbapi_connection.in_transaction:
            conn.exec_driver_sql('BEGIN')
        conn.exec_driver_sql(f'CREATE TEMPORARY TABLE {target} (id INTEGER PRIMARY KEY)')
        conn.exec_driver_sql(f'INSERT INTO {target} VALUES (1)')
        assert len(ddl) == 1  # The recorder sees DDL on the borrowed connection.
        ddl.clear()

        cases = [
            (dict(table_name=missing, can_create_table=True), [{'id': 2}], 'existing target table'),
            (dict(table_name=target, can_create_columns=True), [{'id': 2, 'extra': 42}], 'add target columns'),
        ]
        if engine.dialect.name == 'postgresql':
            cases.append((dict(table_name=target, schema=missing, can_create_schemas=True),
                          [{'id': 2}], 'must exist in an external transaction'))

        for kwargs, data, message in cases:
            with pytest.raises(IncorrectParameter, match=message):
                DBMerge(con=conn, key=['id'], data=data, **kwargs)
            assert ddl == [], 'Target DDL must be rejected before issuing any DDL, even if it would roll back'
            assert conn.get_transaction() is transaction and transaction.is_active
            assert conn.get_nested_transaction() is None
            assert conn.exec_driver_sql(f'SELECT id FROM {target}').scalars().all() == [1]

        # Ignored input columns do not require target DDL. Only staging may be created and dropped.
        with DBMerge(con=conn, table_name=target, data=[{'id': 2, 'extra': 42}],
                     can_create_columns=False) as merge:
            stage = merge.temp_table.name
            assert merge.exec(bulk_load=False).inserted_row_count == 1
        assert len(ddl) == 2
        assert re.match(r'^CREATE TEMPORARY TABLE\b', ddl[0], re.I) and stage in ddl[0]
        assert re.match(r'^DROP TABLE\b', ddl[1], re.I) and stage in ddl[1]

        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.get_nested_transaction() is None
        assert not inspect(conn).has_table(stage)
        assert [c['name'] for c in inspect(conn).get_columns(target)] == ['id']
        assert conn.exec_driver_sql(f'SELECT id FROM {target} ORDER BY id').scalars().all() == [1, 2]
        transaction.rollback()
        assert not inspect(conn).has_table(target)


@pytest.mark.parametrize('engine_name', list(engines))
def test_portable_coordinates(engine_name):
    engine = make_engine(engine_name)
    name = 'geo_' + uuid.uuid4().hex[:10]
    target_schema = None if engine.dialect.name == 'sqlite' else 'target'
    coordinate_types = {'longitude': Numeric(11, 8), 'latitude': Numeric(11, 8)}
    lon, lat = decimal.Decimal('-122.41940001'), decimal.Decimal('37.77490001')
    moved = lon + decimal.Decimal('0.00000001')
    try:
        for x, y, inserted, updated in [(lon, lat, 1, 0), (moved, lat, 0, 1),
                                         (moved, lat, 0, 0), (None, None, 0, 1)]:
            with dbmerge(engine, name, schema=target_schema, key=['id'], data_types=coordinate_types,
                         data=[{'id': 1, 'longitude': x, 'latitude': y}]) as merge:
                result = merge.exec()
            assert (result.inserted_row_count, result.updated_row_count) == (inserted, updated)
            assert _coordinate_rows(merge) == [(1, x, y)]
    finally:
        _drop_coordinate_table(engine, name, target_schema)


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if dialect_hook(make_url(url).get_backend_name(), 'native_point_type')])
@pytest.mark.parametrize('bulk_load', [False, True])
def test_native_point_coordinates(engine_name, bulk_load):
    engine = make_engine(engine_name)
    dialect = engine.dialect.name
    point_type, nullable = dialect_hook(dialect, 'native_point_type')()
    normalize = dialect_hook(dialect, 'normalize_point') or (lambda value: value)
    source_query = dialect_hook(dialect, 'point_source_query')
    name = 'geo_' + uuid.uuid4().hex[:10]
    clone = name + '_copy'
    original = (-122.4194, 37.7749)
    moved = (original[0] + 1e-8, original[1])
    steps = [(original, 1, 0), (moved, 0, 1), (moved, 0, 0)]
    if nullable:
        steps += [(None, 0, 1), (None, 0, 0), (moved, 0, 1)]

    def assert_point(merge, value):
        [(id_, point)] = _coordinate_rows(merge)
        assert id_ == 1
        if value is None:
            assert point is None
        else:
            assert tuple(normalize(point)) == pytest.approx(value, rel=0, abs=1e-12)

    try:
        for value, inserted, updated in steps:
            with dbmerge(engine, name, key=['id'], data_types={'location': point_type}, bulk_load=bulk_load,
                         data=[{'id': 1, 'location': value}]) as merge:
                result = merge.exec()
            assert (result.inserted_row_count, result.updated_row_count) == (inserted, updated)
            assert_point(merge, value)

        with dbmerge(engine, clone, key=['id'], source_table_name=name,
                     source_schema=merge.schema) as copy:
            assert copy.exec().inserted_row_count == 1
        assert_point(copy, moved)

        query = source_query(engine, merge.table) if source_query else select(merge.table)
        with dbmerge(engine, clone, source_query=query) as copy:
            result = copy.exec()
        assert (result.total_row_count, result.updated_row_count) == (1, 0)
        assert_point(copy, moved)
    finally:
        _drop_coordinate_table(engine, clone)
        _drop_coordinate_table(engine, name)


def count_all_rows(engine, date_from=None, date_to=None):
    """Count rows in target.Facts, optionally restricted to a date range."""
    tbl = _reflect_facts(engine)
    stmt = select(func.count()).select_from(tbl)
    if date_from is not None and date_to is not None:
        stmt = stmt.where(tbl.c['Date'].between(date_from, date_to))
    with engine.connect() as conn:
        return conn.execute(_final_on_clickhouse(engine, stmt, tbl)).scalar()


def count_deleted_rows(engine, date_from=None, date_to=None):
    """Count rows whose 'Deleted' flag is set (True/1), optionally within a date range."""
    tbl = _reflect_facts(engine)
    stmt = select(func.count()).select_from(tbl).where(tbl.c['Deleted'] == True)
    if date_from is not None and date_to is not None:
        stmt = stmt.where(tbl.c['Date'].between(date_from, date_to))
    with engine.connect() as conn:
        return conn.execute(_final_on_clickhouse(engine, stmt, tbl)).scalar()


def get_qty(engine, shop, product):
    """Return the 'Qty' value of a single row identified by Shop/Product."""
    tbl = _reflect_facts(engine)
    stmt = select(tbl.c['Qty']).where((tbl.c['Shop'] == shop) & (tbl.c['Product'] == product))
    with engine.connect() as conn:
        return conn.execute(_final_on_clickhouse(engine, stmt, tbl)).scalar()


def prepare_and_clean_data(engine):
    drop_table_if_exists(engine,'Facts',schema='target')
    drop_table_if_exists(engine,'Facts_bulk',schema='target')
    drop_table_if_exists(engine,'Facts_source',schema='source')
    drop_table_if_exists(engine,'Fact1Fact2Fact3Fact4Fact5Fact6Fact7Fact8Fact9Fact10Fact11Fact12',schema='target')


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data) 
                                                     for engine_name in engines 
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_table_create_from_data_with_various_types(engine_name,type_of_data):
    logger.debug(f'TEST TABLE CREATE FROM DATA WITH VARIOUS TYPES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':None,'Price':1.1,'Data':{'a':1},'uuid':uuid.uuid4()},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1,'Price':None,'Data':{'b':[1,2]},'uuid':uuid.uuid4()},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':1,'Price':1.2,'Data':{'c':[]},'uuid':uuid.uuid4()}]
    data_types = {'Shop':String(100),'Product':String(100),'uuid':Uuid()}

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()
        assert merge.inserted_row_count==3, f'Incorrect row count from insert {merge.inserted_row_count}, should be 3'

@pytest.mark.parametrize("engine_name", engines)
def test_temp_table_name_format(engine_name):
    # The staging table name is a contract, not cosmetics: on PostgreSQL it is UNLOGGED (persistent),
    # so a process that dies mid-merge leaves it behind, and a cleanup job has nothing but the name
    # to go by - PostgreSQL records no creation time for a table. Hence the fixed prefix, the
    # creation timestamp (leading, so a listing sorts by age) and the random tail, with only the
    # table name part ever truncated.
    logger.debug(f'TEST TEMP TABLE NAME FORMAT {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':1}]
    long_name = "Fact1Fact2Fact3Fact4Fact5Fact6Fact7Fact8Fact9Fact10Fact11Fact12"
    pattern = re.compile(r'^tmp_(\d{12})_(.+)_([0-9a-f]{8})$')

    # exec() drops the staging table and forgets it, so the name is captured as it is created.
    created_names = []
    original_create = dbmerge._create_temp_table

    def spy(self):
        original_create(self)
        created_names.append(self.temp_table.name)

    dbmerge._create_temp_table = spy
    try:
        for table_name in ("Facts", long_name):
            with dbmerge(engine=engine, data=data, table_name=table_name, schema='target',
                         temp_schema='tmp', key=key,
                         data_types={'Shop':String(100),'Product':String(100),'Qty':Integer()}) as merge:
                merge.exec()
                temp_name = created_names[-1]
                match = pattern.match(temp_name)
                assert match, f'Unexpected temp table name {temp_name}'
                assert len(temp_name) <= MAX_TEMP_TABLE_NAME_LEN
                # Only the table name part is truncated, and it keeps its beginning: that is what
                # tells a human which table the leftover belongs to.
                assert table_name.startswith(match.group(2))
                datetime.strptime(match.group(1), TEMP_TABLE_TIMESTAMP_FORMAT)
    finally:
        dbmerge._create_temp_table = original_create
        drop_table_if_exists(engine, long_name, schema='target')


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data) 
                                                     for engine_name in engines 
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_table_with_long_name(engine_name,type_of_data):
    logger.debug(f'TEST TABLE CREATE FROM DATA WITH VARIOUS TYPES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':None},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':2}]
    
    data_types = {'Shop':String(100),'Product':String(100),'Qty':Integer()}

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Fact1Fact2Fact3Fact4Fact5Fact6Fact7Fact8Fact9Fact10Fact11Fact12", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()
        assert merge.inserted_row_count==3, f'Incorrect row count from insert {merge.inserted_row_count}, should be 3'



@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_empty_data_updates(engine_name,type_of_data):
    logger.debug(f'TEST TABLE CREATE FROM DATA WITH VARIOUS TYPES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)


    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':2,'Price':50.10},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1,'Price':100.50},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':1,'Price':120.20}]

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()

    if type_of_data=='pandas':
        data = pd.DataFrame({'Shop':[],'Product':[],'Date':[]})
    elif type_of_data=='polars':
        data = pl.DataFrame({'Shop':[],'Product':[],'Date':[]})
    elif type_of_data=='dict of list':
        data = {'Shop':[],'Product':[],'Date':[]}
    else:
        data = []

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',delete_mode='delete') as merge:
        merge.exec()
        assert merge.deleted_row_count==3, f'Incorrect row count from delete {merge.deleted_row_count}, should be 3'

    if engine_name == 'clickhouse':
        return  # source_table_name is not supported on ClickHouse

    with dbmerge(engine=engine, table_name="Facts_empty", schema='target', temp_schema='tmp',delete_mode='delete',
                 source_table_name = 'Facts', source_schema = 'target', key=key) as merge:
        merge.exec()
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.deleted_row_count}, should be 0'    

@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_case_sensitive_and_spaces(engine_name,type_of_data):
    logger.debug(f'TEST CASE SENSITIVE AND SPACES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data_types = {'Shop':String(100),'Product':String(100),'Test Field':String(100)}

    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':2,'Price':50.10,'Test Field':'test'},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1,'Price':100.50,'Test Field':'test'},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':1,'Price':120.20,'Test Field':'test'}]

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()

    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':2,'Price':50.10,'Test Field':'test'},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1,'Price':100.50,'Test Field':'Test'},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':1,'Price':120.20,'Test Field':' tEst'}]

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_table_only_key_no_other_fields(engine_name,type_of_data):
    logger.debug(f'TEST ONLY KEY NO OTHER FIELDS {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data=[{'Shop':'123 ','Product':'123','Date':date(2025,1,1)},
        {'Shop':'124','Product':' 1223','Date':date(2025,1,1)}]

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts",key=key, schema='target', temp_schema='tmp',
                  delete_mode='delete', data_types=data_types) as merge:
        merge.exec()
        assert merge.inserted_row_count==2, f'Incorrect row count from insert {merge.inserted_row_count}, should be 2'

    data=[{'Shop':'123 ','Product':'123','Date':date(2025,1,1)}]
    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)
    with dbmerge(engine=engine, data=data, table_name="Facts",key=key, schema='target', temp_schema='tmp',
                  delete_mode='delete') as merge:
        merge.exec()
        assert merge.deleted_row_count==1, f'Incorrect row count from delete {merge.deleted_row_count}, should be 1'

@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_insert_to_existing_table_and_test_new_field(engine_name,type_of_data):
    logger.debug(f'TEST INSERT TO EXISTING TABLE AND TEST NEW FIELD {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    logger.debug('Create table from first merge')
    data=[{'Shop':'123','Product':'123','Date':date(2025,1,1),'Qty':None,'Price':1.1},
        {'Shop':'124','Product':'123','Date':date(2025,1,1),'Qty':1,'Price':None},
        {'Shop':'124','Product':'1223','Date':date(2025,1,1),'Qty':1,'Price':1.2}]

    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  data_types=data_types, key=key) as merge:
        merge.exec()
        assert merge.inserted_row_count==3, f'Incorrect row count from insert {merge.inserted_row_count}, should be 3'

    data = get_data(limit=10000)
    data['Test Field']=1
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  merged_on_field='Merged On',inserted_on_field='Inserted On') as merge:
        merge.exec(chunk_size = 10000)
        assert merge.inserted_row_count==10000, f'Incorrect row count from insert {merge.inserted_row_count}, should be 10000'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be =0'

@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_change_data_and_mark_deleted_data(engine_name,type_of_data):
    logger.debug(f"TEST CHANGE DATA AND DELETE DATA with delete_mode='mark' {engine_name} {type_of_data}")
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data = get_data(limit=10001)
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(data=data, engine=engine, table_name="Facts", schema='target', temp_schema='tmp',
                  data_types=data_types, key=key) as merge:
        merge.exec(chunk_size = 10000)
        assert merge.inserted_row_count==10001, f'Incorrect row count from insert {merge.inserted_row_count}, should be ==10001'

    data = get_modified_data(limit=10000)
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(data=data, engine=engine, table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='mark',merged_on_field='Merged On',inserted_on_field='Inserted On',
                  delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.inserted_row_count>0, f'Incorrect row count from insert {merge.inserted_row_count}, should be >0'
        assert merge.updated_row_count>0, f'Incorrect row count from update {merge.updated_row_count}, should be >0'
        assert merge.deleted_row_count>0, f'Incorrect row count from delete {merge.deleted_row_count}, should be >0'

@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_date_range_with_deletion(engine_name,type_of_data):
    logger.debug(f'TEST DATE RANGE WITH DELETION {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data = get_data(start_date=date(2025,1,1),end_date=date(2025,7,10))
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(engine=engine, data=data,  table_name="Facts", schema='target', temp_schema='tmp',
                  data_types=data_types, key=key) as merge:
        merge.exec()

    data = get_modified_data(start_date=date(2025,3,1),end_date=date(2025,4,15))
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)
    
    with dbmerge(data=data, engine=engine, table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='delete') as merge:
        merge.exec(delete_condition=merge.table.c['Date'].between(date(2025,3,1),date(2025,4,15)))
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.inserted_row_count}, should be ==0'
        assert merge.updated_row_count>0, f'Incorrect row count from update {merge.updated_row_count}, should be >0'
        assert merge.deleted_row_count>0, f'Incorrect row count from delete {merge.deleted_row_count}, should be >0'
        

@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_date_range_with_delete_mark(engine_name,type_of_data):
    logger.debug(f'TEST DATE RANGE WITH MISSING MARK {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data = get_data(start_date=date(2025,1,1),end_date=date(2025,7,10))
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(data=data, engine=engine, table_name="Facts", schema='target', temp_schema='tmp',
                  data_types=data_types, key=key, delete_mark_field='Deleted') as merge:
        merge.exec()
        total_rows = merge.inserted_row_count

    # freshly inserted rows must default to active (Deleted=False), never NULL or True
    assert count_all_rows(engine)==total_rows, f'Expected {total_rows} rows in the table'
    assert count_deleted_rows(engine)==0, 'Inserted rows must default to Deleted=False, none should be marked deleted'

    data = get_modified_data(start_date=date(2025,3,1),end_date=date(2025,4,15))
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='mark',delete_mark_field='Deleted') as merge:
        merge.exec(delete_condition=merge.table.c['Date'].between(date(2025,3,1),date(2025,4,15)))
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.inserted_row_count}, should be ==0'
        assert merge.updated_row_count>0, f'Incorrect row count from update {merge.updated_row_count}, should be >0'
        assert merge.deleted_row_count>0, f'Incorrect row count from delete {merge.deleted_row_count}, should be >0'
        deleted_count = merge.deleted_row_count

    # the flag must actually be persisted as True, and scoped to the delete_condition range only
    assert count_all_rows(engine)==total_rows, 'Mark mode must not insert or physically delete rows'
    assert count_deleted_rows(engine)==deleted_count, 'Number of rows marked Deleted=True must match deleted_row_count'
    assert count_deleted_rows(engine,date(2025,3,1),date(2025,4,15))==deleted_count, 'All marked rows must fall inside the delete_condition range'
    assert count_deleted_rows(engine,date(2025,1,1),date(2025,2,28))==0, 'Rows outside the delete_condition range must stay active'

    logger.debug('Now test how missing mark is recovered')
    data = get_data(start_date=date(2025,3,1),end_date=date(2025,4,15))
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)
    
    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='mark',delete_mark_field='Deleted') as merge:
        merge.exec(delete_condition=merge.table.c['Date'].between(date(2025,3,1),date(2025,4,15)))
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.inserted_row_count}, should be ==0'
        assert merge.updated_row_count>=deleted_count,\
            f'Incorrect row count from update {merge.updated_row_count}, should be >={deleted_count}'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be ==0'

    # recovered (reappeared) rows must be reset back to active (Deleted=False)
    assert count_deleted_rows(engine,date(2025,3,1),date(2025,4,15))==0, 'Recovered rows must be reset to Deleted=False'
    assert count_deleted_rows(engine)==0, 'No row should remain marked deleted after full recovery'
    assert count_all_rows(engine)==total_rows, 'Recovery must not insert or physically delete rows'


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_delete_mark_field_with_delete_mode_no(engine_name,type_of_data):
    logger.debug(f"TEST delete_mark_field is always populated with delete_mode='no' {engine_name} {type_of_data}")
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    # Part A: 'Deleted' is NOT in the data -> every row must default to False
    data=[{'Shop':'1','Product':'A','Date':date(2025,1,1),'Qty':10},
          {'Shop':'1','Product':'B','Date':date(2025,1,1),'Qty':20},
          {'Shop':'2','Product':'A','Date':date(2025,1,1),'Qty':30}]
    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types, delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.inserted_row_count==3, f'Incorrect row count from insert {merge.inserted_row_count}, should be 3'

    assert count_all_rows(engine)==3
    assert count_deleted_rows(engine)==0, "delete_mode='no': rows without 'Deleted' in data must default to False, not NULL/True"

    # Part B: 'Deleted' IS in the data -> the supplied value must be stored as-is
    data=[{'Shop':'1','Product':'A','Date':date(2025,1,1),'Qty':10,'Deleted':True},
          {'Shop':'1','Product':'B','Date':date(2025,1,1),'Qty':20,'Deleted':False},
          {'Shop':'2','Product':'A','Date':date(2025,1,1),'Qty':30,'Deleted':True}]
    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types, delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.inserted_row_count}, should be 0'

    assert count_all_rows(engine)==3
    assert count_deleted_rows(engine)==2, "delete_mode='no': 'Deleted' supplied in data must be used as-is (2 True expected)"


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_update_condition(engine_name,type_of_data):
    logger.debug(f'TEST UPDATE_CONDITION {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    # seed three rows with distinct Qty values
    data=[{'Shop':'1','Product':'A','Date':date(2025,1,1),'Qty':10},
          {'Shop':'1','Product':'B','Date':date(2025,1,1),'Qty':20},
          {'Shop':'2','Product':'A','Date':date(2025,1,1),'Qty':30}]
    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec()
        assert merge.inserted_row_count==3, f'Incorrect row count from insert {merge.inserted_row_count}, should be 3'

    # every Qty changes, but update_condition restricts the UPDATE to Shop='1' rows only
    data=[{'Shop':'1','Product':'A','Date':date(2025,1,1),'Qty':100},
          {'Shop':'1','Product':'B','Date':date(2025,1,1),'Qty':200},
          {'Shop':'2','Product':'A','Date':date(2025,1,1),'Qty':300}]
    if type_of_data=='dict of list':
        data = {k:[d[k] for d in data] for k in data[0].keys()}
    elif type_of_data=='pandas':
        data = pd.DataFrame(data)
    elif type_of_data=='polars':
        data = pl.DataFrame(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types) as merge:
        merge.exec(update_condition=merge.table.c['Shop'] == '1')
        assert merge.inserted_row_count==0, f'Incorrect row count from insert {merge.inserted_row_count}, should be 0'
        assert merge.updated_row_count==2, f'Incorrect row count from update {merge.updated_row_count}, should be 2 (only Shop=1)'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be 0'

    # rows satisfying update_condition got the new values ...
    assert get_qty(engine,'1','A')==100, 'Shop=1 row must be updated'
    assert get_qty(engine,'1','B')==200, 'Shop=1 row must be updated'
    # ... while the row failing the condition keeps its original value untouched
    assert get_qty(engine,'2','A')==30, 'Shop=2 row must be left untouched by update_condition'


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_mark_resurrection_key_only_table(engine_name,type_of_data):
    # A key-only table (no value columns) must still reset the auto-managed delete flag back to
    # active when a previously marked-deleted row reappears in the source.
    logger.debug(f'TEST MARK RESURRECTION ON KEY-ONLY TABLE {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    def as_type(rows):
        if type_of_data=='dict of list':
            return {k:[d[k] for d in rows] for k in rows[0].keys()}
        elif type_of_data=='pandas':
            return pd.DataFrame(rows)
        elif type_of_data=='polars':
            return pl.DataFrame(rows)
        return rows

    both=[{'Shop':'1','Product':'A','Date':date(2025,1,1)},
          {'Shop':'1','Product':'B','Date':date(2025,1,1)}]
    with dbmerge(engine=engine, data=as_type(both), table_name="Facts", schema='target', temp_schema='tmp',
                  key=key, data_types=data_types, delete_mark_field='Deleted') as merge:
        merge.exec()
    assert count_deleted_rows(engine)==0, 'Freshly inserted rows must be active'

    # drop 'B' -> it must be marked deleted
    one=[{'Shop':'1','Product':'A','Date':date(2025,1,1)}]
    with dbmerge(engine=engine, data=as_type(one), table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='mark', delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.deleted_row_count==1, f'Expected 1 marked deleted, got {merge.deleted_row_count}'
    assert count_deleted_rows(engine)==1, "'B' must be marked deleted"

    # 'B' reappears -> the flag must be reset back to active despite there being no value columns
    with dbmerge(engine=engine, data=as_type(both), table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='mark', delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.updated_row_count==1, f'Reappeared row must be updated (reset), got {merge.updated_row_count}'
        assert merge.deleted_row_count==0, f'Nothing should be marked deleted, got {merge.deleted_row_count}'
    assert count_deleted_rows(engine)==0, 'Resurrected row must be reset to Deleted=False'


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_a_set_from_temp_with_deletion(engine_name,type_of_data):
    logger.debug(f'TEST A SET FROM TEMP WITH DELETION {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    data = get_data(limit=10000)
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(data=data, engine=engine, table_name="Facts", schema='target', temp_schema='tmp',
                  data_types=data_types, key=key) as merge:
        merge.exec()

    data = get_modified_data(shops = ['Shop16','Shop18','Shop3'], limit=10000)
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)
    
    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp',
                  delete_mode='delete') as merge:
        merge.exec(delete_condition=merge.table.c['Shop'].in_(select(merge.temp_table.c['Shop'])))
        assert merge.inserted_row_count>0, f'Incorrect row count from insert {merge.inserted_row_count}, should be >0'
        assert merge.updated_row_count>0, f'Incorrect row count from update {merge.updated_row_count}, should be >0'
        assert merge.deleted_row_count>0, f'Incorrect row count from delete {merge.deleted_row_count}, should be >0'

  
@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_update_from_source_table_with_delete_in_a_period(engine_name,type_of_data):
    logger.debug(f'TEST UPDATE FROM SOURCE TABLE WITH DELETE/UPDATE OF IN A SET {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    logger.debug('Create source table')
    data = get_data()
    data['Test field']=1.1
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(engine=engine, data=data, table_name="Facts_source", schema='source', temp_schema='tmp',
                  inserted_on_field='Inserted On', key=key, data_types=data_types) as merge:
        merge.exec()
        assert merge.inserted_row_count>0, f'Incorrect row count from insert {merge.inserted_row_count}, should be >0'
        assert merge.updated_row_count==0, f'Incorrect row count from update {merge.updated_row_count}, should be 0'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be 0'

    logger.debug('Now modify some date and load to Facts table')
    data = get_modified_data()

    data['Test field']=1.1
    if type_of_data=='dict of list':
        data = data.replace({np.nan: None}).to_dict(orient='list')
    elif type_of_data=='list of dict':
        data = data.replace({np.nan: None}).to_dict(orient='records')
    elif type_of_data=='polars':
        data = _to_polars(data)

    with dbmerge(engine=engine, data=data, table_name="Facts", schema='target', temp_schema='tmp', 
                  key=key, data_types=data_types,
                  delete_mode='mark',merged_on_field='Merged On',inserted_on_field='Inserted On',
                  delete_mark_field='Deleted'
                  ) as merge:
        merge.exec()
        assert merge.inserted_row_count>0, f'Incorrect row count from insert {merge.inserted_row_count}, should be >0'
        assert merge.updated_row_count==0, f'Incorrect row count from update {merge.updated_row_count}, should be 0'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be 0'

    logger.debug('Now take data from source table in defined period')
    with dbmerge(engine=engine, source_table_name='Facts_source', temp_schema='tmp', 
                  source_schema='source',
                  table_name="Facts", schema='target',
                  delete_mode='delete') as merge:
        merge.exec(source_condition=merge.source_table.c['Date'].between(date(2025,1,1),date(2025,1,15)),
                   delete_condition=merge.table.c['Date'].between(date(2025,1,1),date(2025,1,15)))
        assert merge.inserted_row_count>0, f'Incorrect row count from insert {merge.inserted_row_count}, should be >0'
        assert merge.updated_row_count>0, f'Incorrect row count from update {merge.updated_row_count}, should be >0'
        assert merge.deleted_row_count==0, f'Incorrect row count from delete {merge.deleted_row_count}, should be 0'
        


@pytest.mark.parametrize("engine_name", list(engines))
def test_update_condition_version_guard(engine_name):
    # update_condition restricts the update phase: a row is overwritten only when it also satisfies
    # the condition. Here: overwrite only if the incoming 'version' is not lower than the stored one.
    logger.debug(f'TEST UPDATE_CONDITION_VERSION_GUARD {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    seed = [{'Shop': 'S', 'Product': 'A', 'Qty': 1, 'version': 5}]
    with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k) as merge:
        merge.exec()

    def conditional_merge(qty, version):
        data = [{'Shop': 'S', 'Product': 'A', 'Qty': qty, 'version': version}]
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k) as merge:
            cond = or_(merge.table.c['version'].is_(None),
                       merge.temp_table.c['version'] >= merge.table.c['version'])
            merge.exec(update_condition=cond)
            return merge.updated_row_count

    # incoming version lower than stored -> update_condition fails -> row left untouched
    assert conditional_merge(qty=99, version=3) == 0, 'row failing the condition must not be updated'
    assert get_qty(engine, 'S', 'A') == 1

    # incoming version not lower -> updated
    assert conditional_merge(qty=42, version=9) == 1, 'row satisfying the condition must be updated'
    assert get_qty(engine, 'S', 'A') == 42


@pytest.mark.parametrize("engine_name", list(engines))
def test_insert_condition(engine_name):
    # insert_condition restricts the insert phase. With a correlated EXISTS it can inspect other
    # target rows: here a missing row is inserted only if its group ('Shop') has no row with a
    # greater 'version'. Combined with matching delete/update conditions, a group that already has a
    # greater version is left fully untouched, while the rest is refreshed from the source.
    logger.debug(f'TEST INSERT_CONDITION {engine_name}')
    engine = make_engine(engine_name)
    if engine_name == 'clickhouse':
        # ClickHouse has correlated subqueries by default since 25.8 (behind a setting in 25.4-25.7), and the
        # condition below is one.
        with engine.connect() as conn:
            try:
                conn.exec_driver_sql('SELECT 1 FROM (SELECT 1 AS a) AS x '
                                     'WHERE EXISTS (SELECT 1 FROM (SELECT 1 AS b) AS y WHERE y.b = x.a)')
            except Exception:
                pytest.skip('this ClickHouse server has no correlated subqueries, which the condition here uses')
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    seed = [{'Shop': 'A', 'Product': '1', 'Qty': 10, 'version': 5},   # group A at version 5
            {'Shop': 'A', 'Product': '2', 'Qty': 20, 'version': 5},
            {'Shop': 'B', 'Product': '1', 'Qty': 30, 'version': 1}]   # group B at version 1
    with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k) as merge:
        merge.exec()

    threshold = 3
    incoming = [{'Shop': 'A', 'Product': '1', 'Qty': 10, 'version': threshold},
                {'Shop': 'A', 'Product': '3', 'Qty': 999, 'version': threshold},  # new row in group A (version 5 > 3)
                {'Shop': 'B', 'Product': '1', 'Qty': 31, 'version': threshold}]   # group B (version 1 <= 3)
    with dbmerge(engine=engine, data=incoming, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k, delete_mode='delete') as merge:
        g = merge.table.alias()
        upd = or_(merge.table.c['version'].is_(None),
                  merge.temp_table.c['version'] >= merge.table.c['version'])
        # delete only within groups present in the source AND not above the threshold
        dele = and_(merge.table.c['Shop'].in_(select(merge.temp_table.c['Shop'])),
                    merge.table.c['version'] <= threshold)
        # don't insert into a group that already has a greater version
        ins = ~exists().where(and_(g.c['Shop'] == merge.temp_table.c['Shop'],
                                   g.c['version'] > threshold))
        merge.exec(update_condition=upd, delete_condition=dele, insert_condition=ins)

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        rows = {(r.Shop, r.Product): (r.Qty, r.version) for r in conn.execute(_final_on_clickhouse(engine,
            select(tbl.c['Shop'], tbl.c['Product'], tbl.c['Qty'], tbl.c['version']), tbl)).all()}

    # group A has a greater version -> left untouched: new row (A,3) not inserted, existing rows kept
    assert ('A', '3') not in rows, 'insert_condition must block inserting into a group with a greater version'
    assert rows[('A', '1')] == (10, 5)
    assert rows[('A', '2')] == (20, 5), 'row missing from source must survive (version-scoped delete_condition)'
    # group B is at/below the threshold -> refreshed from the source
    assert rows[('B', '1')] == (31, threshold)


@pytest.mark.parametrize("engine_name", list(engines))
def test_skip_compare_fields(engine_name):
    # skip_compare_fields: a column that is written on update but never causes one. Here 'version'
    # changes on every load; without the parameter every row would look modified and 'Merged On'
    # would be bumped, making unchanged rows look fresh to downstream incremental consumers.
    logger.debug(f'TEST SKIP_COMPARE_FIELDS {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    def merge_row(qty, version):
        data = [{'Shop': 'S', 'Product': 'A', 'Qty': qty, 'version': version}]
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, merged_on_field='Merged On',
                     skip_compare_fields=['version']) as merge:
            merge.exec()
            return merge.updated_row_count

    def get_row():
        tbl = _reflect_facts(engine)
        with engine.connect() as conn:
            return conn.execute(_final_on_clickhouse(engine, select(tbl.c['Qty'], tbl.c['version'], tbl.c['Merged On'])
                                .where(tbl.c['Shop'] == 'S'), tbl)).one()._mapping

    merge_row(qty=1, version=5)
    seeded = get_row()
    assert seeded['version'] == 5, 'insert writes the skipped column as usual'

    # same data, new version only -> not a change: row untouched, 'Merged On' not bumped
    assert merge_row(qty=1, version=6) == 0, 'a difference only in skip_compare_fields must not update'
    quiet = get_row()
    assert quiet['version'] == 5, 'the skipped column is not written when nothing else changed'
    assert quiet['Merged On'] == seeded['Merged On'], 'merged_on must not be bumped by a no-op load'

    # real change -> row updated and the skipped column is written along with it
    time.sleep(1)   # some engines keep merged_on at second resolution
    assert merge_row(qty=42, version=7) == 1, 'a real difference must still update'
    changed = get_row()
    assert changed['Qty'] == 42
    assert changed['version'] == 7, 'the skipped column is written when the row is updated'
    assert changed['Merged On'] > seeded['Merged On'], 'merged_on is bumped by a real change'


@pytest.mark.parametrize("engine_name", list(engines))
def test_delete_mark_values(engine_name):
    # delete_mark_values: extra columns stamped on a row when it is marked as deleted, so a row
    # leaving the source carries the same bookkeeping ('version') as a row that was updated.
    logger.debug(f'TEST DELETE_MARK_VALUES {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    seed = [{'Shop': 'S', 'Product': 'A', 'Qty': 1, 'version': 5},
            {'Shop': 'S', 'Product': 'B', 'Qty': 2, 'version': 5}]
    with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k, merged_on_field='Merged On',
                 delete_mark_field='Deleted') as merge:
        merge.exec()

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        seeded_merged_on = conn.execute(_final_on_clickhouse(engine, select(tbl.c['Merged On'])
                                        .where(tbl.c['Product'] == 'B'), tbl)).scalar()

    # product B is gone from the source -> marked, and stamped with the new version
    time.sleep(1)   # some engines keep merged_on at second resolution
    with dbmerge(engine=engine, data=[{'Shop': 'S', 'Product': 'A', 'Qty': 1, 'version': 9}],
                 table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k, merged_on_field='Merged On',
                 delete_mode='mark', delete_mark_field='Deleted',
                 delete_mark_values={'version': 9}) as merge:
        merge.exec()

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        rows = {r.Product: r._mapping for r in conn.execute(_final_on_clickhouse(engine,
            select(tbl.c['Product'], tbl.c['Deleted'], tbl.c['version'], tbl.c['Merged On']), tbl)).all()}

    assert rows['B']['Deleted'], 'row missing from the source must be marked'
    assert rows['B']['version'] == 9, 'delete_mark_values must be stamped on the marked row'
    assert rows['B']['Merged On'] > seeded_merged_on, 'marking bumps merged_on'

    # delete_mark_values outside 'mark' mode is a mistake, not a silent no-op
    with pytest.raises(IncorrectParameter):
        with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, delete_mark_field='Deleted',
                     delete_mark_values={'version': 1}) as merge:
            merge.exec()

    # unknown column is a mistake too
    with pytest.raises(IncorrectParameter):
        with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, delete_mode='mark', delete_mark_field='Deleted',
                     delete_mark_values={'NoSuchColumn': 1}) as merge:
            merge.exec()

    # a key column identifies the row being marked, so stamping it would rewrite that identity
    with pytest.raises(IncorrectParameter):
        with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, delete_mode='mark', delete_mark_field='Deleted',
                     delete_mark_values={'Shop': 'X'}) as merge:
            merge.exec()

    # an automatically managed column would get two values in the same UPDATE
    with pytest.raises(IncorrectParameter):
        with dbmerge(engine=engine, data=seed, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, delete_mode='mark', delete_mark_field='Deleted',
                     merged_on_field='Merged On',
                     delete_mark_values={'Merged On': None}) as merge:
            merge.exec()


@pytest.mark.parametrize("engine_name", list(engines))
def test_managed_field_roles_must_be_distinct(engine_name):
    # delete_mark_field, merged_on_field and inserted_on_field are each written by a rule of their
    # own, so one column can not play two of these roles: the merge would have to give it two
    # different values in a single statement.
    logger.debug(f'TEST MANAGED FIELD ROLES MUST BE DISTINCT {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    data = [{'Shop': 'S', 'Product': 'A', 'Qty': 1}]
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    for clashing in ({'merged_on_field': 'Stamp', 'inserted_on_field': 'Stamp'},
                     {'delete_mode': 'mark', 'delete_mark_field': 'Stamp', 'merged_on_field': 'Stamp'},
                     {'delete_mode': 'mark', 'delete_mark_field': 'Stamp', 'inserted_on_field': 'Stamp'}):
        with pytest.raises(IncorrectParameter):
            dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                    data_types=dt, key=k, **clashing)


@pytest.mark.parametrize("engine_name", list(engines))
def test_data_types_for_managed_field(engine_name):
    # A type given for an automatically managed column is used to create it, and must not turn that
    # column into a data field: its value comes from the merge itself, not from the source row.
    logger.debug(f'TEST DATA TYPES FOR MANAGED FIELD {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    data = [{'Shop': 'S', 'Product': 'A', 'Qty': 1}]
    dt = {'Shop': String(100), 'Product': String(100),
          'Merged On': DateTime(), 'Inserted On': DateTime(), 'Deleted': Integer()}

    with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k, merged_on_field='Merged On',
                 inserted_on_field='Inserted On',
                 delete_mode='mark', delete_mark_field='Deleted') as merge:
        merge.exec()
        assert merge.inserted_row_count == 1, 'the row must be inserted, not rejected'

    tbl = _reflect_facts(engine)
    for col in ('Merged On', 'Inserted On', 'Deleted'):
        assert col in tbl.c, f'managed column "{col}" was not created from data_types'

    with engine.connect() as conn:
        row = conn.execute(_final_on_clickhouse(engine, select(tbl.c['Merged On'], tbl.c['Inserted On'], tbl.c['Deleted']), tbl)).one()
    assert row[0] is not None and row[1] is not None, 'the merge must fill the audit timestamps'
    assert not row[2], 'a freshly inserted row must not be marked as deleted'


@pytest.mark.parametrize("engine_name", list(engines))
def test_delete_mark_field_can_not_be_in_key(engine_name):
    # The mark phase would compile to "UPDATE ... SET <key column> = <deleted value>", overwriting
    # the key of every row missing from the source.
    logger.debug(f'TEST DELETE MARK FIELD CAN NOT BE IN KEY {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    with pytest.raises(NoKeyError):
        dbmerge(engine=engine, data=[{'Shop': 'S', 'Product': 'A', 'Qty': 1}], table_name='Facts',
                schema='target', temp_schema='tmp', key=['Shop', 'Product'],
                data_types={'Shop': String(100), 'Product': String(100)},
                delete_mode='mark', delete_mark_field='Shop')


@pytest.mark.parametrize("engine_name", list(engines))
def test_parameter_conflicts_raise_domain_errors(engine_name):
    # A wrong combination of arguments has to surface as a dbmerge error, not as a raw TypeError or
    # as a silently wrong setting.
    logger.debug(f'TEST PARAMETER CONFLICTS {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}
    data = [{'Shop': 'S', 'Product': 'A', 'Qty': 1}]

    # a schema for the source table says nothing without the source table itself
    with pytest.raises(IncorrectParameter):
        dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                data_types=dt, key=k, source_schema='source')

    # a non-empty string is truthy, so commit_all_steps='false' would switch step commits ON
    with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                 data_types=dt, key=k) as merge:
        with pytest.raises(IncorrectParameter):
            merge.exec(commit_all_steps='false')


@pytest.mark.parametrize("engine_name", list(engines))
def test_auto_types_keep_fraction_and_microseconds(engine_name, request):
    # A column created automatically must keep the value it was created from. The generic types are
    # resolved differently per engine, and some of them round unless the precision is stated.
    logger.debug(f'TEST AUTO TYPES KEEP PRECISION {engine_name}')
    if engine_name == 'mssql-pymssql':
        # The driver itself sends a datetime parameter with milliseconds only (COMPATIBILITY.md).
        request.applymarker(pytest.mark.xfail(reason='pymssql truncates microseconds to milliseconds', strict=True))
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    stamp = datetime(2026, 8, 2, 12, 34, 56, 987654)
    # More digits than a decimal of a default scale or a 4-byte float keep.
    price = 0.1234567890123
    data = [{'Shop': 'S', 'Product': 'A', 'Price': price, 'Stamp': stamp}]

    # The second merge goes into the table the first one created: its staging table is typed after the
    # target as read back from the database, so the value has to survive that reading too.
    for round_no in (1, 2):
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     data_types={'Shop': String(100), 'Product': String(100)},
                     key=['Shop', 'Product']) as merge:
            result = merge.exec()
        if round_no == 2:
            assert result.updated_row_count == 0, 'the same data merged again must change nothing'

        tbl = _reflect_facts(engine)
        # Read as a float: SQLAlchemy turns a NUMERIC of SQLite into a Decimal of 10 digits on the way
        # back, whatever is stored.
        stmt = select(type_coerce(tbl.c['Price'], Double), tbl.c['Stamp'])
        with engine.connect() as conn:
            row = conn.execute(_final_on_clickhouse(engine, stmt, tbl)).one()

        assert row[0] == price, f'the fraction must survive merge {round_no}, got {row[0]!r}'
        assert row[1].microsecond == 987654, f'microseconds must survive merge {round_no}, got {row[1]!r}'


@pytest.mark.parametrize("engine_name", list(engines))
def test_auto_string_length_policy(engine_name):
    # A string column created automatically must accept a value longer than any length the module
    # could have guessed. On MySQL/MariaDB a string key still needs an explicit length, because
    # InnoDB shares one index budget between all columns of the key.
    logger.debug(f'TEST AUTO STRING LENGTH POLICY {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)

    if engine.dialect.name in ('mysql', 'mariadb'):
        with pytest.raises(IncorrectParameter):
            dbmerge(engine=engine, data=[{'Shop': 'S', 'Qty': 1}], table_name='Facts',
                    schema='target', temp_schema='tmp', key=['Shop'])

    long_note = 'x' * 5000
    with dbmerge(engine=engine, data=[{'Shop': 'S', 'Product': 'A', 'Note': long_note}],
                 table_name='Facts', schema='target', temp_schema='tmp',
                 data_types={'Shop': String(100), 'Product': String(100)},
                 key=['Shop', 'Product']) as merge:
        merge.exec()

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        stored = conn.execute(_final_on_clickhouse(engine, select(tbl.c['Note']), tbl)).scalar()
    assert len(stored) == len(long_note), f'the string was truncated to {len(stored)} characters'


@pytest.mark.parametrize("engine_name", list(engines))
def test_force_update_field_masks(engine_name):
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    options = dict(engine=engine, table_name='Facts', schema='target', temp_schema='tmp', key=['id'])
    with DBMerge(**options, data=[dict(id=1, qty=1, original=7)]) as merge:
        merge.exec()
    with DBMerge(**options, data=[dict(id=1, qty=2, original=8)], force_update=True,
                 skip_update_fields=['original'], skip_compare_fields=['qty']) as merge:
        assert merge.exec().updated_row_count == 1
    for row in [dict(id=1), dict(id=1, original=9)]:
        with DBMerge(**options, data=[row], force_update=True, skip_update_fields=['original']) as merge:
            assert merge.exec().updated_row_count == 0
    table = _reflect_facts(engine)
    with engine.connect() as conn:
        stmt = select(table.c.qty, table.c.original)
        assert conn.execute(_final_on_clickhouse(engine, stmt, table)).one() == (2, 7)


@pytest.mark.parametrize('engine_name', list(engines))
def test_update_guard_on_target_and_staging(engine_name):
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    options = dict(engine=engine, table_name='Facts', schema='target', temp_schema='tmp', key=['id', 'part'])
    seed = [dict(id=1, part=1, qty=3), dict(id=1, part=2, qty=5), dict(id=2, part=1, qty=6)]
    with DBMerge(**options, data=seed) as merge:
        merge.exec()

    for force, qty in [(False, 4), (True, 5)]:
        data = [dict(id=1, part=part, qty=qty) for part in (1, 2)]
        with DBMerge(**options, data=data, force_update=force) as merge:
            result = merge.exec(update_condition=merge.table.c.qty < merge.temp_table.c.qty)
            assert result.updated_row_count == 1
            if engine.dialect.name not in ('oracle', 'clickhousedb'):
                # A second target scan hides the guard from PostgreSQL's row recheck.
                assert 'SELECT' not in merge.update_sql.upper()

    table = _reflect_facts(engine)
    with engine.connect() as conn:
        stmt = select(table.c.id, table.c.part, table.c.qty).order_by(table.c.id, table.c.part)
        assert conn.execute(_final_on_clickhouse(engine, stmt, table)).all() == [(1, 1, 5), (1, 2, 5), (2, 1, 6)]


@pytest.mark.parametrize('value', [None, 0, 1, 'true', []])
def test_force_update_requires_bool(value):
    with pytest.raises(IncorrectParameter, match='force_update must be a bool'):
        DBMerge(create_engine('sqlite://'), 'facts', [{'id': 1}], key=['id'], force_update=value)


@pytest.mark.parametrize("engine_name", list(engines))
def test_skip_compare_fields_covering_every_column(engine_name):
    # When every comparable column is skipped, no row can qualify as changed and nothing is written.
    logger.debug(f'TEST SKIP COMPARE FIELDS COVERING EVERY COLUMN {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    def merge_row(version):
        with dbmerge(engine=engine, data=[{'Shop': 'S', 'Product': 'A', 'version': version}],
                     table_name='Facts', schema='target', temp_schema='tmp',
                     data_types=dt, key=k, skip_compare_fields=['version']) as merge:
            merge.exec()
            return merge.updated_row_count

    merge_row(5)
    assert merge_row(6) == 0, 'nothing is comparable, so no row may be updated'

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        assert conn.execute(_final_on_clickhouse(engine, select(tbl.c['version']), tbl)).scalar() == 5, 'the skipped column stays as inserted'


@pytest.mark.parametrize("engine_name", list(engines))
def test_skip_compare_fields_still_resurrects_marked_row(engine_name):
    # The delete flag is reset inside the update phase. Even when every comparable column is
    # skipped, a row that reappears in the source must come back to active.
    logger.debug(f'TEST SKIP COMPARE FIELDS RESURRECTION {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    def merge_rows(rows, version):
        data = [{'Shop': 'S', 'Product': p, 'version': version} for p in rows]
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target',
                     temp_schema='tmp', data_types=dt, key=k, skip_compare_fields=['version'],
                     delete_mode='mark', delete_mark_field='Deleted') as merge:
            merge.exec()

    def deleted_flags():
        tbl = _reflect_facts(engine)
        with engine.connect() as conn:
            return {r.Product: r.Deleted for r in
                    conn.execute(_final_on_clickhouse(engine, select(tbl.c['Product'], tbl.c['Deleted']), tbl)).all()}

    merge_rows(['A', 'B'], 5)
    merge_rows(['A'], 6)
    assert deleted_flags()['B'], 'a row missing from the source must be marked'

    merge_rows(['A', 'B'], 7)
    assert not deleted_flags()['B'], 'a row back in the source must be reset to active'


@pytest.mark.parametrize("engine_name", list(engines))
def test_skip_update_wins_over_skip_compare(engine_name):
    # A column named in both lists follows skip_update_fields: it is written by the insert and
    # never touched again, even when the row is updated for another reason.
    logger.debug(f'TEST SKIP UPDATE WINS OVER SKIP COMPARE {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    def merge_row(qty, note):
        with dbmerge(engine=engine, data=[{'Shop': 'S', 'Product': 'A', 'Qty': qty, 'Note': note}],
                     table_name='Facts', schema='target', temp_schema='tmp', data_types=dt, key=k,
                     skip_update_fields=['Note'], skip_compare_fields=['Note']) as merge:
            merge.exec()
            return merge.updated_row_count

    merge_row(1, 'first')
    assert merge_row(42, 'second') == 1, 'a real change in Qty must still update the row'

    tbl = _reflect_facts(engine)
    with engine.connect() as conn:
        row = conn.execute(_final_on_clickhouse(engine, select(tbl.c['Qty'], tbl.c['Note']), tbl)).one()
    assert row[0] == 42, 'the compared column is updated'
    assert row[1] == 'first', 'skip_update_fields wins: the column keeps its inserted value'


@pytest.mark.parametrize("engine_name", list(engines))
def test_reported_schema_changes(engine_name):
    # A merge reports what it changed in the target schema: a downstream consumer that rebuilds a
    # derived dataset from the merged_on watermark can not see a new column otherwise - adding a
    # column changes no values, so no watermark moves.
    logger.debug(f'TEST REPORTED SCHEMA CHANGES {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    k = ['Shop', 'Product']
    dt = {'Shop': String(100), 'Product': String(100)}

    def merge_row(row, **kwargs):
        with dbmerge(engine=engine, data=[row], table_name='Facts', schema='target',
                     temp_schema='tmp', data_types=dt, key=k, **kwargs) as merge:
            return merge.exec()

    result = merge_row({'Shop': 'S', 'Product': 'A', 'Qty': 1},
                       merged_on_field='Merged On', inserted_on_field='Inserted On')
    assert result.table_created is True, 'the target table did not exist and was created'
    assert result.added_fields == {}, 'a new table reports no added columns - it has no previous version'

    result = merge_row({'Shop': 'S', 'Product': 'A', 'Qty': 2},
                       merged_on_field='Merged On', inserted_on_field='Inserted On')
    assert result.table_created is False, 'the table already exists'
    assert result.added_fields == {}, 'nothing was added to the schema'

    # A new data column, alongside a newly requested auto-managed one: only the data column is
    # reported - the delete flag carries no source data to recompute over.
    dt['Note'] = String(100)
    result = merge_row({'Shop': 'S', 'Product': 'A', 'Qty': 2, 'Note': 'n'},
                       merged_on_field='Merged On', inserted_on_field='Inserted On',
                       delete_mark_field='Deleted')
    assert result.table_created is False
    assert list(result.added_fields) == ['Note'], f'unexpected added_fields {result.added_fields}'
    # the value is the SQLAlchemy type the column was really created with
    added_type = result.added_fields['Note']
    assert isinstance(added_type, types.TypeEngine), f'expected a SQLAlchemy type, got {added_type!r}'
    tbl = _reflect_facts(engine)
    note_type = tbl.c['Note'].type
    # ClickHouse types reflect as clickhouse-connect's own classes, not as subclasses of String
    is_string = isinstance(note_type, String) or (engine_name == 'clickhouse' and 'String' in note_type.name)
    assert is_string, f'"Note" is {note_type} in the database'

    # can_create_columns=False: the column is dropped from the merge instead of being created,
    # so there is no schema change to report.
    result = merge_row({'Shop': 'S', 'Product': 'A', 'Qty': 2, 'Note': 'n', 'Extra': 1},
                       can_create_columns=False)
    assert result.added_fields == {}, 'nothing may be reported when no DDL was allowed'

    tbl = _reflect_facts(engine)
    assert 'Extra' not in tbl.c, 'the column was really not created'


def _parity_data(type_of_data, postgres_family=False, dialect_name=None):
    # Values that a loader can get wrong: an empty string next to NULL, quotes, separators and line breaks,
    # a large integer, microseconds, time zones, dates far from today, JSON, UUID, and NULL everywhere.
    # The UUIDs are proper version 4 ones: the native UUID type of MariaDB, which SQLAlchemy 2.1 creates for
    # Uuid, refuses others.
    utc = timezone.utc
    msk = timezone(timedelta(hours=3))
    data = [{'Shop': 'S1', 'Product': 'p1', 'Date': date(2025, 1, 1), 'Qty': 1, 'Price': 1.25, 'Flag': True,
             'Note': 'plain', 'Stamp': datetime(2025, 1, 1, 12, 0, 0, 123456),
             'StampTz': datetime(2025, 1, 1, 12, 0, tzinfo=utc), 'Old': date(1950, 5, 5),
             'Data': {'a': [1, 2], 'b': 'x"y'}, 'uuid': uuid.UUID('12345678-1234-4678-9234-567812345678')},
            {'Shop': 'S1', 'Product': 'p2', 'Date': date(2025, 1, 2), 'Qty': None, 'Price': None, 'Flag': None,
             'Note': '', 'Stamp': None, 'StampTz': None, 'Old': None, 'Data': None, 'uuid': None},
            {'Shop': 'S2', 'Product': 'p1', 'Date': date(2025, 1, 3), 'Qty': -2**40, 'Price': -0.5, 'Flag': False,
             'Note': 'quote " comma , newline \n tab \t backslash \\ unicode ёж', 'Stamp': datetime(1999, 12, 31, 23, 59, 59),
             'StampTz': datetime(2025, 6, 1, 12, 0, tzinfo=msk), 'Old': date(2100, 1, 1),
             'Data': {'a': [], 'b': ''}, 'uuid': uuid.UUID('87654321-4321-4765-8321-876543218765')}]
    data_types = {'Shop': String(100), 'Product': String(100), 'uuid': Uuid()}
    if postgres_family:
        # An aware datetime headed for a column without a time zone: each driver converts it its own way,
        # and COPY must repeat what the driver does. (MySQL drivers refuse or mangle such values outright.)
        for row, value in zip(data, (datetime(2025, 1, 1, 12, 0, tzinfo=utc), None,
                                     datetime(2025, 6, 1, 12, 0, tzinfo=msk))):
            row['StampTzToNaive'] = value
        data_types['StampTzToNaive'] = DateTime(timezone=False)
    if hook := dialect_hook(dialect_name, 'prepare_parity_data'):
        hook(data, data_types)
    if type_of_data == 'dict of list':
        data = {k: [d[k] for d in data] for k in data[0].keys()}
    elif type_of_data == 'pandas':
        data = pd.DataFrame(data)
    elif type_of_data == 'polars':
        data = pl.DataFrame(data)
    return data, data_types


def _stored_as_text(engine, engine_name, table_name):
    # Compared as the text the database itself renders the values to, so that no driver conversion on the
    # way back can hide a difference.
    tbl = _reflect_facts(engine, table_name)
    # ClickHouse casts to a non-nullable String and fails on NULL, toString keeps it nullable
    as_text = (lambda c: func.toString(c)) if engine_name == 'clickhouse' else (lambda c: cast(c, String(4000)))
    stmt = select(*[as_text(c).label(c.name) for c in tbl.c]).order_by(*[tbl.c[k] for k in key])
    with engine.connect() as conn:
        return [dict(r._mapping) for r in conn.execute(_final_on_clickhouse(engine, stmt, tbl)).all()]


def _assert_same_rows(engine, engine_name, first_label, second_label):
    first, second = _stored_as_text(engine, engine_name, 'Facts'), _stored_as_text(engine, engine_name, 'Facts_bulk')
    # A NUMERIC without precision keeps the scale a value came with, and drivers differ in it (1.0 or 1),
    # so numbers are compared as numbers.
    tbl = _reflect_facts(engine)
    numeric = {c.name for c in tbl.c if isinstance(c.type, Numeric)}

    def same(column, a, b):
        if a == b:
            return True
        return column in numeric and a is not None and b is not None and decimal.Decimal(a) == decimal.Decimal(b)

    # zip() would stop at the shorter side, so the row counts and the columns are compared first.
    assert len(first) == len(second) == 3, f'{first_label}: {len(first)} rows, {second_label}: {len(second)} rows'
    assert set(first[0]) == set(second[0]), f'{first_label} columns {sorted(first[0])}, {second_label} {sorted(second[0])}'
    for a, b in zip(first, second):
        differences = {c: (a[c], b.get(c)) for c in a if not same(c, a[c], b.get(c))}
        assert not differences, f'{a["Shop"]}/{a["Product"]}: {first_label} vs {second_label} {differences}'


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name,type_of_data)
                                                     for engine_name in engines
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas','polars')])
def test_bulk_load_stores_what_row_by_row_stores(engine_name, type_of_data):
    # Where an engine and its driver have a bulk loader, it must store exactly what the row by row
    # INSERT stores: the same data goes through both into two tables, which must hold the same values.
    logger.debug(f'TEST BULK LOAD STORES WHAT ROW BY ROW STORES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    data, data_types = _parity_data(type_of_data, engine.dialect.name in ('postgresql', 'cockroachdb'),
                                  engine.dialect.name)
    for table_name, bulk_load in (('Facts', False), ('Facts_bulk', True)):
        with dbmerge(engine=engine, data=data, table_name=table_name, schema='target', temp_schema='tmp',
                     key=key, data_types=data_types) as merge:
            merge.exec(bulk_load=bulk_load)
    _assert_same_rows(engine, engine_name, 'row by row', 'bulk')


_IDENTIFIER_BULK_LOADERS = {
    'postgres': '_postgres_copy', 'postgres-psycopg': '_postgres_copy', 'postgres-pg8000': '_postgres_copy',
    'cockroachdb': '_postgres_copy', 'cockroachdb-psycopg': '_postgres_copy', 'duckdb': '_duckdb_from_arrow',
    'mssql': '_pyodbc_fast_executemany', 'mssql-python': '_mssql_python_bulkcopy', 'oracle': '_oracle_executemany',
}


@pytest.mark.parametrize('engine_name,path', [
    (name, path) for name in engines
    for path in (('arrow', 'native') if name == 'clickhouse' else ('generic', 'bulk'))
])
def test_special_identifiers_in_staging_load(engine_name, path, monkeypatch):
    from dbmerge import _bulk_load

    engine = make_engine(engine_name)
    dialect = engine.dialect.name
    table_schema = None if dialect == 'sqlite' else 'target'
    # Keep the punctuation in the part of the target name inherited by staging.
    table_name = ('Sp è%`' if dialect in ('mysql', 'mariadb') else
                  'Sp è%]' if dialect == 'mssql' else
                  'Sp è%.' if dialect == 'oracle' else 'Sp è%".`') + uuid.uuid4().hex[:8]
    key_field = 'Key "]' if dialect != 'oracle' else 'Key ]'
    # Keep distinct bind names on SQLAlchemy 2.0: e.g. a.b and a]b would both become a_b.
    fields = ['select', 'Space 名', 'a.b', 'a,b', "a'b", 'a`b', 'bracket]name', 'a%b', 'a:b', 'a\\b', 'a?b']
    if dialect != 'oracle':  # Oracle does not allow double quotes in object names.
        fields.append('a"b')
    if dialect in ('postgresql', 'cockroachdb', 'sqlite', 'duckdb', 'clickhousedb'):
        fields.append('a\nb')
    data = [{key_field: i, **{field: i * 100 + j for j, field in enumerate(fields)}} for i in (1, 2)]
    try:
        with dbmerge(engine, table_name, data=data, schema=table_schema, key=[key_field]) as merge:
            table = merge.table
            expected_loader = _IDENTIFIER_BULK_LOADERS.get(engine_name)
            # The Python CI matrix deliberately includes environments without pyarrow.
            if not _bulk_load._has_pyarrow() and (engine_name == 'duckdb' or (
                expected_loader == '_postgres_copy' and sys.version_info < (3, 12)
            )):
                expected_loader = None
            calls = []

            def spy(obj, name):
                original = getattr(obj, name)

                def wrapped(*args, **kwargs):
                    result = original(*args, **kwargs)
                    calls.append(name)
                    return result

                monkeypatch.setattr(obj, name, wrapped)

            if engine_name == 'clickhouse':
                if path == 'native':
                    monkeypatch.setattr(sys.modules['dbmerge.clickhouse'], 'pa', None)
                expected_loader = 'insert_arrow' if path == 'arrow' else 'insert'
                spy(merge.client, expected_loader)
            elif expected_loader:
                spy(_bulk_load, expected_loader)

            if path != 'generic' and expected_loader:
                def unexpected_fallback(*args, **kwargs):
                    pytest.fail('Special identifiers must not cause a fallback to ordinary INSERT')

                monkeypatch.setattr(merge, '_insert_rows_to_temp', unexpected_fallback)
            else:
                spy(merge, '_insert_rows_to_temp')

            merge.exec(bulk_load=path != 'generic', chunk_size=1)
            if path != 'generic' and expected_loader:
                assert calls == [expected_loader] * (2 if engine_name == 'clickhouse' else 1)
            else:
                assert calls == ['_insert_rows_to_temp'] * 2
            columns = [table.c[name] for name in (key_field, *fields)]
            with engine.connect() as conn:
                assert conn.execute(select(*columns).order_by(columns[0])).all() == [
                    tuple(row.values()) for row in data
                ]
    finally:
        target = Table(table_name, MetaData(), schema=table_schema)
        if dialect == 'cockroachdb':
            # Keep the DROP alone in its transaction under READ COMMITTED.
            with engine.begin() as conn:
                conn.execute(schema.DropTable(target, if_exists=True))
        else:
            target.drop(engine, checkfirst=True)


@pytest.mark.parametrize("type_of_data", ('list of dict', 'dict of list', 'pandas', 'polars'))
def test_clickhouse_without_pyarrow_stores_what_arrow_stores(type_of_data, monkeypatch):
    # Without pyarrow ClickHouse loads the staging table through the native protocol of the client. It must
    # store exactly what the Arrow load stores.
    if 'clickhouse' not in engines:
        pytest.skip('ClickHouse is not among the tested engines')
    engine = make_engine('clickhouse')
    prepare_and_clean_data(engine)
    data, data_types = _parity_data(type_of_data)
    with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', key=key, data_types=data_types) as merge:
        merge.exec()
    import sys
    monkeypatch.setattr(sys.modules['dbmerge.clickhouse'], 'pa', None)
    with dbmerge(engine=engine, data=data, table_name='Facts_bulk', schema='target', key=key, data_types=data_types) as merge:
        merge.exec()
    _assert_same_rows(engine, 'clickhouse', 'Arrow', 'native protocol')


@pytest.mark.parametrize("engine_name", list(engines))
def test_list_of_dict_rows_with_other_keys_are_refused(engine_name):
    # The columns of a list of dicts are those of its first row. A later row with an extra key would lose its
    # value, and one with a missing key would fail row by row but store NULL in a bulk load (DB-08).
    logger.debug(f'TEST LIST OF DICT ROWS WITH OTHER KEYS ARE REFUSED {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    first = {'Shop': '1', 'Product': 'a', 'Date': date(2025, 1, 1), 'Qty': 1}
    for second in ({**first, 'Shop': '2', 'Extra': 'lost'}, {'Shop': '2', 'Product': 'a', 'Date': date(2025, 1, 1)}):
        with pytest.raises(IncorrectDataError, match='Row 1'):
            with dbmerge(engine=engine, data=[first, second], table_name='Facts', schema='target', temp_schema='tmp',
                         key=key, data_types=data_types) as merge:
                merge.exec()


@pytest.mark.parametrize("engine_name", list(engines))
def test_pandas_duplicate_columns_are_refused(engine_name):
    # Two DataFrame columns of one name would end up as one column, losing the values of the other (DB-09).
    logger.debug(f'TEST PANDAS DUPLICATE COLUMNS ARE REFUSED {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    data = pd.DataFrame([['1', 'a', date(2025, 1, 1), 1, 2]], columns=['Shop', 'Product', 'Date', 'Qty', 'Qty'])
    with pytest.raises(IncorrectDataError, match='Qty'):
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     key=key, data_types=data_types) as merge:
            merge.exec()


@pytest.mark.parametrize("engine_name", list(engines))
def test_computed_target_column_is_not_written(engine_name):
    # A column the target computes itself (DB-07). Merged from a source table built like the target, it is
    # left out and computed by the target; brought in "data", it is refused before anything is written.
    if engine_name == 'clickhouse':
        pytest.skip('ClickHouse computes MATERIALIZED and ALIAS columns, which SQLAlchemy Computed does not create')
    if engine_name == 'duckdb':
        pytest.skip('DuckDB does not tell a generated column from a default in its catalog')
    logger.debug(f'TEST COMPUTED TARGET COLUMN IS NOT WRITTEN {engine_name}')
    engine = make_engine(engine_name)
    schema = None if engine.dialect.name == 'sqlite' else 'target'
    metadata = MetaData()
    computed_options = {'persisted': True}
    if hook := dialect_hook(engine.dialect.name, 'computed_column_options'):
        computed_options = hook()
    source, target = [Table(name, metadata, Column('id', Integer, primary_key=True, autoincrement=False),
                            Column('a', Integer), Column('doubled', Integer, Computed('a * 2', **computed_options)),
                            schema=schema)
                      for name in ('Generated_source', 'Generated')]
    # One table per transaction: CockroachDB refuses two schema changes in one under READ COMMITTED.
    for table in (source, target):
        drop_table_if_exists(engine, table.name, schema=schema)
        table.create(engine)
    try:
        with engine.begin() as conn:
            conn.execute(source.insert(), [{'id': 1, 'a': 3}])
        with dbmerge(engine=engine, source_table_name='Generated_source', source_schema=schema,
                     table_name='Generated', schema=schema, temp_schema='tmp') as merge:
            result = merge.exec()
        assert result.inserted_row_count == 1
        with engine.connect() as conn:
            assert tuple(conn.execute(select(target.c['a'], target.c['doubled'])).one()) == (3, 6)
        with pytest.raises(IncorrectParameter, match='doubled'):
            with dbmerge(engine=engine, data=[{'id': 1, 'a': 4, 'doubled': 8}], table_name='Generated',
                         schema=schema, temp_schema='tmp') as merge:
                merge.exec()
    finally:
        for table in (source, target):
            drop_table_if_exists(engine, table.name, schema=schema)


@pytest.mark.parametrize("engine_name", list(engines))
def test_failed_cleanup_keeps_the_error_and_closes(engine_name, caplog):
    # A staging table that can not be dropped must neither hide the error of the merge nor leave the
    # connection open (DB-12). Warn only if the staging table can outlive the session.
    logger.debug(f'TEST FAILED CLEANUP KEEPS THE ERROR AND CLOSES {engine_name}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    data = [{'Shop': '1', 'Product': 'a', 'Date': date(2025, 1, 1), 'Qty': 1}]

    def failing_drop(merge):
        real_drop = merge._drop_temp_table
        def drop():
            real_drop()     # the table really goes, so no test leaves one behind
            raise RuntimeError('cleanup failed')
        merge._drop_temp_table = drop

    with pytest.raises(RuntimeError, match='merge failed'):
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     key=key, data_types=data_types) as merge:
            failing_drop(merge)
            def failing_load():
                raise RuntimeError('merge failed')
            merge._insert_data_to_temp = failing_load
            merge.exec()
    assert merge.conn.closed and merge.merge_finished

    caplog.clear()
    with caplog.at_level(logging.WARNING, logger='dbmerge'):
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', temp_schema='tmp',
                     key=key, data_types=data_types) as merge:
            session_temporary = (merge.dialect_name in ('postgresql', 'mariadb', 'sqlite', 'duckdb')
                                 or getattr(engine.dialect, 'is_mariadb', False)
                                 or (engine_name == 'clickhouse' and merge.temp_table.schema is None))
            failing_drop(merge)
            result = merge.exec()
    assert result.inserted_row_count == 1
    assert merge.conn.closed and merge.merge_finished
    assert any('Could not drop the staging table' in r.getMessage() for r in caplog.records) == (not session_temporary)


def test_exceptions_are_exported_from_the_package_root():
    import dbmerge as package
    from dbmerge.dbmerge import IncorrectParameter as old_path
    assert package.IncorrectParameter is old_path
    exported = {'IncorrectParameter', 'IncorrectDataError', 'NoKeyError', 'TableNotFoundError', 'TempTableAlreadyExists'}
    assert exported <= set(package.__all__) and all(hasattr(package, name) for name in exported)


def test_clickhouse_condition_takes_a_datetime_as_its_moment():
    # A datetime in a condition is compared as the moment it names: with its microseconds against a DateTime64,
    # with its fraction against a DateTime of whole seconds (which ClickHouse 24.8 and older refuse to compare
    # with text that has a fraction), and as a moment against a column of a time zone of its own (which reads
    # text in its own zone, not in the zone of the server the client writes the text in). A list of values
    # longer than max_query_size goes through too.
    if 'clickhouse' not in engines:
        pytest.skip('ClickHouse is not among the tested engines')
    engine = make_engine('clickhouse')
    prepare_and_clean_data(engine)

    def deleted(condition):
        with engine.connect() as conn:
            conn.exec_driver_sql('DROP TABLE IF EXISTS target.Facts')
            conn.exec_driver_sql("CREATE TABLE target.Facts (id Int32, sec DateTime, micro DateTime64(6), "
                                 "utc DateTime64(6, 'UTC')) ENGINE = ReplacingMergeTree ORDER BY id")
            conn.exec_driver_sql("INSERT INTO target.Facts VALUES "
                                 "(0, '2025-01-01 12:00:00', '2025-01-01 12:00:00.000000', '2025-01-01 12:00:00.000000'), "
                                 "(1, '2025-01-01 12:00:01', '2025-01-01 12:00:00.000001', '2025-01-01 12:00:00.000001'), "
                                 "(2, '2025-01-01 12:00:02', '2025-01-01 12:00:00.000002', '2025-01-01 12:00:00.000002')")
        with dbmerge(engine=engine, data=[], table_name='Facts', schema='target', delete_mode='delete') as merge:
            merge.exec(delete_condition=condition(merge.table.c))
        with engine.connect() as conn:
            left = [row[0] for row in conn.exec_driver_sql('SELECT id FROM target.Facts ORDER BY id')]
        return merge.deleted_row_count, left

    assert deleted(lambda c: c['sec'] >= datetime(2025, 1, 1, 12, 0, 0, 500000)) == (2, [0])
    assert deleted(lambda c: c['micro'] > datetime(2025, 1, 1, 12, 0, 0, 1)) == (1, [0, 1])
    assert deleted(lambda c: c['utc'] == datetime(2025, 1, 1, 12, 0, 0, 1, tzinfo=timezone.utc)) == (1, [0, 2])
    moscow = timezone(timedelta(hours=3))
    assert deleted(lambda c: c['utc'] == datetime(2025, 1, 1, 15, 0, 0, 2, tzinfo=moscow)) == (1, [0, 1])
    assert deleted(lambda c: c['id'].in_(list(range(-60_000, 0)) + [0, 2])) == (2, [1])


@pytest.mark.parametrize("type_of_data", ('list of dict', 'dict of list', 'pandas'))
def test_clickhouse_reports_column_and_row_of_a_bad_value(type_of_data):
    # ClickHouse loads in bulk only, through Arrow. Arrow names neither the column nor the row of a value it
    # can not take, so dbmerge finds them for the error.
    if 'clickhouse' not in engines:
        pytest.skip('ClickHouse is not among the tested engines')
    engine = make_engine('clickhouse')
    prepare_and_clean_data(engine)
    data = [{'id': i, 'amount_x': i} for i in range(999)] + [{'id': 999, 'amount_x': 'bad text'}]
    if type_of_data == 'dict of list':
        data = {k: [d[k] for d in data] for k in data[0]}
    elif type_of_data == 'pandas':
        data = pd.DataFrame(data)
    with pytest.raises(IncorrectDataError, match=r'Column "amount_x", row 999: .*bad text'):
        with dbmerge(engine=engine, data=data, table_name='Facts', schema='target', key=['id'],
                     data_types={'amount_x': types.BigInteger()}) as merge:
            merge.exec(chunk_size=600)      # the bad row lands in the second chunk: the row number is not per chunk


def _attach_postgresql():
    """
    The PostgreSQL of the tests attached to ClickHouse as the database dbmerge_pg (its schema "source"), the
    likely source of source_table_name on ClickHouse. ClickHouse reaches PostgreSQL itself, at an address that
    may differ from the one the tests use - in CI they are separate containers - so
    DBMERGE_TEST_CLICKHOUSE_POSTGRES gives it as host:port. Returns the engines of ClickHouse and of that
    PostgreSQL.
    """
    from sqlalchemy.engine import make_url
    address = os.environ.get('DBMERGE_TEST_CLICKHOUSE_POSTGRES')
    if 'clickhouse' not in engines or not address:
        pytest.skip('needs ClickHouse and DBMERGE_TEST_CLICKHOUSE_POSTGRES, the address of PostgreSQL for ClickHouse')
    engine = make_engine('clickhouse')
    url = make_url(all_engine_urls['postgres'])
    pg = create_engine(url)
    _made_engines.append(pg)
    try:
        with pg.begin() as conn:
            conn.exec_driver_sql('CREATE SCHEMA IF NOT EXISTS source')
    except Exception as e:
        pytest.skip(f'PostgreSQL is not available: {e}')
    with engine.connect() as conn:
        conn.exec_driver_sql('DROP DATABASE IF EXISTS dbmerge_pg')
        conn.exec_driver_sql(f"CREATE DATABASE dbmerge_pg ENGINE = PostgreSQL('{address}', '{url.database}', "
                             f"'{url.username}', '{url.password}', 'source')")
    return engine, pg


def _detach_postgresql(engine, pg, table_name):
    with engine.connect() as conn:
        conn.exec_driver_sql('DROP DATABASE IF EXISTS dbmerge_pg')
    with pg.begin() as conn:
        conn.exec_driver_sql(f'DROP TABLE IF EXISTS source.{table_name}')


def _same_as_source(engine, table_name):
    """The target table, read as it is now (FINAL), holds what ClickHouse reads from the PostgreSQL table."""
    with engine.connect() as conn:
        source = conn.exec_driver_sql(f'SELECT * FROM dbmerge_pg.{table_name} ORDER BY 1, 2, 3').all()
        target = conn.exec_driver_sql('SELECT * FROM target.Facts FINAL ORDER BY 1, 2, 3').all()
    return [tuple(r) for r in source] == [tuple(r) for r in target]


def test_clickhouse_linked_postgresql_types():
    # A ClickHouse table filled from a PostgreSQL table of many types through the PostgreSQL database engine.
    # The target takes the types ClickHouse reads them as - but a key column that is nullable in PostgreSQL is
    # made not nullable, as ORDER BY wants - and a second merge of the same data must find nothing to change.
    engine, pg = _attach_postgresql()
    prepare_and_clean_data(engine)
    with pg.begin() as conn:
        conn.exec_driver_sql('DROP TABLE IF EXISTS source.ch_types')
        conn.exec_driver_sql("""CREATE TABLE source.ch_types (id integer, s text, v varchar(10), c char(3), i2 smallint,
            i8 bigint, n numeric(12,2), nn numeric, d double precision, r real, f boolean, dt date, ts timestamp(6),
            tz timestamptz, t time, u uuid, j jsonb, by bytea, arr integer[], tarr text[])""")
        conn.exec_driver_sql("""INSERT INTO source.ch_types VALUES
            (1, 'text "quoted", with a comma', 'ünïcödé', 'ab', -32768, 9223372036854775807, 1234567890.12,
             0.1234567890123, 1.5e300, 1.25, true, '1900-01-01', '2025-06-01 12:34:56.123456', '2025-06-01 12:00+03',
             '13:45:00', '12345678-1234-4678-9234-567812345678', '{"a": [1, null]}', '\\x00ff', '{1,2,NULL}', '{"x","y"}'),
            (2, '', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL),
            (3, 'gone soon', NULL, NULL, 0, 0, 0, 0, 0, 0, false, '2299-12-31', NULL, NULL, NULL, NULL, 'null', NULL, '{}', '{}')""")
    try:
        def merge(**kw):
            with dbmerge(engine=engine, source_table_name='ch_types', source_schema='dbmerge_pg',
                         table_name='Facts', schema='target', **kw) as merge:
                result = merge.exec()
            return result.inserted_row_count, result.updated_row_count, result.deleted_row_count

        assert merge(key=['id']) == (3, 0, 0)
        with engine.connect() as conn:
            types = dict(conn.exec_driver_sql("SELECT name, type FROM system.columns WHERE database = 'dbmerge_pg' "
                                              "AND table = 'ch_types'").all())
            created = dict(conn.exec_driver_sql("SELECT name, type FROM system.columns WHERE database = 'target' "
                                                "AND table = 'Facts'").all())
        assert types['id'] == 'Nullable(Int32)' and created['id'] == 'Int32', (types['id'], created['id'])
        assert {c: t for c, t in created.items() if c != 'id'} == {c: t for c, t in types.items() if c != 'id'}

        assert merge(delete_mode='delete') == (0, 0, 0), 'the same data merged again must change nothing'

        with pg.begin() as conn:
            conn.exec_driver_sql("""UPDATE source.ch_types SET s = 'changed', v = NULL, i2 = 1, n = 2.5, nn = NULL,
                d = -0.0001, r = 2.5, f = false, dt = '2299-12-31', ts = '2025-06-01 12:34:56.123457', tz = NULL,
                u = '87654321-4321-4765-8321-876543218765', j = '{"a": [1, 2]}', by = '\\x01', arr = '{1,2}',
                tarr = '{}' WHERE id = 1""")
            conn.exec_driver_sql("UPDATE source.ch_types SET s = NULL, arr = '{7}' WHERE id = 2")
            conn.exec_driver_sql("DELETE FROM source.ch_types WHERE id = 3")
            conn.exec_driver_sql("INSERT INTO source.ch_types (id, s) VALUES (4, 'new')")
        assert merge(delete_mode='delete') == (1, 2, 1)
        assert _same_as_source(engine, 'ch_types')
        assert merge(delete_mode='delete') == (0, 0, 0), 'the same data merged again must change nothing'
    finally:
        _detach_postgresql(engine, pg, 'ch_types')


def test_clickhouse_linked_postgresql_sample_data():
    # A ClickHouse table kept in step with a PostgreSQL table through the PostgreSQL database engine: every merge
    # of ClickHouse must count what the merge of the same change into PostgreSQL counted, and leave the same rows.
    engine, pg = _attach_postgresql()
    prepare_and_clean_data(engine)
    drop_table_if_exists(pg, 'ch_facts', schema='source')

    def into_postgresql(data, **kw):
        with dbmerge(engine=pg, data=data, table_name='ch_facts', schema='source', key=key,
                     data_types=data_types, **kw) as merge:
            result = merge.exec()
        return result.inserted_row_count, result.updated_row_count, result.deleted_row_count

    try:
        assert into_postgresql(get_data(limit=50000)) == (50000, 0, 0)
        with dbmerge(engine=engine, source_table_name='ch_facts', source_schema='dbmerge_pg',
                     table_name='Facts', schema='target', key=key) as merge:
            assert merge.exec().inserted_row_count == 50000
        assert _same_as_source(engine, 'ch_facts')

        # inserts, updates and deletes at once: get_modified_data changes prices, adds rows and leaves some out
        changed = into_postgresql(get_modified_data(limit=50000), delete_mode='delete')
        assert all(changed), changed
        with dbmerge(engine=engine, source_table_name='ch_facts', source_schema='dbmerge_pg',
                     table_name='Facts', schema='target', delete_mode='delete') as merge:
            result = merge.exec()
        assert (result.inserted_row_count, result.updated_row_count, result.deleted_row_count) == changed
        assert _same_as_source(engine, 'ch_facts')

        # a merge of a part only: one shop leaves PostgreSQL, and the scoped merge removes just that shop
        with pg.begin() as conn:
            removed = conn.exec_driver_sql('DELETE FROM source.ch_facts WHERE "Shop" = \'Shop1\'').rowcount
        with dbmerge(engine=engine, source_table_name='ch_facts', source_schema='dbmerge_pg',
                     table_name='Facts', schema='target', delete_mode='delete') as merge:
            result = merge.exec(source_condition=merge.source_table.c['Shop'].in_(['Shop1', 'Shop2']),
                                delete_condition=merge.table.c['Shop'].in_(['Shop1', 'Shop2']))
        assert (result.inserted_row_count, result.updated_row_count, result.deleted_row_count) == (0, 0, removed)
        assert removed > 0 and _same_as_source(engine, 'ch_facts')
    finally:
        _detach_postgresql(engine, pg, 'ch_facts')


def test_clickhouse_linked_postgresql_view_merged_since_the_last_run():
    # The rows of a PostgreSQL view changed since the last run, merged into ClickHouse. A view of the attached
    # database is a source like its tables, though system.tables lists only the tables. The changed rows are
    # picked by an IN over a subquery, which ClickHouse does not send to PostgreSQL: it would read the whole
    # view and filter it itself. Here the rows left out of the run fail to be read at all (a division by zero
    # in the view, of a value PostgreSQL can not fold at planning), so the merge fails unless only the changed
    # rows are read. The bound of the window is one microsecond after a change, which must stay out of the run.
    engine, pg = _attach_postgresql()
    prepare_and_clean_data(engine)
    with pg.begin() as conn:
        conn.exec_driver_sql('DROP VIEW IF EXISTS source.ch_window_view')
        conn.exec_driver_sql('DROP TABLE IF EXISTS source.ch_window')
        conn.exec_driver_sql('CREATE TABLE source.ch_window (id integer PRIMARY KEY, qty numeric, '
                             'unreadable boolean NOT NULL DEFAULT false, changed_on timestamp NOT NULL)')
        conn.exec_driver_sql("INSERT INTO source.ch_window (id, qty, changed_on) "
                             "SELECT g, g, '2025-01-01 00:00:00' FROM generate_series(1, 1000) g")
        conn.exec_driver_sql('CREATE VIEW source.ch_window_view AS SELECT id, '
                             'CASE WHEN unreadable THEN qty / (id - id) ELSE qty * 2 END AS qty, changed_on '
                             'FROM source.ch_window')
    try:
        def merge(condition=None):
            with dbmerge(engine=engine, source_table_name='ch_window_view', source_schema='dbmerge_pg',
                         table_name='Facts', schema='target', key=['id']) as merge:
                result = merge.exec(source_condition=condition(merge.source_table) if condition else None)
            return result.total_row_count, result.inserted_row_count, result.updated_row_count

        assert merge() == (1000, 1000, 0)

        last_run = datetime(2025, 1, 1, 0, 0, 0, 1)
        with pg.begin() as conn:
            conn.exec_driver_sql("UPDATE source.ch_window SET qty = qty + 1, "
                                 "changed_on = '2025-01-01 00:00:00.000002' WHERE id <= 3")
            conn.exec_driver_sql("UPDATE source.ch_window SET qty = qty + 1, "
                                 "changed_on = '2025-01-01 00:00:00.000001' WHERE id = 4")
            conn.exec_driver_sql('UPDATE source.ch_window SET unreadable = true WHERE id > 4')

        def changed(view):
            return view.c['id'].in_(select(view.c['id']).where(view.c['changed_on'] > last_run))
        assert merge(changed) == (3, 0, 3)
        with engine.connect() as conn:
            qty = dict(conn.exec_driver_sql('SELECT id, qty FROM target.Facts FINAL WHERE id <= 5').all())
        assert qty == {1: 4, 2: 6, 3: 8, 4: 8, 5: 10}, 'id 4 changed at the bound of the window, not after it'

        # A NOT IN goes to PostgreSQL as well, without the NULLs of its subquery: PostgreSQL passes no row for a
        # NOT IN whose list holds a NULL, while ClickHouse skips the NULL. The change of id 4, left out of the
        # window above, comes now.
        table = Table('ch_window', MetaData(), Column('id', Integer), Column('unreadable', types.Boolean),
                      schema='dbmerge_pg')
        unreadable = select(case((table.c['unreadable'], table.c['id'])))
        assert merge(lambda view: view.c['id'].not_in(unreadable)) == (4, 0, 1)
    finally:
        with pg.begin() as conn:
            conn.exec_driver_sql('DROP VIEW IF EXISTS source.ch_window_view')
        _detach_postgresql(engine, pg, 'ch_window')


# The engines that load the staging table with COPY.
POSTGRES_FAMILY = [e for e in engines if e.startswith(('postgres', 'cockroachdb'))]


def _spy_on_copy(monkeypatch):
    """The SQL of every COPY the bulk loader runs: no fall back message in the log does not prove COPY ran."""
    # imported lazily by dbmerge, so it may not be loaded yet. Not "import dbmerge._bulk_load": that would
    # bind the name dbmerge in the calling function to the package, not to the class.
    from dbmerge import _bulk_load
    calls = []
    real_copy = _bulk_load._copy

    def copy(merge, sql, data):
        calls.append(sql)
        return real_copy(merge, sql, data)
    monkeypatch.setattr(_bulk_load, '_copy', copy)
    return calls


@pytest.mark.parametrize("engine_name", [e for e in engines if e != 'clickhouse'])
def test_bulk_load_reports_the_original_error(engine_name):
    # A value the bulk load refuses must surface as the same SQLAlchemy exception the row by row INSERT
    # raises. COPY writes past SQLAlchemy, so its error could turn into "current transaction is aborted" from
    # the DROP of the staging table that runs after it. fast_executemany of pyodbc may have stored the rows
    # before the bad one, so the row by row retry could fail on the primary key of the staging table instead.
    # The bad value comes last in a chunk of 1000. A naive datetime column makes the COPY loader ask for the
    # session time zone first (except on pg8000), which opens the transaction another way, so both are tried.
    # (ClickHouse always loads in bulk, there is nothing to compare with. A value Arrow can not put in an
    # integer column goes row by row on DuckDB.)
    logger.debug(f'TEST BULK LOAD REPORTS THE ORIGINAL ERROR {engine_name}')
    engine = make_engine(engine_name)
    if engine.dialect.name == 'sqlite':
        pytest.skip('SQLite stores text in an integer column, so there is no error to compare')
    for with_naive_datetime in (False, True):
        for commit_all_steps in (True, False):
            rows = [{'id': i, 'value': i} for i in range(999)] + [{'id': 999, 'value': 'not a number'}]
            if with_naive_datetime:
                rows = [{**row, 'Stamp': datetime(2025, 1, 1, 12, 0)} for row in rows]
            errors = {}
            for bulk_load in (False, True):
                drop_table_if_exists(engine, 'BadData', schema='target')
                with pytest.raises(DBAPIError) as info:
                    with dbmerge(engine=engine, data=rows, table_name='BadData',
                                 schema='target', temp_schema='tmp', key=['id'],
                                 data_types={'value': types.BigInteger()}) as merge:
                        merge.exec(bulk_load=bulk_load, commit_all_steps=commit_all_steps)
                errors[bulk_load] = info.value
            case = f'naive datetime: {with_naive_datetime}, commit_all_steps: {commit_all_steps}'
            assert type(errors[True]) is type(errors[False]), (case, type(errors[False]), type(errors[True]))
            assert 'PRIMARY KEY' not in str(errors[True]).upper(), (case, str(errors[True]))
            if engine_name in POSTGRES_FAMILY:
                assert 'not a number' in str(errors[True]), (case, str(errors[True]))
    drop_table_if_exists(engine, 'BadData', schema='target')


@pytest.mark.parametrize("engine_name,type_of_data", [(engine_name, type_of_data)
                                                     for engine_name in POSTGRES_FAMILY
                                                     for type_of_data in ('list of dict', 'dict of list', 'pandas', 'polars')])
def test_bulk_load_without_pyarrow_stores_what_row_by_row_stores(engine_name, type_of_data, monkeypatch):
    # Without pyarrow the CSV for COPY is written by the csv module (Python 3.12+). CI always has pyarrow,
    # so this path is covered only here.
    if sys.version_info < (3, 12):
        pytest.skip('without pyarrow, COPY needs the csv module of Python 3.12+')
    from dbmerge import _bulk_load
    monkeypatch.setattr(_bulk_load, '_has_pyarrow', lambda: False)
    copies = _spy_on_copy(monkeypatch)
    logger.debug(f'TEST BULK LOAD WITHOUT PYARROW STORES WHAT ROW BY ROW STORES {engine_name} {type_of_data}')
    engine = make_engine(engine_name)
    prepare_and_clean_data(engine)
    data, data_types = _parity_data(type_of_data, True)
    for table_name, bulk_load in (('Facts', False), ('Facts_bulk', True)):
        with dbmerge(engine=engine, data=data, table_name=table_name, schema='target', temp_schema='tmp',
                     key=key, data_types=data_types) as merge:
            merge.exec(bulk_load=bulk_load)
    assert copies, 'the staging table was not loaded with COPY'
    _assert_same_rows(engine, engine_name, 'row by row', 'bulk without pyarrow')


@pytest.mark.parametrize("engine_name,with_pyarrow", [(engine_name, with_pyarrow)
                                                     for engine_name in POSTGRES_FAMILY
                                                     for with_pyarrow in (True, False)])
def test_json_goes_through_copy(engine_name, with_pyarrow, monkeypatch):
    # JSON must go through COPY rather than fall back to row by row, and be stored as the row by row INSERT
    # stores it, JSON null and SQL NULL apart. With SQLAlchemy 2.1 and psycopg 3, JSON has no bind processor
    # at all - the driver adapts it itself - so dbmerge has to serialize it for the CSV on its own.
    from dbmerge import _bulk_load
    from sqlalchemy import null
    from sqlalchemy.dialects.postgresql import JSONB
    if with_pyarrow and importlib.util.find_spec('pyarrow') is None:
        pytest.skip('pyarrow is not installed')
    if not with_pyarrow:
        if sys.version_info < (3, 12):
            pytest.skip('without pyarrow, COPY needs the csv module of Python 3.12+')
        monkeypatch.setattr(_bulk_load, '_has_pyarrow', lambda: False)
    copies = _spy_on_copy(monkeypatch)
    engine = make_engine(engine_name)
    values = [{'a': 1, 'list': [1, None], 'text': 'x"y'}, [1, 'two'], {}, 'text', 0, None, JSON.NULL, null()]
    data = [{'id': i, 'doc': value, 'doc_none_as_null': value} for i, value in enumerate(values)]
    data_types = {'doc': JSONB(), 'doc_none_as_null': JSONB(none_as_null=True)}
    stored = {}
    for table_name, bulk_load in (('JsonRows', False), ('JsonBulk', True)):
        drop_table_if_exists(engine, table_name, schema='target')
        copies.clear()
        with dbmerge(engine=engine, data=data, table_name=table_name, schema='target', temp_schema='tmp',
                     key=['id'], data_types=data_types) as merge:
            merge.exec(bulk_load=bulk_load)
        assert bool(copies) == bulk_load, f'COPY calls with bulk_load={bulk_load}: {len(copies)}'
        tbl = Table(table_name, MetaData(), autoload_with=engine, schema='target')
        with engine.connect() as conn:
            stored[bulk_load] = conn.execute(select(
                tbl.c['id'], cast(tbl.c['doc'], String), tbl.c['doc'].is_(None),
                cast(tbl.c['doc_none_as_null'], String), tbl.c['doc_none_as_null'].is_(None)).order_by(tbl.c['id'])).all()
        drop_table_if_exists(engine, table_name, schema='target')
    assert stored[True] == stored[False], (stored[False], stored[True])


if __name__ == '__main__':

    test_date_range_with_delete_mark('cockroachdb','list of dict')
