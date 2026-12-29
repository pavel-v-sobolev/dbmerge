"""Real READ COMMITTED conflicts; never assume a worker is blocked after a sleep."""
from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
import time
from uuid import uuid4

import pytest
from sqlalchemy import event, func, select, text, update
from sqlalchemy.engine import make_url

from conftest import engines, make_engine
from dbmerge import DBMerge, IncorrectParameter, LeaseLost, MergeTracker


@pytest.fixture(params=[k for k, url in engines.items() if make_url(url).get_backend_name() == 'postgresql'])
def pg(request):
    engine = make_engine(request.param)
    with MergeTracker(engine, table_name='journal_' + uuid4().hex[:12]) as tracker:
        yield engine, tracker
    tracker.table.drop(engine)


def _wait_for_block(conn, worker):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        if worker.done():
            pytest.fail(f'Expected a blocked writer, got {worker.result()}')
        # The blocker keeps its transaction open. Refresh its statistics snapshot
        # so a backend connected after the first poll is visible too.
        conn.execute(text('SELECT pg_stat_clear_snapshot()'))
        if conn.scalar(text('SELECT EXISTS (SELECT FROM pg_stat_activity '
                            'WHERE pg_backend_pid() = ANY(pg_blocking_pids(pid)))')):
            return
        time.sleep(.01)
    pytest.fail('Writer did not block')


@pytest.mark.parametrize('case', ['version', 'allowed', 'force', 'border', 'mark', 'delete'])
def test_recheck_target_after_wait(pg, case):
    engine, tracker = pg
    name = 'target_' + uuid4().hex[:12]
    options = dict(engine=engine, table_name=name, key=['id'], merged_on_field='stamp')
    with DBMerge(**options, data=[dict(id=1, qty=5)], delete_mark_field='deleted') as seed:
        seed.exec()
        table = seed.table
    with engine.begin() as conn:
        conn.execute(update(table).values(stamp=func.now() - timedelta(days=1)))
    mode = case if case in ('mark', 'delete') else 'no'

    def writer():
        data = [dict(id=2 if mode != 'no' else 1, qty=7)]
        with DBMerge(**options, data=data, delete_mode=mode, tracker=tracker,
                     delete_mark_field='deleted' if mode == 'mark' else None,
                     force_update=case == 'force', use_safe_border=case == 'border',
                     returning='keys') as merge:
            if mode != 'no':
                return merge.exec(delete_condition=merge.table.c.qty < 7)
            if case == 'border':
                return merge.exec()
            return merge.exec(update_condition=merge.table.c.qty < merge.temp_table.c.qty)

    try:
        with ThreadPoolExecutor(1) as pool, engine.connect() as conn:
            with conn.begin():
                conn.execute(update(table).values(qty=6 if case == 'allowed' else 9,
                                                  stamp=func.now() + timedelta(days=1)))
                worker = pool.submit(writer)
                _wait_for_block(conn, worker)
            result = worker.result(timeout=10)
            assert result.updated_row_count == int(case == 'allowed')
            assert result.changes.updated == ([{'id': 1}] if case == 'allowed' else [])
            assert result.deleted_row_count == 0
            row = conn.execute(select(table).where(table.c.id == 1)).one()
            assert row.qty == (7 if case == 'allowed' else 9)
            assert not row.deleted
    finally:
        table.drop(engine)


def test_successor_before_commit_rolls_back_writer(pg, monkeypatch):
    engine, tracker = pg
    lease = tracker._get_lease()
    monkeypatch.setattr(lease, '_ensure_heartbeat', lambda: None)
    name = 'target_' + uuid4().hex[:12]
    with DBMerge(engine, name, [dict(id=1, qty=1)], key=['id']) as seed:
        seed.exec()
        table = seed.table
    try:
        with MergeTracker(engine, table_name=tracker.table.name) as other:
            successor = other._get_lease()
            with pytest.raises(LeaseLost, match='before committing'), tracker.lease(name) as handle:
                with DBMerge(engine, name, [dict(id=1, qty=2)], commit_all_steps=False) as merge:
                    commit = merge._commit_target_changes

                    def take_over():
                        assert merge.conn.scalar(select(table.c.qty)) == 2
                        with engine.begin() as conn:
                            conn.execute(update(tracker.table).where(lease._row_condition(name))
                                         .values(heartbeat_at=func.now() - timedelta(days=1)))
                        assert successor.acquire(name)
                        commit()

                    monkeypatch.setattr(merge, '_commit_target_changes', take_over)
                    tracker.exec_merge(merge, lease_handle=handle)
            assert successor.still_mine(name)
            with engine.connect() as conn:
                assert conn.scalar(select(table.c.qty)) == 1
    finally:
        table.drop(engine)


def test_local_lease_rejects_autocommit(pg):
    engine, tracker = pg
    with tracker.lease('auto') as handle, engine.connect() as conn:
        conn.execution_options(isolation_level='AUTOCOMMIT')
        with DBMerge(con=conn, table_name='auto_target', data=[dict(id=1)], key=['id']) as merge:
            with pytest.raises(IncorrectParameter, match='AUTOCOMMIT'):
                tracker.exec_merge(merge, lease_handle=handle)
        assert conn.scalar(select(merge.table.c.id)) is None
        merge.table.drop(conn)


@pytest.mark.parametrize('method', ['progress', 'renew'])
@pytest.mark.parametrize('delay', ['before_sql', 'row_lock'])
def test_expiry_during_renewal(pg, monkeypatch, method, delay):
    engine, tracker = pg
    lease = tracker._get_lease()
    monkeypatch.setattr(lease, '_ensure_heartbeat', lambda: None)
    name = 'slow'
    lease.ensure(name)
    handle = lease.acquire_handle(name)
    table = tracker.table

    def attempt():
        if method == 'renew':
            return lease.renew(name)
        with pytest.raises(LeaseLost), engine.begin() as conn:
            handle.guard_progress(conn)
        return False

    def expire():
        with engine.connect() as observer:
            deadline = time.monotonic() + 4
            while observer.scalar(select(handle.sql_condition())):
                assert time.monotonic() < deadline
                time.sleep(.02)

    def pause(conn, cursor, sql, *args):
        if sql.startswith('UPDATE'):
            expire()

    with engine.begin() as conn:
        conn.execute(update(table).where(lease._row_condition(name)).values(
            heartbeat_at=func.clock_timestamp() - timedelta(seconds=lease.ttl - 1)))
    if delay == 'row_lock':
        with ThreadPoolExecutor(1) as pool, engine.connect() as conn:
            with conn.begin():
                conn.execute(select(table.c.id).where(lease._row_condition(name)).with_for_update())
                worker = pool.submit(attempt)
                _wait_for_block(conn, worker)
                assert conn.scalar(select(handle.sql_condition()))
                expire()
            assert not worker.result(timeout=5)
    else:
        target = lease.heartbeat_engine if method == 'renew' else engine
        event.listen(target, 'before_cursor_execute', pause)
        try:
            assert not attempt()
        finally:
            event.remove(target, 'before_cursor_execute', pause)
    assert not tracker.active_leases()
    with pytest.raises(LeaseLost):
        handle.check()