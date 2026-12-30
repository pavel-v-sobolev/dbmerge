import sqlite3
import uuid

import pytest
from sqlalchemy import create_engine, event, inspect
from sqlalchemy.engine import make_url
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.pool import NullPool

from conftest import engines, make_engine
from dbmerge import DBMerge, IncorrectParameter, MergeTracker


@pytest.fixture
def sqlite_engine(tmp_path):
    connect_args = ({'autocommit': sqlite3.LEGACY_TRANSACTION_CONTROL}
                    if hasattr(sqlite3, 'LEGACY_TRANSACTION_CONTROL') else {})
    engine = create_engine(f'sqlite:///{tmp_path / "connection.sqlite"}', poolclass=NullPool,
                           connect_args=connect_args)
    try:
        yield engine
    finally:
        engine.dispose()


def test_con_engine_and_legacy_calls(sqlite_engine):
    for i, args in enumerate(({'con': sqlite_engine}, {'engine': sqlite_engine}), start=1):
        with DBMerge(**args, table_name='target', key=['id'], data=[{'id': i}]) as merge:
            assert merge.exec().inserted_row_count == 1
        assert merge.conn.closed
    with DBMerge(sqlite_engine, 'target', [{'id': 3}]) as merge:
        assert merge.exec().inserted_row_count == 1
    with sqlite_engine.connect() as conn:
        assert conn.exec_driver_sql('SELECT id FROM target ORDER BY id').scalars().all() == [1, 2, 3]


@pytest.mark.parametrize('step_commits', [True, False])
def test_borrowed_idle_connection_uses_session_and_commits(sqlite_engine, step_commits):
    with sqlite_engine.connect() as conn:
        conn.exec_driver_sql('CREATE TEMPORARY TABLE incoming (id integer PRIMARY KEY, qty integer)')
        conn.exec_driver_sql('INSERT INTO incoming VALUES (1, 10), (2, 20)')
        conn.commit()
        with DBMerge(con=conn, table_name='target', source_table_name='incoming', key=['id']) as merge:
            stage = merge.temp_table.name
            assert merge.conn is conn
            commits = []

            @event.listens_for(conn, 'commit')
            def committed(connection):
                commits.append(connection)

            assert merge.exec(commit_all_steps=step_commits).inserted_row_count == 2
            # With no delete phase, step commits cover staging, update and insert.
            # Dropping staging adds one commit in either mode.
            assert commits == [conn] * (4 if step_commits else 2)
        assert not conn.closed and not conn.in_transaction()
        assert not inspect(conn).has_table(stage)
        assert conn.exec_driver_sql('SELECT count(*) FROM incoming').scalar_one() == 2
        with sqlite_engine.connect() as other:
            assert other.exec_driver_sql('SELECT count(*) FROM target').scalar_one() == 2


def test_borrowed_idle_connection_stays_usable_after_failure(sqlite_engine):
    with sqlite_engine.connect() as conn:
        with pytest.raises(IntegrityError):
            with DBMerge(con=conn, table_name='target', key=['id'], data=[{'id': 1}, {'id': 1}]) as merge:
                stage = merge.temp_table.name
                merge.exec(commit_all_steps=False)
        assert not conn.closed and not conn.in_transaction()
        assert not inspect(conn).has_table(stage)
        assert conn.exec_driver_sql('SELECT count(*) FROM target').scalar_one() == 0


def test_borrowed_idle_connection_can_track_committed_merge(sqlite_engine):
    with MergeTracker(sqlite_engine) as tracker, sqlite_engine.connect() as conn:
        with DBMerge(con=conn, table_name='target', key=['id'], data=[{'id': 1}], tracker=tracker) as merge:
            assert merge.exec(commit_all_steps=False).inserted_row_count == 1
            assert merge.tracking_record.changed
        assert not conn.closed and not conn.in_transaction()


def test_con_validation(sqlite_engine):
    kwargs = dict(table_name='target', key=['id'], data=[{'id': 1}])
    with pytest.raises(IncorrectParameter, match='exactly one'):
        DBMerge(**kwargs)
    with pytest.raises(IncorrectParameter, match='exactly one'):
        DBMerge(engine=sqlite_engine, con=sqlite_engine, **kwargs)
    with pytest.raises(IncorrectParameter, match='Engine or Connection'):
        DBMerge(con='sqlite://', **kwargs)
    conn = sqlite_engine.connect()
    conn.close()
    with pytest.raises(IncorrectParameter, match='open, valid'):
        DBMerge(con=conn, **kwargs)


@pytest.mark.parametrize('start', ['begin', 'select', 'autocommit'])
def test_sqlite_external_transaction_rejects_unsafe_modes(sqlite_engine, start):
    with sqlite_engine.connect() as conn:
        if start == 'select':
            conn.exec_driver_sql('SELECT 1')
        elif start == 'begin':
            conn.begin()
        else:
            conn.execution_options(isolation_level='AUTOCOMMIT')
            conn.exec_driver_sql('BEGIN')
        transaction = conn.get_transaction()
        with pytest.raises(IncorrectParameter, match='AUTOCOMMIT' if start == 'autocommit' else 'actual BEGIN'):
            DBMerge(con=conn, table_name='target', data=[{'id': 1}])
        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.get_nested_transaction() is None
        if start == 'autocommit':
            conn.exec_driver_sql('ROLLBACK')


@pytest.mark.parametrize('commit', [False, True])
def test_sqlite_external_transaction_leaves_commit_to_caller(sqlite_engine, commit):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE target (id integer PRIMARY KEY)')
    with sqlite_engine.connect() as conn:
        conn.exec_driver_sql('BEGIN')
        transaction = conn.get_transaction()
        # The merge is the first writer; explicit BEGIN must still enclose its savepoint.
        with pytest.raises(IncorrectParameter, match='commit_all_steps'):
            DBMerge(con=conn, table_name='target', data=[{'id': 1}], commit_all_steps=True)
        with DBMerge(con=conn, table_name='target', data=[{'id': 1}], commit_all_steps=False) as merge:
            stage = merge.temp_table.name
            assert merge.conn is conn
            with pytest.raises(IncorrectParameter, match='commit_all_steps'):
                merge.exec(commit_all_steps=True)
            assert merge.exec(commit_all_steps=False).inserted_row_count == 1
        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.get_nested_transaction() is None
        assert not inspect(conn).has_table(stage)
        conn.exec_driver_sql('INSERT INTO target VALUES (2)')
        with sqlite_engine.connect() as other:
            assert other.exec_driver_sql('SELECT count(*) FROM target').scalar_one() == 0
        (transaction.commit if commit else transaction.rollback)()
        assert not conn.closed
    with sqlite_engine.connect() as conn:
        assert conn.exec_driver_sql('SELECT id FROM target ORDER BY id').scalars().all() == (
            [1, 2] if commit else [])


@pytest.mark.skipif(not hasattr(sqlite3, 'LEGACY_TRANSACTION_CONTROL'), reason='requires Python 3.12+')
def test_sqlite_external_transaction_with_pep249_transaction_control(tmp_path):
    engine = create_engine(f'sqlite:///{tmp_path / "pep249.sqlite"}', connect_args={'autocommit': False})
    try:
        with engine.begin() as conn:
            conn.exec_driver_sql('CREATE TABLE target (id integer PRIMARY KEY)')
        with engine.connect() as conn:
            with conn.begin() as transaction:
                with DBMerge(con=conn, table_name='target', data=[{'id': 1}]) as merge:
                    assert merge.exec().inserted_row_count == 1
                assert transaction.is_active
                transaction.rollback()
        with engine.connect() as conn:
            assert conn.exec_driver_sql('SELECT count(*) FROM target').scalar_one() == 0
    finally:
        engine.dispose()


def test_sqlite_external_transaction_rollback_keeps_caller_work(sqlite_engine):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE target (id integer PRIMARY KEY, qty integer CHECK (qty > 0))')
    with sqlite_engine.begin() as conn:
        # In legacy mode, DML opens a real transaction even without an explicit SQL BEGIN.
        conn.exec_driver_sql('INSERT INTO target VALUES (1, 10)')
        transaction = conn.get_transaction()
        with pytest.raises(IncorrectParameter, match='existing target table'):
            DBMerge(con=conn, table_name='missing', key=['id'], data=[{'id': 1}])
        with pytest.raises(IncorrectParameter, match='add target columns'):
            DBMerge(con=conn, table_name='target', data=[{'id': 1, 'extra': 1}])
        assert not inspect(conn).has_table('missing')
        assert [c['name'] for c in inspect(conn).get_columns('target')] == ['id', 'qty']
        assert conn.get_nested_transaction() is None

        with DBMerge(con=conn, table_name='target', data=[{'id': 1, 'qty': 20}]) as merge:
            stage = merge.temp_table.name
            assert inspect(conn).has_table(stage)
        assert not inspect(conn).has_table(stage)
        assert conn.get_nested_transaction() is None

        with pytest.raises(IntegrityError):
            with DBMerge(con=conn, table_name='target',
                         data=[{'id': 1, 'qty': 20}, {'id': 2, 'qty': -1}]) as merge:
                stage = merge.temp_table.name
                merge.exec()
        assert not inspect(conn).has_table(stage)
        assert conn.get_nested_transaction() is None
        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.exec_driver_sql('SELECT id, qty FROM target').all() == [(1, 10)]


postgres_engines = [name for name, url in engines.items() if make_url(url).get_backend_name() == 'postgresql']


@pytest.mark.parametrize('engine_name', postgres_engines)
def test_postgresql_idle_connection_reuses_committed_temp_source(engine_name):
    engine = make_engine(engine_name)
    with engine.connect() as conn:
        conn.exec_driver_sql('CREATE TEMP TABLE incoming (id integer PRIMARY KEY) ON COMMIT PRESERVE ROWS')
        conn.exec_driver_sql('CREATE TEMP TABLE target (id integer PRIMARY KEY) ON COMMIT PRESERVE ROWS')
        conn.exec_driver_sql('INSERT INTO incoming VALUES (1)')
        conn.commit()
        with DBMerge(con=conn, table_name='target', source_table_name='incoming') as merge:
            assert merge.exec(commit_all_steps=False).inserted_row_count == 1
        assert not conn.closed and not conn.in_transaction()
        assert conn.exec_driver_sql('SELECT id FROM target').scalar_one() == 1


@pytest.mark.parametrize('engine_name', postgres_engines)
def test_external_transaction_rejects_autocommit(engine_name):
    engine = make_engine(engine_name)
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as conn:
        with conn.begin() as transaction:
            with pytest.raises(IncorrectParameter, match='AUTOCOMMIT'):
                DBMerge(con=conn, table_name='target', data=[{'id': 1}])
            assert conn.get_transaction() is transaction and transaction.is_active
            assert conn.get_nested_transaction() is None


@pytest.mark.parametrize('engine_name', postgres_engines)
@pytest.mark.parametrize('commit', [False, True])
def test_external_transaction_keeps_merge_and_neighbor_writes_together(engine_name, commit):
    engine = make_engine(engine_name)
    target = 'con_' + uuid.uuid4().hex[:12]
    with engine.begin() as conn:
        conn.exec_driver_sql(f'CREATE TABLE {target} (id integer PRIMARY KEY)')
    try:
        with engine.connect() as conn:
            transaction = conn.begin()
            conn.exec_driver_sql(f'INSERT INTO {target} VALUES (1)')
            conn.exec_driver_sql('CREATE TEMP TABLE incoming (id integer PRIMARY KEY) ON COMMIT DROP')
            conn.exec_driver_sql('INSERT INTO incoming VALUES (2)')
            with DBMerge(con=conn, table_name=target, source_table_name='incoming', commit_all_steps=False) as merge:
                stage = merge.temp_table.name
                assert merge.exec().inserted_row_count == 1
            assert conn.get_transaction() is transaction and transaction.is_active
            assert conn.get_nested_transaction() is None
            assert not inspect(conn).has_table(stage)
            with engine.connect() as other:
                assert other.exec_driver_sql(f'SELECT count(*) FROM {target}').scalar_one() == 0
            conn.exec_driver_sql(f'INSERT INTO {target} VALUES (3)')
            (transaction.commit if commit else transaction.rollback)()
            assert not conn.closed
        with engine.connect() as conn:
            assert conn.exec_driver_sql(f'SELECT id FROM {target} ORDER BY id').scalars().all() == (
                [1, 2, 3] if commit else [])
    finally:
        with engine.begin() as conn:
            conn.exec_driver_sql(f'DROP TABLE {target}')


@pytest.mark.parametrize('engine_name', postgres_engines)
def test_external_transaction_failure_and_validation_leave_caller_work(engine_name):
    engine = make_engine(engine_name)
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TEMP TABLE target (id integer PRIMARY KEY, qty integer CHECK (qty > 0)) ON COMMIT DROP')
        conn.exec_driver_sql('INSERT INTO target VALUES (1, 10)')
        transaction = conn.get_transaction()
        # A merge may not add target columns. Constructor failure releases its savepoint.
        with pytest.raises(IncorrectParameter, match='add target columns'):
            DBMerge(con=conn, table_name='target', data=[{'id': 1, 'extra': 1}])
        assert conn.get_nested_transaction() is None
        data = [{'id': 1, 'qty': 20}, {'id': 2, 'qty': -1}]
        with pytest.raises(IncorrectParameter, match='commit_all_steps'):
            DBMerge(con=conn, table_name='target', data=data, commit_all_steps=True)
        # Drivers don't all use the same DB-API exception subclass for CHECK violations.
        with pytest.raises(DBAPIError) as error:
            with DBMerge(con=conn, table_name='target', data=data) as merge:
                stage = merge.temp_table.name
                with pytest.raises(IncorrectParameter, match='commit_all_steps'):
                    merge.exec(commit_all_steps=True)
                merge.exec(commit_all_steps=False, bulk_load=False)
        original = error.value.orig
        if conn.dialect.driver == 'pg8000':
            sqlstate = original.args[0]['C']
        else:
            sqlstate = getattr(original, 'sqlstate', None) or original.pgcode
        assert sqlstate == '23514'
        assert conn.get_transaction() is transaction and transaction.is_active
        assert conn.get_nested_transaction() is None
        assert not inspect(conn).has_table(stage)
        assert conn.exec_driver_sql('SELECT id, qty FROM target').all() == [(1, 10)]


@pytest.mark.parametrize('engine_name', postgres_engines)
def test_external_transaction_rejects_tracking_without_starting_journal(engine_name, sqlite_engine, monkeypatch):
    engine = make_engine(engine_name)
    with MergeTracker(sqlite_engine) as tracker, engine.connect() as conn:
        conn.exec_driver_sql('CREATE TEMP TABLE target (id integer PRIMARY KEY) ON COMMIT DROP')
        assert conn.in_transaction()  # Autobegin, not an explicit begin().
        with pytest.raises(IncorrectParameter, match='tracker'):
            DBMerge(con=conn, table_name='target', data=[{'id': 1}], tracker=tracker)

        def unexpected(*args, **kwargs):
            pytest.fail('tracker must reject the merge before starting a journal entry')

        monkeypatch.setattr(tracker, 'exec', unexpected)
        with DBMerge(con=conn, table_name='target', data=[{'id': 1}]) as merge:
            stage = merge.temp_table.name
            with pytest.raises(IncorrectParameter, match='external transaction'):
                tracker.exec_merge(merge)
        assert conn.in_transaction() and conn.get_nested_transaction() is None
        assert not inspect(conn).has_table(stage)
        assert conn.exec_driver_sql('SELECT count(*) FROM target').scalar_one() == 0