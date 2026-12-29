from uuid import uuid4

import pytest
from sqlalchemy import Integer, MetaData, Table, create_engine, event, inspect, select
from sqlalchemy.schema import CreateSchema

from conftest import engines, make_engine
from dbmerge import DBMerge, IncorrectDataError, IncorrectParameter, NoKeyError, drop_table_if_exists


SIGNAL = dict(delete_mode='signal', delete_signal_field='remove_me')


@pytest.mark.parametrize('engine_name', list(engines))
@pytest.mark.parametrize('source', ['data', 'table', 'query', 'sql'])
def test_signal_merge(engine_name, source):
    engine = make_engine(engine_name)
    dialect = engine.dialect.name
    schema = 'target' if dialect in ('mysql', 'mariadb') else None
    target = 'sig_' + uuid4().hex[:10]
    incoming = target + '_src'
    baseline = [dict(id=id_, qty=10) for id_ in (1, 2, 3, 4)]
    changes = [dict(id=id_, qty=20, remove_me=flag) for id_, flag in
               [(1, True), (2, 1), (3, False), (5, None), (6, 1), (7, 0)]]
    try:
        if schema is not None:
            with engine.begin() as conn:
                conn.execute(CreateSchema(schema, if_not_exists=True))
        with DBMerge(engine, target, baseline, key=['id'], schema=schema) as merge:
            merge.exec()
        if source == 'data':
            kwargs = {'data': changes}
        else:
            staged = [dict(row, remove_me=None if row['remove_me'] is None else int(row['remove_me']))
                      for row in changes]
            with DBMerge(engine, incoming, staged, key=['id'], schema=schema,
                         data_types={'remove_me': Integer()}) as merge:
                merge.exec()
                source_table = merge.table
            if source == 'table':
                kwargs = dict(source_table_name=incoming, source_schema=schema)
            elif source == 'sql':
                sql = select(source_table).compile(dialect=engine.dialect)
                kwargs = dict(source_query=str(sql))
            else:
                kwargs = dict(source_query=select(source_table))
        with DBMerge(engine, target, schema=schema, **kwargs, **SIGNAL) as merge:
            assert 'remove_me' not in merge.table.c
            assert 'remove_me' in merge.temp_table.c
            result = merge.exec(delete_condition=merge.table.c.id != 2)
            table = merge.table
        assert (result.inserted_row_count, result.updated_row_count, result.deleted_row_count) == (2, 1, 1)
        assert not result.added_fields
        statement = select(table.c.id, table.c.qty).order_by(table.c.id)
        if dialect == 'clickhousedb':
            from clickhouse_connect.cc_sqlalchemy.sql import final

            statement = final(statement, table)
        with engine.connect() as conn:
            assert conn.execute(statement).all() == [(2, 10), (3, 20), (4, 10), (5, 20), (7, 20)]
        with DBMerge(engine, target, schema=schema, **kwargs, **SIGNAL) as merge:
            assert merge.exec(delete_condition=merge.table.c.id != 2).deleted_row_count == 0
        with DBMerge(engine, target, schema=schema, **kwargs, **SIGNAL, force_update=True) as merge:
            result = merge.exec(delete_condition=merge.table.c.id != 2)
            # Only keys 3, 5 and 7 are live. A blocked signal is not an update.
            assert (result.updated_row_count, result.deleted_row_count) == (3, 0)
    finally:
        if source != 'data':
            drop_table_if_exists(engine, incoming, schema=schema)
        drop_table_if_exists(engine, target, schema=schema)


@pytest.fixture
def sqlite():
    with create_engine('sqlite://').begin() as conn:
        conn.exec_driver_sql('CREATE TABLE items (id INTEGER PRIMARY KEY, qty INTEGER NOT NULL)')
        conn.exec_driver_sql('INSERT INTO items VALUES (1, 10), (2, 20), (3, 30)')
        engine = conn.engine
    yield engine
    engine.dispose()


@pytest.mark.parametrize('dry_run', [True, False])
def test_signal_returning(sqlite, dry_run):
    rows = [{'id': 1, 'qty': None, 'remove_me': True}, {'id': 2, 'qty': 25, 'remove_me': False},
            {'id': 4, 'qty': None, 'remove_me': 1}, {'id': 5, 'qty': 50, 'remove_me': None}]
    with DBMerge(sqlite, 'items', rows, dry_run=dry_run, returning='rows', **SIGNAL) as merge:
        result = merge.exec()
    assert result.changes.deleted == [{'id': 1, 'qty': 10}]
    assert result.changes.updated == [{'id': 2, 'qty': 25}]
    assert result.changes.inserted == [{'id': 5, 'qty': 50}]
    with sqlite.connect() as conn:
        assert conn.exec_driver_sql('SELECT * FROM items ORDER BY id').all() == (
            [(1, 10), (2, 20), (3, 30)] if dry_run else [(2, 25), (3, 30), (5, 50)])


@pytest.mark.parametrize('mode', ['no', 'delete', 'mark'])
def test_signal_field_only_allowed_in_signal_mode(sqlite, mode):
    with pytest.raises(IncorrectParameter, match='delete_signal_field.*signal'):
        DBMerge(sqlite, 'items', [], delete_mode=mode, delete_signal_field='remove_me')


@pytest.mark.parametrize('field', [None, '', '  ', 1])
def test_signal_mode_requires_field(sqlite, field):
    with pytest.raises(IncorrectParameter, match='delete_signal_field'):
        DBMerge(sqlite, 'items', [], delete_mode='signal', delete_signal_field=field)


@pytest.mark.parametrize('kwargs, option', [({'delete_mark_field': 'marked'}, 'delete_mark_field'),
                                           ({'delete_mark_values': {'qty': 0}}, 'delete_mark_values'),
                                           ({'merged_on_field': 'remove_me'}, 'delete_signal_field')])
def test_signal_rejects_conflicting_options(sqlite, kwargs, option):
    with pytest.raises(IncorrectParameter, match=option):
        DBMerge(sqlite, 'items', [], **SIGNAL, **kwargs)


def test_signal_field_cannot_be_a_key(sqlite):
    with pytest.raises(NoKeyError, match='delete_signal_field'):
        DBMerge(sqlite, 'items', [{'id': 1, 'remove_me': 1}], key=['remove_me'], **SIGNAL)


def test_signal_missing_field_and_empty_data(sqlite):
    with pytest.raises(IncorrectDataError, match='delete_signal_field.*missing'):
        DBMerge(sqlite, 'items', [{'id': 1}], **SIGNAL)
    with DBMerge(sqlite, 'items', [], **SIGNAL) as merge:
        result = merge.exec()
    assert (result.total_row_count, result.deleted_row_count) == (0, 0)


@pytest.mark.parametrize('value', ['1', 'true', 1.0, 0.5, 2, -1])
@pytest.mark.parametrize('source', ['data', 'query'])
def test_invalid_signal_never_changes_target(sqlite, value, source):
    if source == 'data':
        kwargs = {'data': [{'id': 2, 'qty': 99, 'remove_me': value}]}
    else:
        kwargs = {'source_query': f'SELECT 2 AS id, 99 AS qty, {value!r} AS remove_me'}
    with pytest.raises(IncorrectDataError, match='delete_signal_field.*accepts only'):
        with DBMerge(sqlite, 'items', **kwargs, **SIGNAL) as merge:
            merge.exec()
    with sqlite.connect() as conn:
        assert conn.exec_driver_sql('SELECT * FROM items ORDER BY id').all() == [(1, 10), (2, 20), (3, 30)]


@pytest.mark.parametrize('format_', ['dict', 'pandas', 'polars'])
def test_signal_python_formats(sqlite, format_):
    data = {'id': [1, 2, 4], 'qty': [10, 25, 40], 'remove_me': [1, None, 0]}
    if format_ == 'pandas':
        pd = pytest.importorskip('pandas')
        data = pd.DataFrame({**data, 'remove_me': pd.array(data['remove_me'], dtype='Int64')})
    elif format_ == 'polars':
        data = pytest.importorskip('polars').DataFrame(data)
    with DBMerge(sqlite, 'items', data, **SIGNAL) as merge:
        result = merge.exec()
    assert (result.inserted_row_count, result.updated_row_count, result.deleted_row_count) == (1, 1, 1)


def test_signal_is_not_created_in_new_target(sqlite):
    with DBMerge(sqlite, 'new_items', [{'id': 1, 'remove_me': 1}, {'id': 2, 'remove_me': 0}],
                 key=['id'], **SIGNAL) as merge:
        assert merge.exec().inserted_row_count == 1
    assert [c['name'] for c in inspect(sqlite).get_columns('new_items')] == ['id']


def test_signal_does_not_write_existing_target_column_of_same_name(sqlite):
    with sqlite.begin() as conn:
        conn.exec_driver_sql("ALTER TABLE items ADD COLUMN remove_me TEXT NOT NULL DEFAULT 'target value'")
    with DBMerge(sqlite, 'items', [{'id': 2, 'qty': 99, 'remove_me': 0}], **SIGNAL) as merge:
        assert merge.exec().updated_row_count == 1
    with sqlite.connect() as conn:
        assert conn.exec_driver_sql('SELECT qty, remove_me FROM items WHERE id = 2').one() == (99, 'target value')


def test_signal_option_conflict_does_not_open_connection(sqlite):
    @event.listens_for(sqlite, 'checkout')
    def fail_on_checkout(*args):
        pytest.fail('Invalid configuration must not check out a database connection')

    with pytest.raises(IncorrectParameter, match='physically deletes'):
        DBMerge(sqlite, 'items', [], delete_mark_field='flag', **SIGNAL)


def test_signal_composite_key_and_filtered_source(sqlite):
    with sqlite.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE grouped (shop INTEGER, id INTEGER, PRIMARY KEY (shop, id))')
        conn.exec_driver_sql('INSERT INTO grouped VALUES (1, 1), (1, 2), (2, 1)')
        conn.exec_driver_sql('CREATE TABLE changes (shop INTEGER, id INTEGER, remove_me BOOLEAN)')
        conn.exec_driver_sql('INSERT INTO changes VALUES (1, 1, 1), (2, 1, 1), (1, 2, NULL)')
    changes = Table('changes', MetaData(), autoload_with=sqlite)
    with DBMerge(sqlite, 'grouped', source_query=select(changes), **SIGNAL) as merge:
        result = merge.exec(source_condition=merge.source_table.c.shop == 1)
    assert result.deleted_row_count == 1
    with sqlite.connect() as conn:
        assert conn.exec_driver_sql('SELECT * FROM grouped ORDER BY shop, id').all() == [(1, 2), (2, 1)]