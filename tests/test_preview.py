"""Preview and native DML returning, exercised against the live engine matrix."""

from uuid import uuid4

import pytest
from sqlalchemy import (BigInteger, Boolean, Column, Computed, Integer, MetaData, String, Table,
                        create_engine, event, inspect, literal, select)
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

from conftest import engines, make_engine
from dbmerge import DBMerge, IncorrectParameter, MergeChanges, MergeTracker
from dbmerge._dry_run import DRY_RUN_DIALECTS, RETURNING_DIALECTS


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() in RETURNING_DIALECTS])
@pytest.mark.parametrize('mode', ['keys', 'rows'])
def test_force_update_preview_and_returning(target, mode):
    engine, name, schema = target
    data = [dict(id=1, qty=10), dict(id=2, qty=20)]
    with DBMerge(engine, name, data, schema=schema, key=['id']) as seed:
        seed.exec()
    for preview in (True, False):
        with DBMerge(engine, name, data, schema=schema, key=['id'], dry_run=preview,
                     returning=mode, force_update=True) as merge:
            result = merge.exec(update_condition=merge.table.c.id == 1)
        assert result.updated_row_count == 1
        assert result.changes.updated == ([data[0]] if mode == 'rows' else [{'id': 1}])


def _target_snapshot(engine, table):
    # Read the physical table on a separate checkout, with table.* so an
    # unexpected ALTER is visible as well as inserted, updated or deleted rows.
    preparer = engine.dialect.identifier_preparer
    order_by = ', '.join(preparer.quote(col.name) for col in table.primary_key)
    with engine.connect() as conn:
        with conn.exec_driver_sql(f'SELECT * FROM {preparer.format_table(table)} ORDER BY {order_by}') as result:
            return tuple(result.keys()), result.all()


@pytest.fixture
def target(engine_name):
    engine = make_engine(engine_name)
    dialect = engine.dialect.name
    if dialect not in DRY_RUN_DIALECTS:
        pytest.skip(f'Preview is not supported on {dialect}')
    schema = 'target' if dialect in ('mysql', 'mariadb', 'oracle') else None
    if dialect in ('mysql', 'mariadb'):
        with engine.begin() as conn:
            conn.exec_driver_sql('CREATE DATABASE IF NOT EXISTS target')
    name = 'preview_' + uuid4().hex[:12]
    yield engine, name, schema
    if inspect(engine).has_table(name, schema):
        Table(name, MetaData(), schema=schema).drop(engine, checkfirst=False)


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() in RETURNING_DIALECTS])
@pytest.mark.parametrize('mode', ['keys', 'rows'])
def test_native_returning_includes_server_defaults_and_omits_noops(target, mode):
    engine, name, schema = target
    table = Table(name, MetaData(), Column('id', Integer, primary_key=True, autoincrement=False),
                  Column('amount', Integer), Column('stamp', Integer, server_default='17'), schema=schema)
    table.create(engine)
    data = [{'id': 1, 'amount': 10}, {'id': 2, 'amount': 20}]
    expected = data if mode == 'rows' else [{'id': 1}, {'id': 2}]
    if mode == 'rows':
        expected = [dict(row, stamp=17) for row in expected]

    for changed in (True, False):
        with DBMerge(engine, name, data, schema=schema, delete_mode='delete', returning=mode) as merge:
            result = merge.exec()
        assert (result.inserted_row_count, result.updated_row_count, result.deleted_row_count) == (
            len(data) if changed else 0, 0, 0)
        assert sorted(result.changes.inserted, key=lambda row: row['id']) == (expected if changed else [])
        assert not result.changes.updated and not result.changes.deleted


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() == 'mssql'])
def test_mssql_returning_rejects_enabled_trigger_before_target_changes(target):
    engine, name, schema = target
    table = Table(name, MetaData(), Column('id', Integer, primary_key=True, autoincrement=False), schema=schema)
    table.create(engine)
    quote = engine.dialect.identifier_preparer.quote
    table_name = engine.dialect.identifier_preparer.format_table(table, use_schema=True)
    trigger = quote(name + '_delete')
    with engine.begin() as conn:
        conn.execute(table.insert(), {'id': 1})
        conn.exec_driver_sql(f'CREATE TRIGGER {trigger} ON {table_name} AFTER DELETE AS BEGIN SET NOCOUNT ON; END')
    before = _target_snapshot(engine, table)
    data = [{'id': 2, 'extra': 42}]
    for mode in ('keys', 'rows'):
        with pytest.raises(IncorrectParameter, match='enabled DML triggers'):
            DBMerge(engine, name, data, schema=schema, returning=mode, delete_mode='delete')
        assert _target_snapshot(engine, table) == before

    # Preview is still allowed, and a disabled trigger does not prevent OUTPUT.
    with DBMerge(engine, name, data, schema=schema, dry_run=True, returning='keys', delete_mode='delete') as merge:
        assert merge.exec().changes == MergeChanges(inserted=[{'id': 2}], deleted=[{'id': 1}])
    assert _target_snapshot(engine, table) == before
    with engine.begin() as conn:
        conn.exec_driver_sql(f'DISABLE TRIGGER {trigger} ON {table_name}')
    with DBMerge(engine, name, data, schema=schema, returning='keys', delete_mode='delete') as merge:
        assert merge.exec().changes == MergeChanges(inserted=[{'id': 2}], deleted=[{'id': 1}])


@pytest.mark.parametrize('engine_name', list(engines))
def test_preview_new_table_with_insert_guard(target):
    engine, name, schema = target
    assert not inspect(engine).has_table(name, schema)
    rows = [{'id': 1, 'value': 'a'}, {'id': 2, 'value': 'b'}]
    with DBMerge(engine, name, rows, key=['id'], schema=schema, dry_run=True,
                 returning='rows', merged_on_field='stamp') as merge:
        assert not inspect(engine).has_table(name, schema)
        alias = merge.table.alias('existing')
        guard = (merge.temp_table.c.id == 2) & ~select(alias.c.id).where(alias.c.id == 2).exists()
        staging = merge.temp_table
        preview = merge.exec(insert_condition=guard)
    assert preview.dry_run and not preview.table_created and not preview.added_fields
    assert preview.schema_plan.create_table and not preview.schema_plan.blocked_reason
    assert set(preview.schema_plan.columns) == {'id', 'value', 'stamp'}
    assert (preview.total_row_count, preview.inserted_row_count, preview.updated_row_count,
            preview.deleted_row_count) == (2, 1, 0, 0)
    assert preview.changes == MergeChanges(inserted=[{'id': 2, 'value': 'b'}])
    assert not inspect(engine).has_table(name, schema)
    assert not inspect(engine).has_table(staging.name, staging.schema)


@pytest.mark.parametrize('engine_name', list(engines))
def test_preview_added_column_and_actual_merge(target):
    engine, name, schema = target
    table = Table(name, MetaData(), Column('shop', Integer, primary_key=True, autoincrement=False),
                  Column('item', Integer, primary_key=True, autoincrement=False),
                  Column('amount', Integer), Column('keep', Integer), schema=schema)
    table.create(engine)
    with engine.begin() as conn:
        conn.execute(table.insert(), [dict(shop=1, item=1, amount=1, keep=10),
                                      dict(shop=1, item=2, amount=2, keep=20),
                                      dict(shop=2, item=2, amount=3, keep=30)])
    data = [dict(shop=1, item=1, amount=9, keep=99, note='new'),
            dict(shop=1, item=3, amount=4, keep=40, note='fresh')]
    kwargs = dict(schema=schema, delete_mode='delete', skip_update_fields=['keep'])
    before = _target_snapshot(engine, table)
    assert before == (('shop', 'item', 'amount', 'keep'), [(1, 1, 1, 10), (1, 2, 2, 20), (2, 2, 3, 30)])
    for mode in (None, 'keys', 'rows'):
        with DBMerge(engine, name, data, dry_run=True, returning=mode, **kwargs) as merge:
            preview = merge.exec(update_condition=merge.table.c.note.is_(None),
                                 delete_condition=(merge.table.c.shop == 1) & merge.table.c.note.is_(None))
        assert (preview.inserted_row_count, preview.updated_row_count, preview.deleted_row_count) == (1, 1, 1)
        assert _target_snapshot(engine, table) == before
    assert set(preview.schema_plan.columns) == {'note'}
    assert preview.changes == MergeChanges(
        inserted=[dict(shop=1, item=3, amount=4, keep=40, note='fresh')],
        updated=[dict(shop=1, item=1, amount=9, keep=10, note='new')],
        deleted=[dict(shop=1, item=2, amount=2, keep=20, note=None)],
    )
    returning = 'rows' if engine.dialect.name in RETURNING_DIALECTS else None
    with DBMerge(engine, name, data, returning=returning, **kwargs) as merge:
        actual = merge.exec(update_condition=merge.table.c.note.is_(None),
                            delete_condition=(merge.table.c.shop == 1) & merge.table.c.note.is_(None))
    assert (actual.inserted_row_count, actual.updated_row_count, actual.deleted_row_count) == (1, 1, 1)
    assert actual.changes == (preview.changes if returning else None)


@pytest.mark.parametrize('engine_name', list(engines))
def test_preview_mark_and_restore_with_keys(target):
    engine, name, schema = target
    with DBMerge(engine, name, [dict(id=1, flag=True, version=0), dict(id=2, flag=False, version=0),
                                dict(id=3, flag=True, version=0)], schema=schema, key=['id']) as merge:
        merge.exec()
        table = merge.table
    before = _target_snapshot(engine, table)
    options = dict(schema=schema, delete_mode='mark', delete_mark_field='flag', delete_mark_values={'version': 9})
    for mode in ('keys', 'rows', None):
        with DBMerge(engine, name, [dict(id=1)], dry_run=True, returning=mode, **options) as merge:
            stats = merge.exec()
        assert (stats.inserted_row_count, stats.updated_row_count, stats.deleted_row_count) == (0, 1, 1)
        assert _target_snapshot(engine, table) == before
        if mode == 'keys':
            assert stats.changes == MergeChanges(updated=[{'id': 1}], deleted=[{'id': 2}])
            keys = stats.changes
        elif mode == 'rows':
            assert stats.changes.updated == [dict(id=1, flag=False, version=0)]
            assert stats.changes.deleted == [dict(id=2, flag=True, version=9)]
        else:
            assert stats.changes is None
    if engine.dialect.name in RETURNING_DIALECTS:
        with DBMerge(engine, name, [dict(id=1)], returning='keys', **options) as merge:
            assert merge.exec().changes == keys


@pytest.fixture
def sqlite_engine():
    engine = create_engine('sqlite://')
    yield engine
    engine.dispose()


@pytest.mark.parametrize('engine_name', list(engines))
def test_declared_columns_in_sparse_batches(target):
    engine, name, schema = target
    opts = dict(engine=engine, table_name=name, schema=schema, key=['id'])
    types = {'qty': Integer(), 'label': String(40)}
    for preview in (True, False):
        with DBMerge(**opts, data=[dict(id=1, deleted=1)], data_types=types, dry_run=preview) as merge:
            assert set(merge.table.c.keys()) == {'id', 'deleted', 'qty', 'label'}
            assert set(merge._staging_fields) == {'id', 'deleted'}
            if preview:
                assert set(merge.schema_plan.columns) == set(merge.table.c.keys())
            assert merge.exec().inserted_row_count == 1
        assert inspect(engine).has_table(name, schema) == (not preview)
    with DBMerge(**opts, data=[dict(id=1, qty=42, label='keep')]) as merge:
        merge.exec()
    types['extra'] = Integer()
    for preview in (True, False):
        with DBMerge(**opts, data={'id': [1], 'deleted': [1]}, data_types=types,
                     force_update=True, dry_run=preview) as merge:
            if preview:
                assert set(merge.schema_plan.columns) == {'extra'}
            result = merge.exec()
            assert result.updated_row_count == 1
            if not preview:
                assert set(result.added_fields) == {'extra'}
    with DBMerge(**opts, data=[dict(id=1, qty=None)], data_types=types) as merge:
        assert merge.exec().updated_row_count == 1
        table = merge.table
    with engine.connect() as conn:
        assert conn.execute(select(table.c.qty, table.c.label, table.c.extra)).one() == (None, 'keep', None)


@pytest.mark.parametrize('source', ['pandas', 'polars', 'table'])
def test_sparse_declarations_do_not_change_source(sqlite_engine, source):
    rows = {'id': [1], 'qty': [10]}
    if source == 'table':
        with DBMerge(sqlite_engine, 'incoming', rows, key=['id']) as seed:
            seed.exec()
        args = dict(source_table_name='incoming')
    else:
        args = dict(data=pytest.importorskip(source).DataFrame(rows))
    for first in (True, False):
        with DBMerge(sqlite_engine, 'facts', key=['id'], data_types={'note': String(40)}, **args) as merge:
            assert 'note' in merge.table.c and 'note' not in merge.data_fields
            result = merge.exec()
            assert result.inserted_row_count == int(first)
            assert result.updated_row_count == 0


def test_declaration_does_not_supply_missing_key(sqlite_engine):
    from dbmerge import NoKeyError
    with pytest.raises(NoKeyError, match='not found in data'):
        DBMerge(sqlite_engine, 'facts', [dict(qty=1)], key=['id'], data_types={'id': Integer()})
    assert not inspect(sqlite_engine).has_table('facts')


def test_declarations_respect_ddl_and_signal(sqlite_engine):
    opts = dict(engine=sqlite_engine, table_name='items', key=['id'], data=[dict(id=1, remove=0)],
                delete_mode='signal', delete_signal_field='remove')
    with DBMerge(**opts, data_types={'remove': Integer(), 'qty': Integer()}) as merge:
        assert set(merge.table.c.keys()) == {'id', 'qty'}
        merge.exec()
    for preview in (True, False):
        with DBMerge(**opts, data_types={'extra': Integer()}, can_create_columns=False, dry_run=preview) as merge:
            if preview:
                assert merge.schema_plan.skipped_columns == ('extra',)
            assert not merge.exec().added_fields
    assert 'extra' not in Table('items', MetaData(), autoload_with=sqlite_engine).c


def test_declared_column_preserves_server_default(sqlite_engine):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY, qty INTEGER DEFAULT 17)')
    with DBMerge(sqlite_engine, 'facts', source_query=select(literal(1).label('id')),
                 data_types={'qty': String(8), 'extra': Integer()}, returning='rows') as merge:
        assert merge.exec().changes.inserted == [dict(id=1, qty=17, extra=None)]


def test_preview_failure_cleans_staging_and_does_not_create_target(sqlite_engine, caplog):
    engine = sqlite_engine
    caplog.set_level('INFO', logger='dbmerge')
    with pytest.raises(IntegrityError):
        with DBMerge(engine, 'facts', [{'id': 1}, {'id': 1}], key=['id'], dry_run=True) as merge:
            staging_name = merge.temp_table.name
            merge.exec()
    assert not inspect(engine).has_table('facts')
    assert not inspect(engine).has_table(staging_name)
    assert f'loading staging table "{staging_name}"' in caplog.text
    assert f'cleaning up staging table "{staging_name}"' in caplog.text
    assert 'would insert' not in caplog.text


def test_preview_blocked_and_skipped_ddl(sqlite_engine, caplog):
    engine = sqlite_engine
    caplog.set_level('INFO', logger='dbmerge')
    with DBMerge(engine, 'facts', [{'id': 1}], key=['id'], can_create_table=False, dry_run=True) as merge:
        result = merge.exec()
    assert result.schema_plan.create_table and result.schema_plan.blocked_reason
    assert (result.total_row_count, result.inserted_row_count) == (0, 0)
    assert "create target table with columns: 'id'" in caplog.text
    assert 'can_create_table=False' in caplog.text and 'Staging and candidate counts skipped' in caplog.text
    assert 'created staging table' not in caplog.text
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY)')
    with DBMerge(engine, 'facts', [{'id': 1, 'extra': 2}], can_create_columns=False,
                 dry_run=True, returning='rows') as merge:
        result = merge.exec()
    assert result.schema_plan.skipped_columns == ('extra',)
    assert not result.schema_plan.columns and not result.schema_plan.blocked_reason
    assert result.changes.inserted == [{'id': 1}]
    assert "skipping columns (can_create_columns=False): 'extra'" in caplog.text


def test_preview_logs_required_column_block(sqlite_engine, caplog):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY)')
    caplog.set_level('INFO', logger='dbmerge')
    with DBMerge(sqlite_engine, 'facts', [{'id': 1}], merged_on_field='stamp',
                 can_create_columns=False, dry_run=True) as merge:
        assert "Required target columns cannot be created (can_create_columns=False): 'stamp'" in caplog.text
        result = merge.exec()
    assert result.schema_plan.blocked_reason
    assert 'Staging and candidate counts skipped' in caplog.text
    assert 'created staging table' not in caplog.text


def test_preview_logs_external_transaction_block_at_construction(sqlite_engine, caplog):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('BEGIN')
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY)')
        caplog.set_level('INFO', logger='dbmerge')
        with DBMerge(con=conn, table_name='facts', data=[{'id': 1, 'extra': 2, 'note': 'sample'}],
                     dry_run=True) as merge:
            message = "Cannot add target columns in an external transaction: 'extra', 'note'"
            assert message in caplog.text
            assert merge.exec().schema_plan.blocked_reason == message
        assert caplog.text.count(message) == 1
        assert 'Staging and candidate counts skipped' in caplog.text
        assert 'created staging table' not in caplog.text
        assert conn.in_transaction()


@pytest.mark.parametrize(('mode', 'summary'), [('delete', 'would delete 1'), ('mark', 'would mark as deleted 1'),
                                              ('no', "delete/mark disabled (delete_mode='no')")])
def test_preview_logs_candidate_summary(sqlite_engine, caplog, mode, summary):
    with sqlite_engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY, value TEXT, flag BOOLEAN)')
        conn.exec_driver_sql("INSERT INTO facts VALUES (1, 'old', 0), (2, 'gone', 0)")
    caplog.set_level('INFO', logger='dbmerge')
    data = [{'id': 1, 'value': 'private row value'}, {'id': 3, 'value': 'new'}]
    options = dict(delete_mark_field='flag') if mode == 'mark' else {}
    with DBMerge(sqlite_engine, 'facts', data, dry_run=True, delete_mode=mode, **options) as merge:
        staging = merge.temp_table.fullname
        merge.exec()
    assert 'no target DDL needed' in caplog.text
    assert f'created staging table "{staging}"' in caplog.text
    assert 'staged 2 rows' in caplog.text and 'against the unchanged target' in caplog.text
    assert 'would insert 1' in caplog.text and 'would update 1' in caplog.text and summary in caplog.text
    assert f'cleaning up staging table "{staging}"' in caplog.text
    assert 'private row value' not in caplog.text


def test_preview_sql_source_and_empty_snapshot_are_scoped(sqlite_engine):
    engine = sqlite_engine
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE source (id INTEGER)')
        conn.exec_driver_sql('INSERT INTO source VALUES (3), (4)')
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY)')
        conn.exec_driver_sql('INSERT INTO facts VALUES (1), (2)')
    with DBMerge(engine, 'facts', source_query='SELECT id FROM source', dry_run=True,
                 returning='keys', delete_mode='delete') as merge:
        preview = merge.exec(source_condition=merge.source_table.c.id < 0, delete_condition=merge.table.c.id == 1)
    assert preview.total_row_count == 0
    assert preview.changes == MergeChanges(deleted=[{'id': 1}])
    with engine.connect() as conn:
        assert conn.exec_driver_sql('SELECT id FROM facts ORDER BY id').scalars().all() == [1, 2]


def test_preview_omits_unknown_values_and_native_returning_includes_defaults(sqlite_engine):
    engine = sqlite_engine
    table = Table('facts', MetaData(), Column('id', BigInteger, primary_key=True),
                  Column('amount', Integer), Column('doubled', Integer, Computed('amount * 2')),
                  Column('note', String, server_default='default'), Column('deleted', Boolean))
    table.create(engine)
    for dry_run in (True, False):
        with DBMerge(engine, 'facts', [{'id': 1, 'amount': 5}], returning='rows', dry_run=dry_run) as merge:
            row, = merge.exec().changes.inserted
        if dry_run:
            assert row == {'id': 1, 'amount': 5, 'deleted': None}
        else:
            assert row == {'id': 1, 'amount': 5, 'doubled': 10, 'note': 'default', 'deleted': None}


def test_returning_is_not_a_select_before_write(sqlite_engine):
    engine = sqlite_engine
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY)')
        conn.exec_driver_sql('CREATE TRIGGER skip_one BEFORE INSERT ON facts WHEN NEW.id = 1 '
                             'BEGIN SELECT RAISE(IGNORE); END')
    for dry_run, ids in ((True, [1, 2]), (False, [2])):
        with DBMerge(engine, 'facts', [{'id': 1}, {'id': 2}], returning='keys', dry_run=dry_run) as merge:
            result = merge.exec()
        assert result.inserted_row_count == len(ids)
        assert sorted(row['id'] for row in result.changes.inserted) == ids


def test_preview_tracks_neither_writes_nor_leases(tmp_path):
    engine = create_engine(f'sqlite:///{tmp_path / "tracking.sqlite"}')
    seen = []
    event.listen(engine, 'before_cursor_execute', lambda *args: seen.append(args[2]))
    with MergeTracker(engine) as tracker:
        seen.clear()
        with pytest.raises(IncorrectParameter, match='does not support tracker'):
            DBMerge(engine, 'facts', [{'id': 1}], key=['id'], dry_run=True, tracker=tracker)
        assert not seen
        with DBMerge(engine, 'facts', [{'id': 1}], key=['id'], dry_run=True) as merge:
            seen.clear()
            with pytest.raises(IncorrectParameter, match='Cannot track a dry run'):
                tracker.exec_merge(merge)
            assert not seen
            assert merge.exec().inserted_row_count == 1
    assert not inspect(engine).has_table('facts')
    engine.dispose()


@pytest.mark.parametrize('backend', ['oracle', 'clickhouse'])
def test_force_update_dialect_sql_skips_comparisons(sqlite_engine, monkeypatch, backend):
    from types import SimpleNamespace
    from sqlalchemy.dialects import oracle as oracle_sql

    def unexpected_comparison(*args):
        pytest.fail('forced updates must not build value comparisons')

    with DBMerge(sqlite_engine, 'facts', [dict(id=1, qty=10)], key=['id'], force_update=True) as merge:
        merge.update_condition = merge.table.c.id > 0
        if backend == 'oracle':
            from dbmerge import oracle
            with monkeypatch.context() as patch:
                patch.setattr(oracle, 'differs', unexpected_comparison)
                patch.setattr(merge, 'conn', SimpleNamespace(dialect=oracle_sql.dialect()))
                patch.setattr(merge, '_execute_dml', lambda statement: 1)
                oracle.insert_changed_rows(merge)
        else:
            pytest.importorskip('clickhouse_connect')
            from dbmerge import clickhouse
            monkeypatch.setattr(clickhouse, '_differs', unexpected_comparison)
            merge.ch_dialect = clickhouse.ClickHouseDialect(paramstyle='pyformat')
            monkeypatch.setattr(clickhouse, '_insert', lambda m, stmt: (str(clickhouse._compile(m, stmt)), 1))
            clickhouse.insert_changed_rows(merge)
        assert ' > ' in merge.update_sql
        assert merge.updated_row_count == 1


def test_force_update_filtered_source_and_delete(sqlite_engine):
    rows = [dict(id=i, qty=1) for i in (1, 2, 3)]
    for name in ('facts', 'incoming'):
        with DBMerge(sqlite_engine, name, rows, key=['id']) as merge:
            merge.exec()
    with DBMerge(sqlite_engine, 'facts', source_table_name='incoming', force_update=True,
                 delete_mode='delete', returning='keys') as merge:
        result = merge.exec(source_condition=merge.source_table.c.id < 3,
                            update_condition=merge.table.c.id != 2)
    assert result.changes.updated == [{'id': 1}]
    assert result.changes.deleted == [{'id': 3}]


def test_preview_conditions_observe_unchanged_target(sqlite_engine):
    engine = sqlite_engine
    with engine.begin() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY, version INTEGER)')
        conn.exec_driver_sql('INSERT INTO facts VALUES (1, 0)')
    for dry_run, inserts in ((True, 0), (False, 1)):
        with DBMerge(engine, 'facts', [{'id': 1, 'version': 1}, {'id': 2, 'version': 0}],
                     dry_run=dry_run) as merge:
            previous = merge.table.alias('previous')
            result = merge.exec(insert_condition=select(previous.c.id).where(previous.c.version == 1).exists())
        assert (result.updated_row_count, result.inserted_row_count) == (1, inserts)


def test_preview_rejects_writable_ctes_before_executing_them(sqlite_engine):
    engine = sqlite_engine
    table = Table('facts', MetaData(), Column('id', Integer, primary_key=True))
    table.create(engine)
    dml = table.insert().values(id=99).cte('side_effect')
    with pytest.raises(IncorrectParameter, match='DML inside'):
        DBMerge(engine, 'facts', source_query=select(literal(1).label('id')).add_cte(dml), dry_run=True)
    with DBMerge(engine, 'facts', [{'id': 1}], dry_run=True) as merge:
        with pytest.raises(IncorrectParameter, match='DML inside'):
            merge.exec(insert_condition=select(literal(1)).add_cte(dml).exists())
        assert merge.temp_table is None
    with engine.connect() as conn:
        assert conn.execute(select(table)).all() == []


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() == 'postgresql'])
def test_preview_missing_schema_is_not_created(target):
    engine, name, _ = target
    missing_schema = 'schema_' + uuid4().hex[:12]
    with DBMerge(engine, name, [{'id': 1}], key=['id'], schema=missing_schema,
                 dry_run=True, returning='keys') as merge:
        preview = merge.exec()
    assert preview.schema_plan.create_schema == missing_schema
    assert preview.schema_plan.create_table
    assert preview.changes.inserted == [{'id': 1}]
    assert not inspect(engine).has_schema(missing_schema)


@pytest.mark.parametrize('engine_name', [name for name, url in engines.items()
                                        if make_url(url).get_backend_name() in ('mysql', 'mariadb')])
def test_preview_uses_existing_staging_schema_for_missing_target_schema(target, caplog):
    engine, name, staging_schema = target
    missing_schema = 'schema_' + uuid4().hex[:12]
    kwargs = dict(schema=missing_schema, dry_run=True, key=['id'])
    caplog.set_level('INFO', logger='dbmerge')
    with pytest.raises(IncorrectParameter, match='existing staging schema'):
        DBMerge(engine, name, [{'id': 1}], **kwargs)
    assert f'create schema {missing_schema!r}' in caplog.text
    assert f'dry_run requires an existing staging schema: {missing_schema!r}' in caplog.text
    assert 'Staging and candidate counts skipped' in caplog.text
    assert not inspect(engine).has_schema(missing_schema)
    with DBMerge(engine, name, [{'id': 1}], temp_schema=staging_schema, **kwargs) as merge:
        result = merge.exec()
    assert result.schema_plan.create_schema == missing_schema
    assert result.inserted_row_count == 1
    assert not inspect(engine).has_schema(missing_schema)


def test_preview_and_returning_preserve_caller_transaction(sqlite_engine):
    with sqlite_engine.connect() as conn:
        conn.exec_driver_sql('CREATE TABLE facts (id INTEGER PRIMARY KEY, value INTEGER)')
        conn.commit()
        conn.exec_driver_sql('BEGIN')
        conn.exec_driver_sql('INSERT INTO facts VALUES (1, 0)')
        for dry_run in (True, False):
            with DBMerge(con=conn, table_name='facts', data=[{'id': 1, 'value': 1}],
                         dry_run=dry_run, returning='rows') as merge:
                assert merge.exec().changes.updated == [{'id': 1, 'value': 1}]
            assert conn.in_transaction()
            assert conn.exec_driver_sql('SELECT value FROM facts').scalar_one() == (0 if dry_run else 1)
        conn.rollback()
        assert not conn.exec_driver_sql('SELECT id FROM facts').all()


@pytest.mark.parametrize(('url', 'driver', 'options', 'error'), [
    ('mysql+pymysql://', 'pymysql', {'returning': 'keys'}, 'returning is not supported on mysql'),
    ('mariadb+pymysql://', 'pymysql', {'returning': 'keys'}, 'returning is not supported on mariadb'),
    ('oracle+oracledb://', 'oracledb', {'returning': 'keys'}, 'returning is not supported on oracle'),
    ('clickhousedb://', 'clickhouse_connect', {'returning': 'keys'}, 'returning is not supported on clickhousedb'),
    ('clickhousedb://', 'clickhouse_connect', {'dry_run': True}, 'dry_run is not supported on clickhousedb'),
])
def test_unsupported_modes_fail_before_connecting(url, driver, options, error):
    pytest.importorskip(driver)
    engine = create_engine(url)
    event.listen(engine, 'do_connect', lambda *args: pytest.fail('must not connect for unsupported returning'))
    try:
        with pytest.raises(IncorrectParameter, match=error):
            DBMerge(engine, 'facts', [{'id': 1}], key=['id'], **options)
    finally:
        engine.dispose()