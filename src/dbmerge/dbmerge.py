"""
This library is designed as a simple interface for Insert/Update/Delete operation with SQL database table.
Merge is done with optimal speed via putting your data first to temporary table and then doing data modification 
in the target table.
This module is based on SQLAlchemy library and using its abstraction layer to support multiple database engines.
DBMerge requires a non-null unique key (preferable primary key) to compare data and decide which operation is required.
"""

from __future__ import annotations
from typing import Literal, Any, TYPE_CHECKING

import sys
import uuid
import time
import importlib

if TYPE_CHECKING:
    from .tracking import MergeTracker
    from .lease import LeaseHandle
    from pandas import DataFrame as PandasDataFrame
    from polars import DataFrame as PolarsDataFrame

import logging
from datetime import datetime, date
from dataclasses import dataclass, field

from sqlalchemy import inspect, and_, or_, not_, insert, select, update, delete, exists, literal, literal_column, true
from sqlalchemy import Connection, Engine, Table, MetaData, Column, ColumnElement
from sqlalchemy import String, Text, Integer, BigInteger, Numeric, Double, Boolean, DateTime, Date, Time, JSON, Uuid, LargeBinary
from sqlalchemy import types, dialects, func, schema
from sqlalchemy.sql.elements import TextClause
from sqlalchemy.sql.selectable import SelectBase

from . import _delete_signal, _dry_run, _source_query
from ._dry_run import MergeChanges, MergeSchemaPlan

POLARS_TO_SQLALCHEMY_TYPE_MAP = {
    'Int8': BigInteger(),
    'Int16': BigInteger(),
    'Int32': BigInteger(),
    'Int64': BigInteger(),
    'Int128': BigInteger(),
    'UInt8': BigInteger(),
    'UInt16': BigInteger(),
    'UInt32': BigInteger(),
    'UInt64': BigInteger(),
    'UInt128': BigInteger(),
    'Float16': Numeric(),
    'Float32': Numeric(),
    'Float64': Numeric(),
    'Decimal': Numeric(),
    'Boolean': Boolean(),
    'Utf8': String(),
    'String': String(),
    'Categorical': String(),
    'Categories': String(),
    'Enum': String(),
    'Binary': LargeBinary(),
    'Date': Date(),
    'Datetime': DateTime(),
    'Time': Time(),
    'Duration': String(),
    'List': JSON(),
    'Struct': JSON(),
    'Array': JSON(),
    'Object': JSON(),
    'Null': String(),
    'Unknown': String(),
    'Extension': JSON(),
}


def _is_pandas_dataframe(data) -> bool:
    # If pandas was never imported by the calling process, "data" cannot be a pandas DataFrame,
    # so we only look up sys.modules and never import pandas ourselves.
    pd = sys.modules.get('pandas')
    return pd is not None and isinstance(data, pd.DataFrame)

def _is_polars_dataframe(data) -> bool:
    pl = sys.modules.get('polars')
    return pl is not None and isinstance(data, pl.DataFrame)

def _affected_rows(result) -> int:
    # The DB-API rowcount, unless the driver does not know it (-1) and reports the count as a row of the
    # result instead - which is how DuckDB answers every INSERT, UPDATE and DELETE.
    if result.rowcount == -1 and result.returns_rows:
        return result.scalar()
    return result.rowcount

def _register_alembic_impl(dialect_name):
    # alembic refuses a dialect it ships no implementation for, and some SQLAlchemy dialects (duckdb_engine)
    # register none either. Its default implementation emits a plain ALTER TABLE ... ADD COLUMN, which
    # the dialects listed in ALEMBIC_DEFAULT_IMPL_DIALECTS take as is. Defining the class is what registers it.
    from alembic.ddl.impl import DefaultImpl, _impls
    if dialect_name in ALEMBIC_DEFAULT_IMPL_DIALECTS and dialect_name not in _impls:
        class Impl(DefaultImpl):
            __dialect__ = dialect_name

def _is_clickhouse_client(engine) -> bool:
    cc = sys.modules.get('clickhouse_connect.driver.client')
    return cc is not None and isinstance(engine, cc.Client)

def _load_dialect_module(dialect_name):
    # Imported only here, when an engine of this dialect is actually used, so that its driver stays an
    # optional dependency of the package.
    module_name = DIALECT_MODULES.get(dialect_name)
    if module_name is None:
        return None
    return importlib.import_module(f'.{module_name}', __package__)

def _is_string_without_length(field_type) -> bool:
    # Text and its dialect variants (TEXT, LONGTEXT, ...) are lengthless by nature rather than by
    # omission, so they are not treated as a string whose length is still unknown.
    return isinstance(field_type, String) and not isinstance(field_type, Text) \
           and field_type.length is None

def _is_numeric_without_precision(field_type) -> bool:
    # Integer, BigInteger and Boolean are not Numeric subclasses, so only the decimal/float
    # family is matched here.
    return isinstance(field_type, Numeric) and field_type.precision is None


logger = logging.getLogger('dbmerge')

def _ensure_logger_handler():
    # If the user has not set up logging, then we set up a default logger to stdout with INFO level. 
    # If the user has already set up logging, we do nothing and let the user's configuration work.
    # This function is called from dbmerge class __init__.
    if not logger.hasHandlers():
        h = logging.StreamHandler()
        h.setFormatter(logging.Formatter('%(levelname)s - %(message)s'))
        logger.addHandler(h)
        logger.setLevel(logging.INFO)


class TableNotFoundError(RuntimeError):
    pass    

class NoKeyError(RuntimeError):
    pass

class IncorrectDataError(RuntimeError):
    pass

class IncorrectParameter(RuntimeError):
    pass

class TempTableAlreadyExists(RuntimeError):
    pass

# Maximum rows to check when detecting column type until non null value is found
MAX_TYPE_DETECTION_ROWS = 10000

# Rows per insert into the staging table, unless exec() is given a chunk_size. A dialect module may have
# its own default (DEFAULT_CHUNK_SIZE of the module).
DEFAULT_CHUNK_SIZE = 10000

# Maximum length of postgres table name is 63, postgres might need some symbols for "_pkey" suffix.
MAX_TEMP_TABLE_NAME_LEN = 58

# Staging tables are named tmp_<yymmddHHMMSS>_<table>_<hex8> (see _create_temp_table). The prefix
# says the table is disposable, the timestamp says when it was created, and the hex keeps parallel
# merges of one table apart. Postgres records no creation time for a table, so the name is the only
# place that can carry it - which is what lets a leftover from a crashed process be recognized and
# dropped by its name alone. The timestamp comes before the table name on purpose: a plain listing
# of the schema then sorts by age, which is what somebody cleaning up by hand goes by.
TEMP_TABLE_PREFIX = 'tmp_'
TEMP_TABLE_TIMESTAMP_FORMAT = '%y%m%d%H%M%S'

# Dialects that require JSONB (not plain JSON) so values can be compared with IS DISTINCT FROM.
# CockroachDB speaks the postgres wire protocol and natively supports JSONB.
JSONB_DIALECTS = ('postgresql', 'cockroachdb')

# Dialects that need generic types adapted before a column can be created from them.
MYSQL_DIALECTS = ('mysql', 'mariadb')

# Dialects whose staging table is a TEMPORARY one (see _create_temp_table). MySQL is not among them, but MariaDB
# reached through a MySQL driver (dialect "mysql") still is.
TEMPORARY_STAGING_DIALECTS = ('postgresql', 'mariadb', 'sqlite', 'duckdb')

# Dialects that resolve a NUMERIC with no precision to a decimal of fixed scale: DECIMAL(10,0) on
# MySQL/MariaDB, NUMERIC(18,0) on MS SQL and DECIMAL(18,3) on DuckDB. All of them round every value.
ROUNDING_NUMERIC_DIALECTS = ('mysql', 'mariadb', 'mssql', 'duckdb')

# InnoDB indexes a key of at most this many bytes, shared by all columns of the key.
# With utf8mb4 a character takes up to 4 bytes, so a single-column key fits VARCHAR(768).
MYSQL_MAX_KEY_BYTES = 3072

# Drivers that report no row count for an INSERT ... SELECT built by SQLAlchemy (see _execute_dml).
INSERT_COUNT_AS_TEXT_DRIVERS = ('psycopg', 'mysqlconnector', 'oracledb', 'cx_oracle')

# Dialects alembic has no implementation for, which add columns with its default one (see _register_alembic_impl).
ALEMBIC_DEFAULT_IMPL_DIALECTS = ('duckdb',)

# Dialects the generic SQLAlchemy flow can not handle on its own, each mapped to the module of this package
# that does the steps done differently there. A function of the module stands in for a step of the generic
# flow (see _dialect_hook), the steps it has no function for go the generic way: clickhouse.py replaces
# almost all of them, duckdb.py only reads the table. A clickhouse-connect client passed instead of an
# engine counts as the clickhousedb dialect.
CLICKHOUSE_DIALECT = 'clickhousedb'
DIALECT_MODULES = {CLICKHOUSE_DIALECT: 'clickhouse', 'duckdb': 'duckdb', 'cockroachdb': 'cockroach',
                   'postgresql': 'postgresql',
                   'oracle': 'oracle', 'mssql': 'mssql'}

@dataclass
class mergeResult:
    """Execution statistics and target schema changes reported by one merge."""

    total_row_count: int
    inserted_row_count: int 
    updated_row_count: int 
    deleted_row_count: int 
    total_time: float
    temp_insert_time: float
    insert_time: float
    update_time: float
    delete_time: float
    # Schema changes this merge made to the target table. A downstream consumer that keeps a
    # derived dataset (a mart built incrementally from a "merged on" watermark) can not notice a
    # new column on its own: the watermark only moves on rows whose values changed, and adding a
    # column changes no values. These two fields are that missing signal.
    table_created: bool = False
    added_fields: dict[str, types.TypeEngine] = field(default_factory=dict)
    dry_run: bool = False
    schema_plan: MergeSchemaPlan | None = None
    changes: MergeChanges | None = None


@dataclass(frozen=True)
class LeaseOptions:
    """Enable a destination lease and configure acquisition waiting.

    Requires a caller-owned MergeTracker. Different scopes acquire independent leases,
    not mutually exclusive locks on the same destination.
    Ownership guards are automatic; cross-engine checks are not atomic fencing.
    The lease covers execution, not constructor schema/staging preparation.
    No waiting is performed by default.
    """

    wait_lease: bool = False
    wait_timeout: float | None = None
    wait_interval: float = 30.0
    scope: str | None = None

    def __post_init__(self):
        from math import isfinite

        if self.scope is not None and (not isinstance(self.scope, str)
                                       or not self.scope.strip() or len(self.scope) > 255):
            raise IncorrectParameter('scope must be None or a non-empty string of at most 255 characters')
        if not isinstance(self.wait_lease, bool):
            raise IncorrectParameter('wait_lease must be a bool')
        for name, value in (('wait_timeout', self.wait_timeout),
                            ('wait_interval', self.wait_interval)):
            if name == 'wait_timeout' and value is None:
                continue
            if (isinstance(value, bool) or not isinstance(value, (int, float))
                    or not isfinite(value) or value < 0
                    or name == 'wait_interval' and value == 0):
                raise IncorrectParameter(f'{name} must be finite and '
                                         + ('positive' if name == 'wait_interval' else 'non-negative or None'))


class DBMerge:
    """Reconcile one Python or SQL source with a database table by key.

    Construction prepares the target and staging tables; ``exec()`` loads rows
    and applies changes. Use a context manager for cleanup. Missing target rows
    are only deleted or marked if explicitly requested.
    """

    def __init__(self,
                 engine: Engine | None = None,
                 table_name: str | None = None,
                 data: list[dict[str,Any]] | dict[str,list] | PandasDataFrame | PolarsDataFrame | None = None,
                 delete_mode: Literal['no', 'delete', 'mark', 'signal']='no',
                 delete_mark_field: str | None = None,
                 delete_mark_values: dict[str,Any] | None = None,
                 merged_on_field: str | None = None,
                 inserted_on_field: str | None = None,
                 skip_update_fields: list | None = None,
                 skip_compare_fields: list | None = None,
                 key: list | None = None,
                 data_types: dict[str,types.TypeEngine] | None = None,
                 schema: str | None = None, 
                 temp_schema: str | None = None,
                 source_table_name: str | None = None, 
                 source_schema: str | None = None, 
                 can_create_table: bool = True,
                 can_create_columns: bool = True,
                 can_create_schemas: bool = True,
                 commit_all_steps: bool | None = None,
                 chunk_size: int | None = None,
                 bulk_load: bool = True,
                 tracker: MergeTracker | None = None,
                 lease_options: LeaseOptions | None = None,
                 lease_handle: LeaseHandle | None = None,
                 use_safe_border: bool = False,
                 *, source_query: str | SelectBase | TextClause | None = None,
                 con: Engine | Connection | None = None,
                 dry_run: bool = False,
                 returning: Literal['keys', 'rows'] | None = None,
                 delete_signal_field: str | None = None,
                 force_update: bool = False,
                 retry_count: int | None = None) -> None:
        """
        Init function prepares the database and internal structures before the merge operation.
        
        Key Preparation Steps:
        - Prepares the target, creating the table or missing columns only when enabled.
        - Creates staging. When DBMerge manages the transaction, constructor DDL commits separately.
        - Use a context manager to ensure cleanup even if exec() is not called.

        Preferable usage (Context Manager):
        ```python
        with DBMerge(engine=engine, data=data, table_name="YourTable", key=["id"]) as merge:
            result = merge.exec()
        ```

        Args:
            engine (Engine): The SQLAlchemy engine connected to your database. Tested with PostgreSQL, MariaDB/MySQL, SQLite, MS SQL,
                CockroachDB, DuckDB, ClickHouse and Oracle; COMPATIBILITY.md lists the drivers and versions.
                For ClickHouse, a "clickhousedb://" engine (clickhouse-connect) or a clickhouse_connect client; the target
                table must be a ReplacingMergeTree.
            con (Engine | Connection): Alternative to engine. An open Connection stays caller-owned.
                PostgreSQL and SQLite can merge into an existing target under a savepoint without
                committing the caller's transaction. On SQLite, the driver must already be in a
                real transaction. If SQLAlchemy has no active transaction, DBMerge manages
                transactions as with an Engine. Do not pass both engine and con.
            table_name (str): The name of the target table where data will be merged.
            tracker (MergeTracker, optional): Caller-owned journal for exec(). The result remains
                mergeResult; tracking_record holds the journal record. None disables tracking.
            lease_options (LeaseOptions, optional): Enables a new destination lease and requires
                tracker. A busy lease raises LeaseBusy from exec(). The lease covers execution only,
                not constructor DDL/staging preparation. None disables automatic leasing.
            lease_handle (LeaseHandle, optional): Borrow an already acquired lease without
                reacquiring or releasing it. Requires tracker; mutually exclusive with lease_options.
            use_safe_border (bool): Protect target rows at/after the destination's safe boundary.
                Requires tracker, delete_mode no/mark and a timestamp merged_on_field.
                Applies to updates and marks; missing keys can still be inserted.
            data (list[dict] | dict[str,list] | pd.DataFrame | pl.DataFrame | None, optional): The source data to merge. Accepts a list of dictionaries (e.g. [{'col1': 'val1'}, ...]), a dict of lists (e.g. {'col1': ['val1', ...], ...}) or a Pandas/Polars DataFrame.
                For a list of dictionaries, every row must have the same keys as the first one, and a DataFrame must not have two
                columns of one name: otherwise the values of a column would be lost, so either raises IncorrectDataError.
            delete_mode (Literal['no', 'delete', 'mark', 'signal'], optional): Defines when to delete or mark target rows.
                - 'no' (default): Retain existing target rows.
                - 'delete': Hard delete rows from the target table.
                - 'mark': Soft delete rows by setting a flag in `delete_mark_field`.
                - 'signal': Physically delete existing rows whose incoming key carries a delete signal. Missing keys are untouched.
                Use 'delete' or 'mark' only when the source is complete for the intended scope.
                For a complete slice, pass delete_condition to exec(); for a batch of changes,
                use 'no' or 'signal'. An empty snapshot in 'delete' or 'mark' affects all rows in the deletion scope.
            delete_signal_field (str | None, optional): Required in 'signal' mode and prohibited otherwise.
                This source-only column accepts True/1 to delete and False/0/NULL for normal merge.
                Signalled rows never enter the update or insert phases. Cannot be combined with delete_mark_field.
            delete_mark_field (str, optional): The column used to flag a record as deleted. Must be a Boolean or Integer column.
                A row missing from the source is set to True/1; inserted or resurrected (reappeared) rows are set to False/0.
                If this column is present in the incoming data, the supplied value is used as-is.
                It must be a column of its own: it can not be part of "key", nor the same column as
                merged_on_field or inserted_on_field.
            delete_mark_values (dict[str, Any] | None, optional): Extra columns to write when a row is marked as deleted,
                as {column name: value}. Requires delete_mode='mark'. Without it, a marked row keeps the values of the
                last load that still contained it. The columns must exist in the target table, can not be part of
                "key", and can not be the automatically managed delete_mark_field/merged_on_field/inserted_on_field.
            merged_on_field (str | None, optional): Timestamp column automatically updated to current datetime when a row is inserted, updated, or marked.
                This column is always managed automatically: if present in the incoming data, the supplied values are ignored.
            inserted_on_field (str | None, optional): Timestamp column automatically set to current datetime when a new row is initially inserted.
                This column is always managed automatically: if present in the incoming data, the supplied values are ignored.
            skip_update_fields (list, optional): List of column names to exclude from the UPDATE operation: they are
                written by the initial INSERT and never touched again. Such a column is also never compared, so a
                difference in it alone does not update the row - a column that is never written can not be a reason
                to update it.
            skip_compare_fields (list, optional): List of column names that are written, but never compared. The row is
                updated only when some other column differs; then these columns are written together with the rest.
                Use it for a column that gets a new value on every load (a load id, an import timestamp) and 
                would otherwise make every row look modified.
            force_update (bool): Update eligible matching rows without comparing values, even if only
                merged_on_field can be written. Does not bypass skip_update_fields or write guards.
                Defaults to False.
            key (list | None, optional): List of column names serving as the unique key to compare source and target tables. If omitted, uses the target table's Primary Key.
            data_types (dict[str, types.TypeEngine] | None, optional): Target column declarations. Missing columns
                are created even when absent from the input, subject to DDL permissions. Declarations alone
                do not supply values for comparison or writes. The delete signal remains staging-only.
                A type given here is authoritative: it is used as written and never substituted, even if the engine then
                refuses to create a column from it. Auto-detected types are adapted to the target engine instead, where
                the generic type would not work (on MySQL/MariaDB a string of unknown length becomes LONGTEXT; on
                MySQL/MariaDB/MS SQL/DuckDB a number of unknown precision becomes a double; on MySQL/MariaDB/MS SQL a datetime keeps microseconds).
                On MySQL/MariaDB a string column of the merge key must be given an explicit length here, because InnoDB
                indexes at most 3072 bytes per key, shared by all of its columns.
            schema (str | None, optional): The database schema of the target table.
            temp_schema (str | None, optional): The database schema where the temporary staging table will be created.
                Defaults to schema. The staging table is named tmp_<yymmddHHMMSS>_<table>_<hex8>: a fixed prefix marking it
                as disposable, the moment of creation by the database clock (first, so that a listing sorts by age), the target
                table name (truncated to fit the identifier limit) and a random suffix.
                PostgreSQL and DuckDB ignore temp_schema; so does ClickHouse with session-local staging.
                Regular staging tables and Oracle global temporary table definitions can outlive the session.
                See DOCUMENTATION.md for backend-specific staging rules.
            source_table_name (str | None, optional): Read directly from an existing table or view. Mutually exclusive with data and source_query.
            source_schema (str | None, optional): Schema of the source table or view; only for source_table_name.
            source_query (str | SelectBase | TextClause | None, optional): Read from a SELECT query on the same
                database. Mutually exclusive with data and source_table_name. Name the output columns as in the target.
            can_create_table (bool, optional): Allows the module to automatically create the target table if it does not exist (default is True).
            can_create_columns (bool, optional): Allows the module to append missing columns to the target table (default is True).
            can_create_schemas (bool, optional): Allows the module to automatically create target and temp schema if they don't exist (default is True).
            commit_all_steps (bool, optional): Default commit_all_steps for exec() (default False). See exec().
            retry_count (int, optional): Extra attempts: None uses the dialect policy, 0 disables retries.
            chunk_size (int | None, optional): Default chunk_size for exec() (default None). See exec().
            bulk_load (bool, optional): Default bulk_load for exec() (default True). See exec().
            dry_run (bool, optional): Stage input and predict target DDL and row changes without
                writing to the target (default False). This mode cannot be tracked or leased.
            returning ('keys' | 'rows' | None, optional): Collect merge keys or row images by
                operation (default None). A preview returns candidates; a real run uses the
                database's DML RETURNING on PostgreSQL or SQLite 3.35+.

        Raises:
            IncorrectParameter: Raised when arguments are not correct, missing, or conflict with each other.
            NoKeyError: Raised when no usable merge key can be determined, or when a key column is also used for another role.
            IncorrectDataError: Raised when the input data has an unsupported shape (rows of a list of dicts with different
                keys, two DataFrame columns of one name) or a type that can not be resolved.
            TableNotFoundError: Raised when the target table does not exist and can_create_table=False.
            TempTableAlreadyExists: Raised if a temporary table with the generated name already exists (a very unlikely case, since the name includes a random unique id).

        All of these subclass RuntimeError, and can be imported from the package root:
        from dbmerge import IncorrectParameter (from dbmerge.dbmerge works as well).
        """
        

        engine, con = self._resolve_connectable(engine, con)
        if not isinstance(force_update, bool):
            raise IncorrectParameter('force_update must be a bool')
        self.force_update = force_update
        if not isinstance(dry_run, bool):
            raise IncorrectParameter('dry_run must be a bool')
        if returning is not None and (not isinstance(returning, str) or returning not in ('keys', 'rows')):
            raise IncorrectParameter('returning must be None, "keys" or "rows"')
        if dry_run and (any(arg is not None for arg in (tracker, lease_options, lease_handle)) or use_safe_border):
            raise IncorrectParameter('dry_run does not support tracker, leases or use_safe_border')
        self.dry_run = dry_run
        self.returning = returning
        self.schema_plan = MergeSchemaPlan() if dry_run else None
        self._changes = MergeChanges() if returning is not None else None
        self._borrowed_connection = con is not None
        self._external_transaction = con is not None and con.in_transaction()
        self._merge_savepoint = None
        self._validate_init_params(
            engine=engine, con=con, table_name=table_name, data=data,
            delete_mode=delete_mode, delete_mark_field=delete_mark_field, delete_signal_field=delete_signal_field,
            delete_mark_values=delete_mark_values,
            merged_on_field=merged_on_field, inserted_on_field=inserted_on_field,
            skip_update_fields=skip_update_fields, skip_compare_fields=skip_compare_fields,
            key=key, data_types=data_types, schema=schema, temp_schema=temp_schema,
            source_table_name=source_table_name, source_schema=source_schema, source_query=source_query,
            can_create_table=can_create_table, can_create_columns=can_create_columns,
            can_create_schemas=can_create_schemas, commit_all_steps=commit_all_steps,
            chunk_size=chunk_size, bulk_load=bulk_load, tracker=tracker,
            lease_options=lease_options, lease_handle=lease_handle,
        )

        try:
            from .tracking import MergeTracker

            if tracker is not None:
                if not isinstance(tracker, MergeTracker):
                    raise IncorrectParameter('tracker must be a MergeTracker or None')
                if tracker._closing or tracker._closed.is_set():
                    raise IncorrectParameter('tracker must be open')
            from .lease import validate_lease_arguments
            validate_lease_arguments(lease_options, lease_handle, tracker)
            self.tracker = tracker
            self.lease_options = lease_options
            self.lease_handle = lease_handle
            self._execution_lease_handle = None
            if not isinstance(use_safe_border, bool):
                raise IncorrectParameter('use_safe_border must be a bool')
            if use_safe_border and (tracker is None or delete_mode not in ('no', 'mark')
                                    or not merged_on_field):
                raise IncorrectParameter('use_safe_border requires tracker, delete_mode no/mark and merged_on_field')
            self.use_safe_border = use_safe_border
            self.safe_border = None
            self._audit_time = None
            self._execution_tracker = None
            self.tracking_record = None
            _ensure_logger_handler()

            # The dialect is known only once the engine is known to be an engine at all.
            self.dialect_name = CLICKHOUSE_DIALECT if _is_clickhouse_client(engine) else engine.dialect.name
            dialect_name = self.dialect_name
            if dry_run and dialect_name not in _dry_run.DRY_RUN_DIALECTS:
                raise IncorrectParameter(f'dry_run is not supported on {dialect_name}')
            if not dry_run and returning is not None and dialect_name not in _dry_run.RETURNING_DIALECTS:
                raise IncorrectParameter(f'returning is not supported on {dialect_name}')
            # The module that does what this dialect needs done differently, None for the generic flow.
            self._dialect_module = _load_dialect_module(dialect_name)
            self._retry_count = self._resolve_retry_count(retry_count)

            self.data = data
            self.engine = engine
            self.table_name = table_name
            self.merge_finished = False
            # Set early: a dialect module may pick the kind of staging table by it when it connects.
            self.delete_mode = delete_mode
            self.delete_signal_field = delete_signal_field

            self.schema = schema
            self.temp_schema = temp_schema

            self.source_table_name = source_table_name
            self.source_query = _source_query.normalize(source_query) if source_query is not None else None
            if dry_run:
                _dry_run.reject_embedded_dml(self.source_query)
            self.source_schema = source_schema
            self.source_table = None
            self.can_create_columns = can_create_columns
            self.can_create_table = can_create_table
            self.can_create_schemas = can_create_schemas

            # Execution defaults (see exec). A merge run through MergeTracker has no place to pass
            # these to exec, so they are set here and exec() falls back to them unless overridden.
            self._commit_all_steps = False if commit_all_steps is None else commit_all_steps
            self._chunk_size = chunk_size
            self._bulk_load = bulk_load

            self.metadata = MetaData()

            if dialect_name in ('mysql','mariadb'):
                if self.schema is None:
                    raise IncorrectParameter(f"""MariaDB/MySQL require "schema" argument to be set to your database name.""")
                if self.temp_schema is None:
                    self.temp_schema = self.schema
                if self.source_schema is None and self.source_table_name is not None:
                    raise IncorrectParameter(f"""MariaDB/MySQL require "source_schema" argument to be set 
                                             to your database name, corresponding to your "source_table".""")

            if dialect_name == 'postgresql':
                # A TEMPORARY table always lives in the session's own temp schema: postgres rejects
                # "CREATE TEMPORARY TABLE <schema>.<name>" with "cannot create temporary relation
                # in non-temporary schema". Dropped quietly - the caller has nothing to fix, the
                # staging table is put where the engine keeps such tables anyway.
                self.temp_schema = None

            if dialect_name == 'duckdb':
                # The same with DuckDB: a TEMPORARY table belongs to its "temp" catalog, and a schema
                # given for it is refused.
                self.temp_schema = None

            if dialect_name in ['sqlite']:
                if schema is not None:
                    logger.warning(f'"{dialect_name}" engine does not support schemas. '
                                   f'Omitting parameter schema = "{schema}"')
                    self.schema = None

                if temp_schema is not None:
                    logger.warning(f'"{dialect_name}" engine does not support schemas. '
                                   f'Omitting parameter temp_schema = "{temp_schema}"')
                    self.temp_schema = None

                if source_schema is not None:
                    logger.warning(f'"{dialect_name}" engine does not support schemas. '
                                   f'Omitting parameter source_schema = "{source_schema}"')
                    self.source_schema = None

            self.total_row_count = 0
            self._reset_statistics()
            self._retry_may_have_changed_target = False
            
            self.skip_update_fields = skip_update_fields if skip_update_fields is not None else []
            self.skip_compare_fields = skip_compare_fields if skip_compare_fields is not None else []

            if self._borrowed_connection:
                self.conn = con
                if self._external_transaction:
                    self._merge_savepoint = self.conn.begin_nested()
            open_session = self._dialect_hook('open_session')
            if open_session:
                open_session(self)
            elif not self._borrowed_connection:
                self.conn = engine.connect()
            if not dry_run and returning is not None:
                dialect = self.conn.dialect
                if (dialect_name == 'sqlite' and dialect.server_version_info < (3, 35, 0)
                        or not (dialect.insert_returning and dialect.update_returning and dialect.delete_returning)):
                    raise IncorrectParameter(f'returning is not supported by this {dialect_name} connection')
            # ClickHouse reads its own catalog. Other dialects must reflect in the borrowed
            # session so local objects and uncommitted changes are visible.
            self._reflection_bind = self.conn if self._borrowed_connection else self.engine
            self.inspector = None if open_session else inspect(self._reflection_bind)

            if self.schema is not None:
                self.table_full_name = self.schema+'.'+table_name
                if dry_run:
                    if not self.inspector.has_schema(self.schema):
                        self.schema_plan.create_schema = self.schema
                        if dialect_name == 'oracle':
                            self.schema_plan.blocked_reason = f'Oracle schema "{self.schema}" must already exist'
                        elif not can_create_schemas:
                            self.schema_plan.blocked_reason = f'Target schema {self.schema!r} cannot be created (can_create_schemas=False)'
                        elif self._external_transaction:
                            self.schema_plan.blocked_reason = 'Cannot create the target schema in an external transaction'
                else:
                    self._create_schema_if_not_exists(self.schema)
            else:
                self.table_full_name = table_name

            if self.source_schema is not None:
                self.source_table_full_name = self.source_schema+'.'+source_table_name                
            else:
                self.source_table_full_name = source_table_name

            if self.temp_schema is not None and not dry_run:
                self._create_schema_if_not_exists(self.temp_schema)

            self.key = key

            if data_types is None:
                self.given_data_types={}
            else:   
                self.given_data_types = data_types

            self.table = None
            self.data_fields = {}
            self.new_fields = {}

            # Reported schema changes (see mergeResult). Both are filled by the fact of the DDL,
            # not by what the incoming data asked for: with can_create_columns=False the missing
            # columns are dropped from the merge instead of being created, and nothing is reported.
            self.table_created = False
            self.added_fields = {}

            self.delete_mark_field = delete_mark_field
            self.delete_mark_values = delete_mark_values if delete_mark_values is not None else {}
            self.merged_on_field = merged_on_field
            self.inserted_on_field = inserted_on_field
            
            self.special_fields = [f for f in [self.merged_on_field,self.inserted_on_field]
                                   if f is not None]

            if self.delete_mode=='mark':
                if self.delete_mark_field is None:
                    raise IncorrectParameter(f"delete_mode='mark', but delete_mark_field is not set.")
            elif self.delete_mark_values:
                # Nothing gets marked outside 'mark' mode, so the values would be silently ignored.
                raise IncorrectParameter(f"delete_mark_values is set, but delete_mode is '{self.delete_mode}'. "
                                         f"It only applies to rows marked as deleted (delete_mode='mark').")


            self.max_type_detection_rows = MAX_TYPE_DETECTION_ROWS

            self.unique_id=str(uuid.uuid4().hex[:8])

            self.table = self._load_table_metadata_from_db(self.table_name,self.schema)
            self._physical_target = self.table if dry_run else None
            if not dry_run and returning is not None and self.table is not None:
                if hook := self._dialect_hook('validate_returning_target'):
                    hook(self)
            


            if self.source_table_name is not None:
                self.type_of_data = 'table'
                if self.source_table_full_name==self.table_full_name:
                    raise IncorrectParameter(f'Source table "{self.source_table_full_name}" can not be same as target table')

                self.source_table = self._load_table_metadata_from_db(self.source_table_name,
                                                                      self.source_schema)
                self.total_row_count = 0
                if self.source_table is None:
                    raise IncorrectParameter(f'Table "{self.source_table_full_name}" not found in the database')
                self._get_fields_from_source_table()

            elif self.source_query is not None:
                self.type_of_data = 'query'
                self.total_row_count = 0
                self.source_table = _source_query.as_source(self, self.source_query)
                self._get_fields_from_source_table()

            # LIST OF DICT
            elif isinstance(self.data,list):
                self.type_of_data = 'list of dict'
                self.total_row_count = len(self.data)
                if self.total_row_count==0:
                    if self.table is None:
                        raise IncorrectDataError(f'Input list is empty and table "{self.table_full_name}" does not exist.')
                    else:
                        logger.warning('Input list is empty.')
                        self._get_fields_from_table()
                else:
                    self._get_fields_from_list_of_dict() 

            # DICT OF LIST
            elif isinstance(self.data,dict):
                self.type_of_data = 'dict of list'
                list_length = None
                
                if len(self.data.keys())==0:
                    raise IncorrectDataError(f'Input "data" is empty dict')
                
                for k,v in self.data.items():
                    if not isinstance(v,list):
                        raise IncorrectDataError(f'Input "data" is dict, but value for key "{k}" is not list')
                    elif list_length is None:
                        list_length = len(v)
                    elif len(v)!=list_length:
                        raise IncorrectDataError(f'Input "data" is dict of list, but lists have different length. '+\
                                                 f'Key "{k}" has list of length {len(v)}, but expected length is {list_length}')

                self.total_row_count = list_length
                if self.total_row_count==0:
                    if self.table is None:
                        raise IncorrectDataError(f'Input list is empty and table "{self.table_full_name}" does not exist.')
                    else:
                        logger.warning('Input list is empty.')
                        self._get_fields_from_table()
                else:
                    self._get_fields_from_dict_of_list()              

            # PANDAS
            elif _is_pandas_dataframe(self.data):
                self.type_of_data = 'pandas'
                self.total_row_count = len(self.data)
                if self.total_row_count==0:
                    if len(self.data.columns)==0:
                        if self.table is None:
                            raise IncorrectDataError(f'Input DataFrame is empty and table "{self.table_full_name}" does not exist.')
                        else:
                            logger.warning('No data, empty dataframe with empty columns')
                            self._get_fields_from_table()
                    else:
                        logger.warning('No data, empty dataframe')
                        self._get_fields_from_pandas()

                else:
                    self._get_fields_from_pandas()

            # POLARS
            elif _is_polars_dataframe(self.data):
                self.type_of_data = 'polars'
                self.total_row_count = len(self.data)
                if self.total_row_count==0:
                    if len(self.data.columns)==0:
                        if self.table is None:
                            raise IncorrectDataError(f'Input DataFrame is empty and table "{self.table_full_name}" does not exist.')
                        else:
                            logger.warning('No data, empty dataframe with empty columns')
                            self._get_fields_from_table()
                    else:
                        logger.warning('No data, empty dataframe')
                        self._get_fields_from_polars()

                else:
                    self._get_fields_from_polars()

            else:
                raise IncorrectDataError(f'Input "data" should be pandas/polars DataFrame, '
                                         f'list of dicts or dict of lists')

            if self.delete_signal_field is not None:
                _delete_signal.prepare_source(self)
            self._check_existing_and_new_fields()

            # delete_mark_field may be supplied in the incoming data; if so we honor that value
            # instead of managing the flag automatically.
            self.delete_mark_from_data = (self.delete_mark_field is not None
                                          and self.delete_mark_field in self.data_fields)

            self._check_key()

            if hook := self._dialect_hook('check_table'):
                hook(self)

            if self.table is None:
                if can_create_table or dry_run:
                    if self._external_transaction and not dry_run:
                        raise IncorrectParameter('An external transaction requires an existing target table')
                    self._prepare_new_types()
                    if dry_run:
                        self.table = self._target_definition()
                        self.schema_plan.create_table = True
                        self.schema_plan.columns = {c.name: c.type for c in self.table.c}
                        if not self.schema_plan.blocked_reason:
                            if not can_create_table:
                                self.schema_plan.blocked_reason = 'Creating the target table is not allowed (can_create_table=False)'
                            elif self._external_transaction:
                                self.schema_plan.blocked_reason = 'Cannot create the target table in an external transaction'
                    else:
                        logger.info(f'Table "{self.table_full_name}" does not exist. Creating.')
                        self._create_table()
                        self.table_created = True
                else:
                    raise TableNotFoundError(f"Table not found {self.table_full_name} and can_create_table=False")
            else:
                if len(self.new_fields)>0:
                    if can_create_columns:
                        if self._external_transaction and not dry_run:
                            raise IncorrectParameter('Cannot add target columns in an external transaction')
                        self._prepare_new_types()
                        if dry_run:
                            self.schema_plan.columns = dict(self.new_fields)
                            self.table = self.table.to_metadata(MetaData())
                            for name, kind in self.new_fields.items():
                                self.table.append_column(Column(name, kind))
                            if self._external_transaction:
                                names = ', '.join(repr(name) for name in self.new_fields)
                                self.schema_plan.blocked_reason = (
                                    'Cannot add target columns in an external transaction: ' + names)
                        else:
                            self._create_new_fields()
                    else:
                        if dry_run:
                            self.schema_plan.skipped_columns = tuple(self.new_fields)
                            required = {*self.special_fields, self.delete_mark_field}
                            missing = [repr(name) for name in self.new_fields if name in required]
                            if missing:
                                self.schema_plan.blocked_reason = (
                                    'Required target columns cannot be created (can_create_columns=False): '
                                    + ', '.join(missing))
                        if not dry_run or not self.schema_plan.blocked_reason:
                            self._remove_new_fields()

            if dry_run:
                self._log_dry_run_schema_plan()
                if self.schema_plan.blocked_reason:
                    return
            if self.use_safe_border and (self.merged_on_field not in self.table.c
                                        or not isinstance(self.table.c[self.merged_on_field].type, DateTime)):
                raise IncorrectParameter('use_safe_border requires an existing timestamp merged_on_field')

            if self.delete_mark_field is not None:
                self._resolve_delete_mark_values()

            if dry_run and self.temp_schema is not None and not self.inspector.has_schema(self.temp_schema):
                reason = (f'dry_run requires an existing staging schema: {self.temp_schema!r}; '
                          'choose an existing temp_schema')
                logger.info('Dry run for "%s": %s. Staging and candidate counts skipped.',
                            self.table_full_name, reason)
                raise IncorrectParameter(reason)
            self._create_temp_table()
            if dry_run:
                logger.info('Dry run for "%s": created staging table "%s".',
                            self.table_full_name, self.temp_table.fullname)


        except BaseException:
            self._rollback_after_failure()
            if not self._external_transaction:
                self._close()
            raise


    def _log_dry_run_schema_plan(self):
        plan = self.schema_plan
        actions = []
        if plan.create_schema is not None:
            actions.append(f'create schema {plan.create_schema!r}')
        if plan.columns:
            columns = ', '.join(f'{name!r} ({kind!r})' for name, kind in plan.columns.items())
            actions.append(f'create target table with columns: {columns}' if plan.create_table
                           else f'add target columns: {columns}')
        elif plan.create_table:
            actions.append('create target table')
        logger.info('Dry run for "%s": target DDL plan: %s. No target DDL or DML will be executed.',
                    self.table_full_name, '; '.join(actions) if actions else 'no target DDL needed')
        if plan.skipped_columns:
            logger.info('Dry run for "%s": skipping columns (can_create_columns=False): %s.',
                        self.table_full_name, ', '.join(repr(name) for name in plan.skipped_columns))
        if plan.blocked_reason:
            logger.info('Dry run blocked for "%s": %s. Staging and candidate counts skipped.',
                        self.table_full_name, plan.blocked_reason)


    def _resolve_retry_count(self, count):
        default = 0 if self._borrowed_connection else getattr(self._dialect_module, 'MAX_RETRIES', 0)
        if count is None:
            return default
        if isinstance(count, bool) or not isinstance(count, int) or count < 0:
            raise IncorrectParameter('retry_count must be a non-negative integer or None')
        if count and not default:
            raise IncorrectParameter('retry_count > 0 requires CockroachDB or ClickHouse without a borrowed connection')
        return count

    def exec(self, delete_condition: ColumnElement=None, source_condition: ColumnElement=None,
             update_condition: ColumnElement=None, insert_condition: ColumnElement=None,
             commit_all_steps: bool | None = None, chunk_size: int | None = None,
             bulk_load: bool | None = None, *, retry_count: int | None = None) -> mergeResult:
        """
        Run the merge and return its statistics. Open a new instance to run again
        after the merge phases finish or fail. If acquisition raises LeaseBusy before
        execution starts, the still-open instance can be retried.
        
        Execution Workflow:
        1) Inserts the source data into the temporary staging table.
        2) Update: Updates existing rows in the target table where field values differ from the temporary table.
        3) Insert: Copies rows from the temporary table to the target table that do not currently exist.
        4) Delete / Mark (opt-in): Deletes or marks missing keys, or deletes signalled keys, within the deletion scope.

        If your data comes in portions (e.g., monthly snapshots), you can set a delete_condition argument 
        to restrict the deletion scope so that it only affects the relevant timeframe.
        E.g.:
            with DBMerge(data=data, engine=engine, table_name="YourTable", delete_mode='delete') as merge:
                merge.exec(delete_condition=merge.table.c['Date'].between(date(2025,1,1),date(2025,1,31)))

        Args:
            delete_condition (ColumnElement, optional): An SQLAlchemy binary expression used in the WHERE clause
                during the delete/mark phase. It does not filter staging, updates or inserts.
            source_condition (ColumnElement, optional): An SQLAlchemy binary expression used to filter the SELECT statement
                when loading data from source_table_name or source_query. Reference merge.source_table.c.
            update_condition (ColumnElement, optional): An SQLAlchemy binary expression added to the WHERE clause of the
                UPDATE phase, so a target row is updated only when this condition also holds (on top of "some field differs").
                Build it on the target and staging tables exposed as `merge.table` and `merge.temp_table`. Rows that do not
                satisfy the condition are left untouched (they are filtered out of the set of rows to update, not deleted);
                the insert phase is unaffected. E.g. never overwrite rows flagged as protected:
                    merge.exec(update_condition=merge.table.c['is_protected'] == False)
            insert_condition (ColumnElement, optional): An SQLAlchemy binary expression added to the WHERE clause of the
                INSERT phase, so a source row missing from the target is inserted only when this condition also holds.
                Build it on the staging table `merge.temp_table` (the row being inserted), e.g. insert only positive rows:
                    merge.exec(insert_condition=merge.temp_table.c['amount'] > 0)
                Do NOT reference `merge.table` directly here: in the insert step the target row is absent (NULL) by
                definition. To look at other target rows, use a correlated EXISTS over a separate alias of the target,
                e.g. skip inserting into a category that already has a locked row:
                    g = merge.table.alias()
                    guard = ~exists().where((g.c['category'] == merge.temp_table.c['category']) & (g.c['locked'] == True))
                    merge.exec(insert_condition=guard)
            commit_all_steps (bool, optional): If True, every step (temp insert, target insert, update, delete) is committed
                immediately; if False, a single commit is issued after all steps complete successfully. None (default) takes
                the value given to the constructor. Must be a real boolean: a string such as 'false' is rejected instead of
                being treated as truthy. When DBMerge manages the transaction, schema changes commit separately.
                Omit this option in an external transaction. Has no effect on ClickHouse.
            retry_count (int, optional): Extra attempts after the first. None inherits the constructor
                setting (CockroachDB: 5 serialization retries; ClickHouse: 3 full merge transport retries;
                otherwise 0). Zero disables DBMerge retries.
            chunk_size (int, optional): Defines the batch size when inserting raw data (from lists of dicts, dicts of lists
                or Pandas/Polars DataFrames) into the temporary table to avoid memory/query-size limits. None (default) takes
                the value given to the constructor, and that in turn defaults to 10000, to 100,000 for the bulk copy of
                mssql-python (every chunk opens a connection of its own), and on ClickHouse to 1,000,000: every insert creates
                a part of the table there, and small ones are costly.
            bulk_load (bool, optional): Load the staging table in bulk where the engine and its driver allow it
                (COPY FROM STDIN on PostgreSQL and CockroachDB, bulk copy with mssql-python, fast_executemany with
                pyodbc, Arrow on DuckDB, array DML on Oracle), instead of SQLAlchemy's generic insert path.
                None (default) takes the value
                given to the constructor. The data stored is the same
                either way, except on CockroachDB, whose COPY does not apply the limits of column types (VARCHAR(n),
                DECIMAL(p,s)); False selects the generic path. ClickHouse always loads in bulk.
                SQL sources are loaded with INSERT ... SELECT regardless of this setting.

        Returns:
            mergeResult: A dataclass object containing execution statistics (e.g., inserted_row_count, total_time)
                and the schema changes this merge made to the target table (table_created, added_fields:
                a {column name: SQLAlchemy type} mapping of the columns that were added). In a dry run,
                counts are predictions and schema_plan describes the proposed DDL. If returning was
                requested, changes groups row images or keys into inserted, updated and deleted lists.

        Raises:
            LeaseBusy: The configured lease could not be acquired, including a wait timeout.
            LeaseLost: Lease ownership was lost before or during execution.
            Database and validation errors propagate; a successful no-op returns mergeResult.
        """
        
        if self.tracker is not None:
            self.tracking_record, result = self.tracker.exec_merge(
                self, delete_condition=delete_condition, source_condition=source_condition,
                update_condition=update_condition, insert_condition=insert_condition,
                commit_all_steps=commit_all_steps, chunk_size=chunk_size, bulk_load=bulk_load, retry_count=retry_count)
            return result
        return self._exec(delete_condition, source_condition, update_condition, insert_condition,
                          commit_all_steps, chunk_size, bulk_load, retry_count)

    def _exec(self, delete_condition=None, source_condition=None, update_condition=None,
              insert_condition=None, commit_all_steps=None, chunk_size=None, bulk_load=None, retry_count=None):
        if self.merge_finished:
            raise IncorrectParameter(f'Merge exec already finished on table {self.table_full_name}')
        if self._borrowed_connection and (self.conn.closed or self.conn.invalidated):
            raise IncorrectParameter('con must stay open and valid until DBMerge finishes')

        # Explicit execution arguments override the defaults supplied at construction.
        self.retry_count = self._retry_count if retry_count is None else self._resolve_retry_count(retry_count)
        if self._external_transaction:
            if commit_all_steps is not None:
                raise IncorrectParameter('commit_all_steps is not supported in an external transaction')
            if (not self._merge_savepoint.is_active
                    or self.conn.get_nested_transaction() is not self._merge_savepoint):
                raise IncorrectParameter('Keep the external transaction open and unchanged until DBMerge finishes')
            commit_all_steps = False
        elif commit_all_steps is None:
            commit_all_steps = self._commit_all_steps
        if chunk_size is None:
            chunk_size = self._chunk_size
        if bulk_load is None:
            bulk_load = self._bulk_load

        # A bulk loader may take chunks of its own size when the caller has not chosen one (see _bulk_load).
        self.chunk_size_given = chunk_size is not None
        if chunk_size is None:
            chunk_size = getattr(self._dialect_module, 'DEFAULT_CHUNK_SIZE', DEFAULT_CHUNK_SIZE)

        if not isinstance(chunk_size, int) or isinstance(chunk_size, bool) or chunk_size <= 0:
            raise IncorrectParameter(f'chunk_size must be a positive integer, got {chunk_size!r}')

        # Anything non-empty passed here would be truthy, so commit_all_steps='false' would turn
        # step commits on - the opposite of what such a call means.
        if not isinstance(commit_all_steps, bool):
            raise IncorrectParameter(f'commit_all_steps must be True or False, got {commit_all_steps!r}.')
        if not isinstance(bulk_load, bool):
            raise IncorrectParameter(f'bulk_load must be True or False, got {bulk_load!r}.')
        self.bulk_load = bulk_load

        if delete_condition is not None:
            if not isinstance(delete_condition,ColumnElement):
                raise IncorrectParameter('delete_condition argument should be sqlalchemy logical expression (ColumnElement type)')
            if self.delete_mode == 'no':
                logger.warning(f"""delete_condition is assigned, but delete_mode='{self.delete_mode}'. """
                                """delete_condition will be ignored.""")
            
        self.delete_condition = delete_condition

        if source_condition is not None:
            if not isinstance(source_condition,ColumnElement):
                raise IncorrectParameter('source_condition argument should be sqlalchemy logical expression (ColumnElement type)')
            if self.source_table is None:
                logger.warning('source_condition is assigned, but source_table is not assigned. '
                               'source_condition will be ignored.')
        self.source_condition = source_condition

        if update_condition is not None:
            if not isinstance(update_condition,ColumnElement):
                raise IncorrectParameter('update_condition argument should be sqlalchemy logical expression (ColumnElement type)')
        self.update_condition = update_condition

        if insert_condition is not None:
            if not isinstance(insert_condition,ColumnElement):
                raise IncorrectParameter('insert_condition argument should be sqlalchemy logical expression (ColumnElement type)')
        self.insert_condition = insert_condition

        self.chunk_size = chunk_size
        
        try:
            if self.dry_run:
                for condition in (delete_condition, source_condition, update_condition, insert_condition):
                    _dry_run.reject_embedded_dml(condition)
            if self.dry_run and self.schema_plan.blocked_reason:
                self.total_row_count = 0
                return self._result()
            if self.use_safe_border:
                self.safe_border = self.tracker.safe_boundary(self.table_name, schema=self.schema or '')
                stamp = self.table.c[self.merged_on_field]
                border = or_(stamp.is_(None), stamp < self.safe_border)
                self.update_condition = and_(self.update_condition, border) if self.update_condition is not None else border
                self.delete_condition = and_(self.delete_condition, border) if self.delete_condition is not None else border
            self._apply_lease_conditions()
            result = self._execute_steps(commit_all_steps)
            if self._external_transaction:
                self._drop_temp_table()
                self._merge_savepoint.commit()
            return result
        except BaseException:
            self._rollback_after_failure()
            raise
        finally:
            try:
                self._close()
            finally:
                self.merge_finished = True


    def _execute_steps(self, commit_all_steps: bool) -> mergeResult:
        if self.retry_count:
            if hook := self._dialect_hook('execute_merge'):
                return hook(self, lambda: self._exec_steps(commit_all_steps))
        return self._exec_steps(commit_all_steps)


    def _reset_statistics(self):
        # Preserve the input size used by in-memory loaders. SQL sources recount on load.
        if self.source_table is not None:
            self.total_row_count = 0
        self.inserted_row_count = self.updated_row_count = self.deleted_row_count = 0
        self.total_time = self.temp_insert_time = self.insert_time = self.update_time = self.delete_time = 0
        self.insert_sql = self.update_sql = self.delete_sql = ''
        if self._changes is not None:
            self._changes.inserted.clear()
            self._changes.updated.clear()
            self._changes.deleted.clear()

    def _exec_steps(self, commit_all_steps: bool) -> mergeResult:
        """Run merge steps without validation or connection cleanup (for dialect retry hooks)."""
        self._retry_phase = 'STAGING'
        if self.dry_run:
            logger.info('Dry run for "%s": loading staging table "%s".',
                        self.table_full_name, self.temp_table.fullname)
        if self.source_table is None:
            self._insert_data_to_temp()
        else:
            self._insert_source_table_to_temp()
            if self.delete_signal_field is not None:
                self._validate_staged_delete_signals()
        if self.dry_run:
            self.total_row_count = self.conn.scalar(select(func.count()).select_from(self.temp_table))
            logger.info('Dry run for "%s": staged %s rows (%s); evaluating candidates against the unchanged target.',
                        self.table_full_name, self.total_row_count, format_ms(self.temp_insert_time))
            self._retry_phase = 'UPDATE'
            self._update_not_matching_data()
            self._retry_phase = 'INSERT'
            self._insert_missing_data()
            if self.delete_mode in ('delete', 'signal'):
                self._retry_phase = 'DELETE'
                self._delete_rows()
                delete_msg = f'would delete {self.deleted_row_count} ({format_ms(self.delete_time)})'
            elif self.delete_mode == 'mark':
                self._retry_phase = 'MARK'
                self._mark_rows_missing_in_source()
                delete_msg = f'would mark as deleted {self.deleted_row_count} ({format_ms(self.delete_time)})'
            else:
                delete_msg = "delete/mark disabled (delete_mode='no')"
            self.total_time = self.temp_insert_time + self.update_time + self.insert_time + self.delete_time
            logger.info('Dry run for "%s": would insert %s (%s), would update %s (%s), %s. '
                        'Total phase time: %s.', self.table_full_name,
                        self.inserted_row_count, format_ms(self.insert_time),
                        self.updated_row_count, format_ms(self.update_time), delete_msg, format_ms(self.total_time))
            return self._result()
        data_msg = f'Temp data: {self.total_row_count} rows ({format_ms(self.temp_insert_time)})'
        if commit_all_steps:
            self._retry_phase = 'COMMIT'
            self.conn.commit()

        self._retry_phase = 'UPDATE'
        self._prepare_write()
        self._update_not_matching_data()
        updated_msg = f'Updated: {self.updated_row_count} rows ({format_ms(self.update_time)})'
        if commit_all_steps:
            self._commit_target_changes()

        self._retry_phase = 'INSERT'
        self._prepare_write()
        self._insert_missing_data()
        inserted_msg = f'Inserted: {self.inserted_row_count} rows ({format_ms(self.insert_time)})'
        if commit_all_steps:
            self._commit_target_changes()

        self._retry_phase = 'MARK' if self.delete_mode == 'mark' else 'DELETE'
        self._prepare_write()
        if self.delete_mode in ('delete', 'signal'):
            self._delete_rows()
            delete_msg = f'Deleted: {self.deleted_row_count} rows ({format_ms(self.delete_time)})'
        elif self.delete_mode == 'mark':
            self._mark_rows_missing_in_source()
            delete_msg = f'Marked deleted: {self.deleted_row_count} rows ({format_ms(self.delete_time)})'
        else:
            delete_msg = 'Deleted: no'
            self.delete_time = 0

        if not self._external_transaction:
            self._commit_target_changes()
        self._retry_phase = 'LEASE'
        self._check_lease()
        self.total_time = self.temp_insert_time + self.insert_time + self.update_time + self.delete_time
        logger.info(f'Merged data into table "{self.table_full_name}". ' + ', '.join(
            [data_msg, inserted_msg, updated_msg, delete_msg]) + f', Total time: {format_ms(self.total_time)}')
        return self._result()

    def _result(self):
        return mergeResult(total_row_count=self.total_row_count,
                           inserted_row_count=self.inserted_row_count,
                           updated_row_count=self.updated_row_count,
                           deleted_row_count=self.deleted_row_count,
                           total_time=self.total_time,
                           temp_insert_time=self.temp_insert_time,
                           insert_time=self.insert_time,
                           update_time=self.update_time,
                           delete_time=self.delete_time,
                           table_created=self.table_created,
                           added_fields=dict(self.added_fields),
                           dry_run=self.dry_run, schema_plan=self.schema_plan, changes=self._changes)


    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self._close()
        if self._borrowed_connection:
            self.merge_finished = True

    def _rollback_after_failure(self):
        try:
            if self._external_transaction:
                savepoint = self._merge_savepoint
                if savepoint is not None and savepoint.is_active:
                    savepoint.rollback()
                    if self.dry_run and getattr(self, 'temp_table', None) is not None:
                        logger.info('Dry run for "%s": rolled back staging table "%s" to the savepoint.',
                                    self.table_full_name, self.temp_table.fullname)
                # The staging table was created inside the savepoint; there is no separate DROP.
                self.temp_table = None
            elif hasattr(self, 'conn'):
                self.conn.rollback()
        except Exception as e:
            logger.warning(f'Rollback after a failed or unused merge failed: {e}')

    def _close(self):
        """Clean up unused staging and owned connections without masking a merge error."""
        if self._external_transaction:
            if self._merge_savepoint is not None and self._merge_savepoint.is_active:
                self._rollback_after_failure()
            return
        temp_table = getattr(self, 'temp_table', None)
        try:
            if temp_table is not None:
                try:
                    self._drop_temp_table()
                except Exception as e:
                    if self._borrowed_connection:
                        self._rollback_after_failure()
                        logger.warning(f'Could not drop the staging table "{temp_table.fullname}": {e}')
                        self.temp_table = None
                        return
                    # The connection may have broken along with the merge. Once it is closed,
                    # _drop_temp_table tries a regular staging table again on another connection of the pool.
                    self._close_connection()
                    try:
                        self._drop_temp_table()
                    except Exception:
                        if not temp_table.info.get('session_temporary'):
                            logger.warning(f'Could not drop the staging table "{temp_table.fullname}": {e}. '
                                           f'It may have to be dropped by hand.')
                        self.temp_table = None
        finally:
            self._close_connection()

    def _close_connection(self):
        try:
            if not self._borrowed_connection and hasattr(self, 'conn') and not self.conn.closed:
                self.conn.close()
        except Exception as e:
            logger.warning(f'Could not close the connection: {e}')

    def __del__(self):
        # Best-effort safety net for objects used without a context manager and
        # without calling exec(). Must never raise: during interpreter shutdown
        # the engine/connection may already be finalized, and even logging may fail.
        try:
            self._close()
        except Exception:
            pass

    def _dialect_hook(self, name):
        """The function of the dialect module that stands in for a step of the generic flow, or None to go the generic way."""
        return getattr(self._dialect_module, name, None)

    def _create_schema_if_not_exists(self,schema_name):
        if hook := self._dialect_hook('create_schema_if_not_exists'):
            return hook(self, schema_name)
        if self.conn.dialect.name not in ['sqlite']:
            schema_exists = self.conn.dialect.has_schema(self.conn, schema_name)
            # The check just opened a transaction on the connection. It is closed here whether or
            # not anything gets created, so that the DDL below - and any DDL later in __init__ -
            # stays alone in its own transaction. CockroachDB refuses a multi-statement transaction
            # that contains a schema change under a weak isolation level.
            if not self._external_transaction:
                self.conn.commit()
            if not schema_exists:
                if self._external_transaction:
                    raise IncorrectParameter(f'Schema "{schema_name}" must exist in an external transaction')
                if self.can_create_schemas:
                    logger.info(f"""Creating schema "{schema_name}".""")
                    self.conn.execute(schema.CreateSchema(schema_name))
                    self.conn.commit()
                else:
                    raise IncorrectParameter(f"""Schema "{schema_name}" does not exist and can_create_schemas=False""")


    def _get_fields_from_source_table(self):
        self.data_fields = {c.name:c.type for c in self.source_table.c if c.name not in self.special_fields}

    def _get_fields_from_list_of_dict(self):
        test_row = self.data[0]
        self.type_of_data = 'list of dict'
        if not isinstance(test_row,dict):
            raise IncorrectDataError(f'Input "data" is list, but no dict inside')
        # The columns are those of the first row, so every row must have exactly its keys. Otherwise the
        # values of an extra key would be lost, and a missing key would fail the row by row INSERT but turn
        # into NULL in a bulk load. Checking a million rows takes about 0.15s.
        keys = test_row.keys()
        for i, row in enumerate(self.data):
            if not isinstance(row, dict):
                raise IncorrectDataError(f'Input "data" is a list of dicts, but row {i} is {type(row).__name__}')
            if row.keys() != keys:
                extra, missing = sorted(set(row) - set(keys)), sorted(set(keys) - set(row))
                raise IncorrectDataError(f'Row {i} of "data" does not have the keys of the first row: '
                                         f'extra {extra}, missing {missing}. All rows must have the same keys.')
        self.data_fields = {c:None for c in test_row if c not in self.special_fields}

    def _get_fields_from_dict_of_list(self):
        self.data_fields = {c:None for c in self.data.keys() if c not in self.special_fields}

    def _get_fields_from_pandas(self):
        # Two columns of one name would end up as one: the value of one of them would be lost silently.
        duplicated = self.data.columns[self.data.columns.duplicated()].unique().tolist()
        if duplicated:
            raise IncorrectDataError(f'Input DataFrame has more than one column named {duplicated}')
        self.data_fields = {c:None for c in self.data.columns if c not in self.special_fields}

    def _get_fields_from_polars(self):
        self.data_fields = {}
        for c,t in self.data.schema.items():
            if c not in self.special_fields:
                if str(t) in POLARS_TO_SQLALCHEMY_TYPE_MAP.keys():
                    self.data_fields[c] = POLARS_TO_SQLALCHEMY_TYPE_MAP[str(t)]
                else:
                    self.data_fields[c] = None
        

    def _get_fields_from_table(self):
        self.data_fields = {c.name:c.type for c in self.table.c if c.name not in self.special_fields}


    def _check_type_is_supported(self,field_type):
        if isinstance(field_type,JSON) and self.dialect_name in JSONB_DIALECTS:
            if not isinstance(field_type,dialects.postgresql.JSONB):
                raise IncorrectDataError(f'JSON type is not supported for "{self.dialect_name}". '+\
                                        'Use JSONB instead (sqlalchemy.dialects.postgresql.JSONB)')

    def _check_existing_and_new_fields(self):
        if self.table is not None:
            existing_fields = {c.name:c.type for c in self.table.c}
            self._leave_out_computed_fields()
        else:
            existing_fields = {}

        for f in self.data_fields:
            if f in existing_fields:
                self._check_type_is_supported(existing_fields[f])
                self.data_fields[f]=existing_fields[f]
            else:
                self.new_fields[f]=self.data_fields[f]

        delete_mark_field = self.delete_mark_field
        if delete_mark_field is not None and delete_mark_field not in existing_fields \
                and delete_mark_field not in self.new_fields:
            # not present in data either - default the auto-managed flag to Boolean
            self.new_fields[delete_mark_field]=Boolean()

        merged_on_field = self.merged_on_field
        if merged_on_field is not None and merged_on_field not in existing_fields:
            self.new_fields[merged_on_field]=DateTime()

        inserted_on_field = self.inserted_on_field
        if inserted_on_field is not None and inserted_on_field not in existing_fields:
            self.new_fields[inserted_on_field]=DateTime()

        # A sparse batch can declare the full target schema without supplying
        # NULLs for omitted fields. Only data_fields drives source values.
        for name, kind in self.given_data_types.items():
            if name != self.delete_signal_field and name not in existing_fields:
                self.new_fields[name] = kind


    def _leave_out_computed_fields(self):
        # A column the database computes itself (GENERATED ALWAYS AS ...) can not be written by an INSERT or
        # an UPDATE. A source table built like the target has the same column, and its value is what the
        # target computes anyway, so it is left out. Data that brings a value for it is refused before any
        # write: the value could not be stored.
        computed = [c.name for c in self.table.c if c.computed is not None and c.name in self.data_fields]
        if not computed:
            return
        if self.source_table is None:
            raise IncorrectParameter(f'Columns {computed} of table "{self.table_full_name}" are computed by the '
                                     f'database and can not be written. Leave them out of "data".')
        logger.info(f'Columns {computed} are computed by the database in table "{self.table_full_name}", '
                    f'they are not merged from the source.')
        for f in computed:
            del self.data_fields[f]


    def _resolve_delete_mark_values(self):
        # delete_mark_field must be a Boolean (active=False / deleted=True) or an
        # Integer column (active=0 / deleted=1). Resolve the concrete values to use.
        if self.delete_mark_field not in self.table.c:
            raise IncorrectParameter(f'delete_mark_field "{self.delete_mark_field}" column does not exist '
                                     f'in table "{self.table_full_name}" and could not be created.')

        col_type = self.table.c[self.delete_mark_field].type
        if isinstance(col_type, Boolean):
            self.delete_mark_active_value = False
            self.delete_mark_deleted_value = True
        elif isinstance(col_type, (Integer, Numeric)):
            self.delete_mark_active_value = 0
            self.delete_mark_deleted_value = 1
        else:
            raise IncorrectParameter(f'delete_mark_field "{self.delete_mark_field}" must be a Boolean or Integer '
                                     f'column, but its type is {col_type}.')

        # Extra columns stamped on a marked row must exist, and must not collide with the columns
        # the mark itself writes (otherwise one column would get two values in the same UPDATE).
        managed = {f for f in (self.delete_mark_field, self.merged_on_field, self.inserted_on_field)
                   if f is not None}
        for col in self.delete_mark_values:
            if col not in self.table.c:
                raise IncorrectParameter(f'delete_mark_values column "{col}" does not exist in table '
                                         f'"{self.table_full_name}".')
            if col in managed:
                raise IncorrectParameter(f'delete_mark_values column "{col}" is managed automatically '
                                         f'and can not be set manually.')
            if col in self.key:
                # Stamping a key column would rewrite the identity of every row being marked,
                # silently when the new key value happens to be free.
                raise IncorrectParameter(f'delete_mark_values column "{col}" is part of the merge key '
                                         f'and can not be overwritten: it identifies the row being marked.')


    def _check_given_types(self):

        for f in self.new_fields:
            if f in self.given_data_types:
                given_type = self.given_data_types[f]
                if isinstance(given_type, types.TypeEngine):
                    self._check_type_is_supported(given_type)
                    # An automatically managed column (the audit timestamps, the auto-managed delete
                    # flag) is created from this type, but must not become a data field: its value
                    # comes from the merge itself, not from the source row.
                    self._set_new_field_type(f, given_type)
                else:
                    raise IncorrectDataError(f'Incorrect type {given_type} given for field {f}. '+\
                                              'Should be sqlalchemy data type')

    def _detect_missing_data_types(self):

        not_given_data_types = [f for f in self.new_fields if self.new_fields[f] is None]

        if len(not_given_data_types) == 0:
            return
        
        if self.type_of_data == 'list of dict':
            test_data = self.data[:self.max_type_detection_rows]
        elif self.type_of_data == 'dict of list':
            test_data = [dict(zip(self.data.keys(), vals)) 
                         for vals in zip(*[v[:self.max_type_detection_rows] for v in self.data.values()])]
        elif self.type_of_data == 'pandas':
            test_data = self.data.iloc[:self.max_type_detection_rows].to_dict(orient='records')
        elif self.type_of_data == 'polars':
            test_data = self.data.slice(0,self.max_type_detection_rows).to_dicts()
        else:
            return

        for i,test_row in enumerate(test_data):
            
            if isinstance(test_row,dict):
                
                detection_failed = False                   
                
                for f in not_given_data_types:
                    #Check if this field was already detected
                    if self.new_fields.get(f) is None:
                        # bool should be before int, 
                        # because boolean vars are also detected as int in python isinstance check 
                        if isinstance(test_row[f],bool):
                            self.new_fields[f] = Boolean()
                        elif isinstance(test_row[f],int):
                            self.new_fields[f] = BigInteger()
                        elif isinstance(test_row[f],float):
                            self.new_fields[f] = Numeric()
                        elif isinstance(test_row[f],str):
                            self.new_fields[f] = String()
                        # datetime should be before date, becuase datetime is also detected as date
                        elif isinstance(test_row[f],datetime):
                            if test_row[f].tzinfo is None:
                                self.new_fields[f] = DateTime()
                            else:
                                self.new_fields[f] = DateTime(timezone=True)
                        elif isinstance(test_row[f],date):
                            self.new_fields[f] = Date()
                        elif isinstance(test_row[f],list) or isinstance(test_row[f],dict) or \
                            isinstance(test_row[f],tuple):
                            if self.dialect_name in JSONB_DIALECTS:
                                self.new_fields[f] = dialects.postgresql.JSONB()
                            else:
                                self.new_fields[f] = JSON()

                        elif isinstance(test_row[f],uuid.UUID):
                            self.new_fields[f] = Uuid()
                        else:
                            detection_failed = True
                            self.new_fields[f] = None

                if not detection_failed:
                    break

            else:
                raise IncorrectDataError(f'Incorrect Data Format. '+\
                                        f'Expected list of dict, but list of {type(test_row)} detected')

        for f in not_given_data_types:
            detected_type = self.new_fields[f]
            if isinstance(detected_type, types.TypeEngine):
                self.data_fields[f] = detected_type
            else:
                raise IncorrectDataError(f'Could not detect data type for column {f}')


    def _adapt_types_to_dialect(self):
        # A type detected from the data or mapped from a dataframe is generic, and not every engine
        # can create a column from it as is: the DDL may fail to compile, or the engine may resolve
        # the generic type to something that silently changes the values. Here the types of the
        # fields we are about to create are adjusted to what the target engine actually supports.
        # Only new fields are touched - a column that already exists in the table keeps the type
        # the table gives it.
        if hook := self._dialect_hook('adapt_types'):
            return hook(self)

        dialect_name = self.dialect_name

        for f in self.new_fields:
            # A type listed in data_types is the caller's own decision about how the column must be
            # stored, so it is never substituted here. If the engine can not create a column from
            # it, that is reported by the engine rather than silently worked around.
            if f in self.given_data_types:
                continue

            field_type = self.new_fields[f]

            # MySQL/MariaDB can not create a VARCHAR without a length, while on the other engines
            # String() already means "text of unlimited length". LONGTEXT is that same unlimited
            # text, so the column is switched to it instead of inventing a VARCHAR size: any size
            # would be a limit the other engines do not have, and a longer value arriving on a
            # later load fails on an already created table.
            # A key column can not be switched, because MySQL/MariaDB refuse to index a TEXT column
            # without a prefix length. No default size is safe there either, since InnoDB shares
            # MYSQL_MAX_KEY_BYTES between all columns of the key, so the caller has to state it.
            if dialect_name in MYSQL_DIALECTS and _is_string_without_length(field_type):
                if f in self.key:
                    raise IncorrectParameter(
                        f'Column "{f}" is part of the merge key, so "{dialect_name}" needs an '
                        f'explicit length for it: data_types={{"{f}": String(255)}}. '
                        f'InnoDB indexes at most {MYSQL_MAX_KEY_BYTES} bytes per key, shared by all '
                        f'{len(self.key)} column(s) of this key, and utf8mb4 takes up to 4 bytes per character.')

                logger.info(f'Field "{f}" - string of unknown length, '
                            f'creating it as LONGTEXT on "{dialect_name}"')
                self._set_new_field_type(f, dialects.mysql.LONGTEXT())

            # A NUMERIC with no precision is rounded to a fixed scale by these engines: 1.75 would be
            # stored as 2 on MySQL, 0.1234 as 0.123 on DuckDB. A float carries no precision or scale to declare, and a double
            # is the type the value already has in Python, so it is used instead of inventing one.
            elif dialect_name in ROUNDING_NUMERIC_DIALECTS and _is_numeric_without_precision(field_type):
                logger.info(f'Field "{f}" - number of unknown precision, '
                            f'creating it as a double on "{dialect_name}" to keep the fraction')
                self._set_new_field_type(f, Double())

            # MySQL/MariaDB default DATETIME to whole seconds and drop microseconds without a
            # warning. The fractional precision has to be declared explicitly to keep them.
            elif dialect_name in MYSQL_DIALECTS and isinstance(field_type, DateTime):
                logger.info(f'Field "{f}" - datetime, '
                            f'creating it as DATETIME(6) on "{dialect_name}" to keep microseconds')
                self._set_new_field_type(f, dialects.mysql.DATETIME(fsp=6))

            # MS SQL DATETIME rounds to about 3 ms, while DATETIME2 keeps the full fraction.
            # A timezone-aware value already compiles to DATETIMEOFFSET, which keeps both the
            # offset and the fraction, so only the naive one is replaced here.
            elif dialect_name == 'mssql' and isinstance(field_type, DateTime) and not field_type.timezone:
                logger.info(f'Field "{f}" - datetime, '
                            f'creating it as DATETIME2 on "{dialect_name}" to keep microseconds')
                self._set_new_field_type(f, dialects.mssql.DATETIME2())


    def _check_lease(self):
        handle = self._execution_lease_handle or self.lease_handle
        if handle is not None:
            handle.check()

    def _prepare_write(self):
        """Refresh external guards and the audit clock immediately before each write phase."""
        self._check_lease()
        tracker = self._execution_tracker or self.tracker
        if tracker is None:
            return
        if self.merged_on_field or self.inserted_on_field:
            self._audit_time = tracker._db_now()

    def _local_lease_handle(self):
        handle = self._execution_lease_handle or self.lease_handle
        tracker = self._execution_tracker or self.tracker
        if handle is not None and tracker is not None and (
                tracker.engine is self.engine or tracker.engine.url == self.engine.url):
            return handle
        return None

    def _apply_lease_conditions(self):
        handle = self._local_lease_handle()
        if handle is None:
            return
        if (self.conn.get_execution_options().get('isolation_level') == 'AUTOCOMMIT'
                or getattr(self.conn.connection.dbapi_connection, 'autocommit', False) is True):
            raise IncorrectParameter('A local lease requires transactional writes, not AUTOCOMMIT')
        guard = handle.sql_condition()
        for attr in ('update_condition', 'insert_condition', 'delete_condition'):
            condition = getattr(self, attr)
            setattr(self, attr, and_(condition, guard) if condition is not None else guard)

    def _commit_target_changes(self):
        # Lock and verify the exact acquisition on the writer's connection.
        self._retry_phase = 'COMMIT'
        # A stale token or timeout must roll back DML, not fail only after commit.
        handle = self._local_lease_handle()
        if handle is not None:
            handle.guard_progress(self.conn)
        self.conn.commit()

    def _now(self):
        if self._audit_time is not None:
            return literal(self._audit_time)
        # The audit timestamps are produced by the database, so their timezone and resolution are
        # the engine's, not ours. The only thing asked for here is the fractional precision that an
        # engine hides behind a default: MySQL/MariaDB NOW() drops the fraction unless NOW(fsp) is
        # used. The argument has to be a literal - a bind parameter is not accepted there.
        if hook := self._dialect_hook('now'):
            return hook()
        if self.dialect_name in MYSQL_DIALECTS:
            return func.now(literal_column('6'))
        return func.now()


    def _database_time(self):
        """The current time by the database clock, as the driver returns it."""
        if hook := self._dialect_hook('database_time'):
            return hook(self)
        return self.conn.scalar(select(self._now()))


    def _set_new_field_type(self, field_name, field_type):
        # Managed and declaration-only columns are not source fields.
        self.new_fields[field_name] = field_type
        if field_name in self.data_fields:
            self.data_fields[field_name] = field_type


    def _remove_new_fields(self):

        new_data_fields={}
        for f in self.data_fields:
            if f not in self.new_fields:
                new_data_fields[f]=self.data_fields[f]
            elif not self.dry_run:
                logger.warning(f'Skipping field "{f}", because it does not exist in table "{self.table_full_name}"')

        for f in self.special_fields:
            if f in self.new_fields:
                raise IncorrectParameter(f'Field "{f}", is required, but does not exist in table "{self.table_full_name}""')

        self.data_fields = new_data_fields



    def _create_new_fields(self):

        if len(self.new_fields)>0:
            
            from alembic.migration import MigrationContext
            from alembic.operations import Operations

            # Each ALTER commits on its own here, so a failure part way through leaves the columns
            # added so far. They are exactly the columns the incoming data asked for, and a repeated
            # merge adds the remaining ones, so the target converges.
            self.conn.commit()
            # A dialect module that adds the column its own way needs no alembic, which may not know the dialect.
            add_column = self._dialect_hook('add_column')
            if add_column is None:
                _register_alembic_impl(self.dialect_name)
                op = Operations(MigrationContext.configure(self.conn))
            # The automatically managed columns are left out of the reported added_fields: they
            # carry no source data, so a consumer watching for a schema change has nothing to
            # recompute over them. A delete flag supplied in the data is a data column, and stays.
            managed = {f for f in (self.merged_on_field, self.inserted_on_field) if f is not None}
            if self.delete_mark_field is not None and not self.delete_mark_from_data:
                managed.add(self.delete_mark_field)
            for field_name in self.new_fields:
                logger.info(f'Creating new field "{field_name}" - {self.new_fields[field_name]}')
                if add_column is not None:
                    add_column(self, field_name, self.new_fields[field_name])
                else:
                    primary_key = field_name in self.key
                    op.add_column(
                            self.table_name,
                            Column(field_name, self.new_fields[field_name], primary_key=primary_key),
                            schema=self.schema
                        )
                # Committed one ALTER at a time, so each stays alone in its transaction. A failure
                # part way through therefore leaves the columns added so far - they are exactly the
                # ones the incoming data asked for, and a repeated merge adds the rest.
                self.conn.commit()
                # Recorded after the commit, so the mapping holds the columns that are really in
                # the table - a failed ALTER stops here and does not report the column it did not
                # add. The type stored is the one the column was created with, after any adjustment
                # made for the target engine, so it is what the database actually holds.
                if field_name not in managed:
                    self.added_fields[field_name] = self.new_fields[field_name]
            self.table = self._load_table_metadata_from_db(self.table_name,self.schema)
               

    @staticmethod
    def _resolve_connectable(engine, con):
        """Return the engine (or legacy ClickHouse client) and an optional borrowed connection."""
        if (engine is None) == (con is None):
            raise IncorrectParameter('Pass exactly one of engine or con')
        if con is None:
            return engine, None
        if isinstance(con, Engine):
            return con, None
        if not isinstance(con, Connection):
            raise IncorrectParameter('con must be a SQLAlchemy Engine or Connection')
        if con.closed or con.invalidated:
            raise IncorrectParameter('con must be an open, valid SQLAlchemy Connection')
        return con.engine, con

    @staticmethod
    def _validate_external_transaction(conn, commit_all_steps, tracker, lease_options, lease_handle):
        if any(arg is not None for arg in (tracker, lease_options, lease_handle)):
            raise IncorrectParameter('tracker and leases are not supported in an external transaction')
        dialect_name = conn.dialect.name
        if dialect_name not in ('postgresql', 'sqlite'):
            raise IncorrectParameter('An external transaction via con is supported only on PostgreSQL and SQLite')
        dbapi_connection = conn.connection.dbapi_connection
        if (conn.get_execution_options().get('isolation_level') == 'AUTOCOMMIT'
                or getattr(dbapi_connection, 'autocommit', False) is True):
            raise IncorrectParameter('An external transaction via con cannot use AUTOCOMMIT')
        # With sqlite3 legacy transaction control, SQLAlchemy can report a transaction before
        # SQLite has run BEGIN. Releasing a savepoint in that state would commit the merge.
        if dialect_name == 'sqlite' and not getattr(dbapi_connection, 'in_transaction', False):
            raise IncorrectParameter('An external SQLite transaction requires an actual BEGIN before DBMerge')
        if commit_all_steps is not None:
            raise IncorrectParameter('commit_all_steps is not supported in an external transaction')

    def _validate_init_params(self, engine, con, table_name, data, delete_mode, delete_mark_field, delete_signal_field,
                              delete_mark_values, merged_on_field, inserted_on_field,
                              skip_update_fields, skip_compare_fields, key,
                              data_types, schema, temp_schema, source_table_name, source_schema, source_query,
                              can_create_table, can_create_columns, can_create_schemas,
                              commit_all_steps, chunk_size, bulk_load, tracker, lease_options, lease_handle):
        """Validate user-supplied arguments up front so that a wrong type raises a
        clear IncorrectParameter instead of an obscure crash deeper in the merge."""

        if not isinstance(engine, Engine) and not _is_clickhouse_client(engine):
            raise IncorrectParameter(f'"engine" must be a SQLAlchemy Engine (from create_engine()) '
                                     f'or a clickhouse-connect client, got {type(engine).__name__}.')

        # clickhouse-sqlalchemy: its driver opens a new session for every statement, and the ClickHouse
        # support is built on the clickhouse-connect client.
        if isinstance(engine, Engine) and engine.dialect.name == 'clickhouse':
            raise IncorrectParameter('ClickHouse is supported through clickhouse-connect: create the engine with '
                                     'a "clickhousedb://" URL or pass a clickhouse_connect client.')

        if self._external_transaction:
            self._validate_external_transaction(con, commit_all_steps, tracker, lease_options, lease_handle)

        if not isinstance(table_name, str) or table_name.strip() == '':
            raise IncorrectParameter(f'"table_name" must be a non-empty string, got {table_name!r}.')

        if delete_mode not in ('no', 'delete', 'mark', 'signal'):
            raise IncorrectParameter(f'''"delete_mode" must be one of 'no', 'delete', 'mark', 'signal', got {delete_mode!r}.''')
        if delete_mode == 'signal':
            if not isinstance(delete_signal_field, str) or not delete_signal_field.strip():
                raise IncorrectParameter("delete_mode='signal' requires a non-empty delete_signal_field name.")
            if delete_mark_field is not None:
                raise IncorrectParameter("delete_mark_field cannot be used with delete_mode='signal': "
                                         'signal mode physically deletes rows and does not mark them.')
            if delete_signal_field in (merged_on_field, inserted_on_field):
                raise IncorrectParameter('delete_signal_field cannot also be an audit timestamp field.')
        elif delete_signal_field is not None:
            raise IncorrectParameter("delete_signal_field can only be used with delete_mode='signal'.")

        # scalar string-or-None parameters
        for name, value in (('delete_mark_field', delete_mark_field),
                            ('merged_on_field', merged_on_field),
                            ('inserted_on_field', inserted_on_field),
                            ('schema', schema),
                            ('temp_schema', temp_schema),
                            ('source_table_name', source_table_name),
                            ('source_schema', source_schema)):
            if value is not None and not isinstance(value, str):
                raise IncorrectParameter(f'"{name}" must be a string or None, got {type(value).__name__}.')

        # list-of-strings-or-None parameters
        for name, value in (('key', key), ('skip_update_fields', skip_update_fields),
                            ('skip_compare_fields', skip_compare_fields)):
            if value is None:
                continue
            if not isinstance(value, list):
                raise IncorrectParameter(f'"{name}" must be a list of column names or None, '
                                         f'got {type(value).__name__}.')
            for item in value:
                if not isinstance(item, str):
                    raise IncorrectParameter(f'"{name}" must contain only column name strings, '
                                             f'got element {item!r} of type {type(item).__name__}.')

        if delete_mark_values is not None:
            if not isinstance(delete_mark_values, dict):
                raise IncorrectParameter(f'"delete_mark_values" must be a dict mapping column names to values '
                                         f'or None, got {type(delete_mark_values).__name__}.')
            for col in delete_mark_values:
                if not isinstance(col, str):
                    raise IncorrectParameter(f'"delete_mark_values" keys must be column name strings, '
                                             f'got key {col!r}.')

        if data_types is not None:
            if not isinstance(data_types, dict):
                raise IncorrectParameter(f'"data_types" must be a dict mapping column names to SQLAlchemy '
                                         f'types or None, got {type(data_types).__name__}.')
            for col, col_type in data_types.items():
                if not isinstance(col, str):
                    raise IncorrectParameter(f'"data_types" keys must be column name strings, got key {col!r}.')
                if not isinstance(col_type, types.TypeEngine):
                    raise IncorrectParameter(f'"data_types" value for column "{col}" must be a SQLAlchemy type '
                                             f'instance (e.g. String(100)), got {col_type!r}.')

        # boolean flags
        for name, value in (('can_create_table', can_create_table),
                            ('can_create_columns', can_create_columns),
                            ('can_create_schemas', can_create_schemas)):
            if not isinstance(value, bool):
                raise IncorrectParameter(f'"{name}" must be a boolean, got {type(value).__name__}.')

        # execution defaults
        if commit_all_steps is not None and not isinstance(commit_all_steps, bool):
            raise IncorrectParameter('"commit_all_steps" must be a boolean or None.')
        if not isinstance(bulk_load, bool):
            raise IncorrectParameter(f'"bulk_load" must be a boolean, got {type(bulk_load).__name__}.')
        if chunk_size is not None:
            if not isinstance(chunk_size, int) or isinstance(chunk_size, bool) or chunk_size <= 0:
                raise IncorrectParameter(f'"chunk_size" must be a positive integer or None, '
                                         f'got {chunk_size!r}.')

        if data is not None and source_table_name is not None:
            raise IncorrectParameter('Provide either "data" or "source_table_name", not both '
                                     '("data" is ignored when a source table is given).')

        if source_query is not None and (data is not None or source_table_name is not None):
            raise IncorrectParameter('"source_query" is mutually exclusive with "data" and "source_table_name".')

        if source_schema is not None and source_table_name is None:
            raise IncorrectParameter('"source_schema" is set, but "source_table_name" is not. '
                                     'The schema only says where the source table lives, so it has '
                                     'nothing to apply to on its own.')

        # Each of these columns is written by a rule of its own, so one column can not play two of
        # these roles at once: the merge would have to give it two different values in one statement.
        roles = (('delete_mark_field', delete_mark_field),
                 ('merged_on_field', merged_on_field),
                 ('inserted_on_field', inserted_on_field))
        for i, (name, value) in enumerate(roles):
            if value is None:
                continue
            for other_name, other_value in roles[i+1:]:
                if value == other_value:
                    raise IncorrectParameter(f'"{name}" and "{other_name}" are both set to column '
                                             f'"{value}". Each of them needs a column of its own.')


    def _check_key(self):
        if self.key is None or len(self.key)==0:
            if self.table is not None:
                self.key = [col.name for col in self.table.primary_key.columns]

        if self.key is None or len(self.key)==0:
            raise NoKeyError("No primary key: provide 'key' argument or set primary key in DB")
        else:
            for c in self.key:
                if c == self.delete_signal_field:
                    raise NoKeyError(f'Key field "{c}" cannot be used as the delete_signal_field.')
                elif c in self.special_fields:
                    raise NoKeyError(f'Key field "{c}" is a special field, which can not be used in the primary key.')
                elif c == self.delete_mark_field:
                    # The mark phase would run "UPDATE ... SET <key column> = <deleted value>",
                    # assigning the flag value to the key of every row missing from the source.
                    raise NoKeyError(f'Key field "{c}" is also the delete_mark_field, which can not be used '
                                     f'in the primary key: marking a row deleted would overwrite its key.')
                elif c not in self.data_fields:
                    raise NoKeyError(f'Key field "{c}" not found in data')
                elif c in self.new_fields and self.table is not None:
                    raise NoKeyError(f'Key field "{c}" is a new column, '+\
                                     f'but table "{self.table_full_name}" already exist, can not add primary key column.')


    def _insert_missing_data(self):
        if hook := self._dialect_hook('insert_new_rows'):
            return hook(self)

        start_time = time.perf_counter()
        first_pk_col = self.table.c[self.key[0]]
        
        source_fields = [self.temp_table.c[f] for f in self.data_fields]
        target_fields = [self.table.c[f] for f in self.data_fields]

        if self.merged_on_field is not None:
            source_fields.append(self._now().label(self.merged_on_field))
            target_fields.append(self.table.c[self.merged_on_field])

        if self.inserted_on_field is not None:
            source_fields.append(self._now().label(self.inserted_on_field))
            target_fields.append(self.table.c[self.inserted_on_field])

        if self.delete_mark_field is not None and not self.delete_mark_from_data:
            source_fields.append(literal(self.delete_mark_active_value).label(self.delete_mark_field))
            target_fields.append(self.table.c[self.delete_mark_field])

        join_conditions = []
        for key_col in self.key:
            join_conditions.append(self.table.c[key_col]==self.temp_table.c[key_col])
        on_clause = and_(*join_conditions)

        # A source row is "missing" when the outer-joined target row is absent (its PK is NULL).
        where_clause = first_pk_col.is_(None)
        if self.delete_signal_field is not None:
            where_clause = and_(where_clause, self._without_delete_signal(self.temp_table))

        # Optional caller-supplied guard: a missing source row is inserted only when it also
        # satisfies insert_condition. Reference merge.temp_table (and, for target lookups, a
        # separate alias of the target) — merge.table here is the NULL side of the outer join.
        if self.insert_condition is not None:
            where_clause = and_(where_clause, self.insert_condition)

        if self.dry_run:
            candidates = select(*[self.temp_table.c[k] for k in self.key]).select_from(
                self.temp_table.join(self.table, on_clause, isouter=True)).where(where_clause)
            unknown = {self.merged_on_field, self.inserted_on_field}
            values = {col.name: None if col.name in unknown else expr
                      for col, expr in zip(target_fields, source_fields)}
            self.inserted_row_count = _dry_run.count_and_record_candidates(self, 'inserted', candidates, values)
            self.insert_time = time.perf_counter() - start_time
            return
        select_stmt = select(*source_fields).join(self.table, on_clause, isouter=True).where(where_clause)

        insert_stmt = insert(self.table).from_select(target_fields, select_stmt)

        self.insert_sql = str(insert_stmt)

        self.inserted_row_count = self._write_target(insert_stmt, 'inserted')

        end_time = time.perf_counter()
        self.insert_time = end_time - start_time  


    def _delete_rows(self):
        if hook := self._dialect_hook('delete_rows'):
            return hook(self)

        start_time = time.perf_counter()
        delete_join_conditions = []
        for c in self.key:
            delete_join_conditions.append(self.table.c[c]==self.temp_table.c[c])
        delete_where_clause = and_(*delete_join_conditions)
        
        if self.delete_signal_field is None:
            where = not_(exists().where(delete_where_clause))
        else:
            where = exists().where(delete_where_clause, self._with_delete_signal(self.temp_table))
        if self.delete_condition is not None:
            where = and_(self.delete_condition, where)
        if self.dry_run:
            candidates = select(*[self.table.c[k] for k in self.key]).where(where)
            self.deleted_row_count = _dry_run.count_and_record_candidates(self, 'deleted', candidates)
            self.delete_time = time.perf_counter() - start_time
            return
        delete_stmt = delete(self.table).where(where)
                
        self.delete_sql = str(delete_stmt)

        self.deleted_row_count = self._write_target(delete_stmt, 'deleted')

        end_time = time.perf_counter()
        self.delete_time = end_time - start_time  


    def _mark_rows_missing_in_source(self):
        if hook := self._dialect_hook('insert_marked_rows'):
            return hook(self)

        start_time = time.perf_counter()
        update_join_conditions = []
        for c in self.key:
            update_join_conditions.append(self.table.c[c]==self.temp_table.c[c])
        update_where_clause = and_(*update_join_conditions)

        update_values = {}
        mark_field = self.table.c[self.delete_mark_field]
        update_values[mark_field] = self.delete_mark_deleted_value

        if self.merged_on_field is not None:
            merged_on_field = self.table.c[self.merged_on_field]
            update_values[merged_on_field]=self._now()

        # Caller-supplied columns written together with the mark (e.g. a load id), so that the
        # marking itself can be recorded and not just the flag.
        for col, value in self.delete_mark_values.items():
            update_values[self.table.c[col]] = value

        # Skip rows that are already marked as deleted, so repeated merges do not
        # re-mark them (inflating deleted_row_count and overwriting merged_on_field).
        where_conditions = [not_(exists().where(update_where_clause)),
                            mark_field.is_distinct_from(self.delete_mark_deleted_value)]
        if self.delete_condition is not None:
            where_conditions.append(self.delete_condition)
        if self.dry_run:
            candidates = select(*[self.table.c[k] for k in self.key]).where(*where_conditions)
            values = {col.name: (None if col.name == self.merged_on_field else
                                 value if isinstance(value, ColumnElement) else literal(value, type_=col.type))
                      for col, value in update_values.items()}
            self.deleted_row_count = _dry_run.count_and_record_candidates(self, 'deleted', candidates, values)
            self.delete_time = time.perf_counter() - start_time
            return

        update_stmt = update(self.table).values(update_values).where(and_(*where_conditions))
        
        self.delete_sql = str(update_stmt)
        
        self.deleted_row_count = self._write_target(update_stmt, 'deleted')

        end_time = time.perf_counter()
        self.delete_time = end_time - start_time  


    def _update_predicate(self, target, source, fields, manage_mark_reset, differs):
        """Value comparison only; callers always apply key, signal and ownership guards."""
        if self.force_update:
            # A timestamp alone is writable; never manufacture an empty SET or rewrite a key.
            return true() if fields or manage_mark_reset or self.merged_on_field is not None else None

        changes = []
        for name in fields:
            if name not in self.skip_compare_fields:
                left, right = target.c[name], source.c[name]
                changes.append(differs(left, right) if differs else left.is_distinct_from(right))
        if manage_mark_reset:
            mark = target.c[self.delete_mark_field]
            if self.dialect_name == CLICKHOUSE_DIALECT:
                changes.append(or_(mark != literal(self.delete_mark_active_value), mark.is_(None)))
            else:
                changes.append(mark.is_distinct_from(self.delete_mark_active_value))
        return or_(*changes) if changes else None

    def _update_not_matching_data(self):
        if not self.dry_run and (hook := self._dialect_hook('insert_changed_rows')):
            return hook(self)

        start_time = time.perf_counter()
        non_key_cols = [c for c in self.data_fields if c not in self.key and
                                                       c not in self.skip_update_fields]

        # The auto-managed delete flag still has to be reset to active when a marked-deleted row
        # reappears, even for key-only tables that have no value columns to compare/update.
        manage_mark_reset = self.delete_mark_field is not None and not self.delete_mark_from_data

        where_clause = self._update_predicate(self.table, self.temp_table, non_key_cols,
                                              manage_mark_reset, self._dialect_hook('differs'))
        if where_clause is None:
            self.updated_row_count = 0
            self.update_time = 0
            return

        join_conditions = []
        for c in self.key:
            join_conditions.append(self.table.c[c]==self.temp_table.c[c])
        on_clause = and_(*join_conditions)

        if self.delete_signal_field is not None:
            where_clause = and_(where_clause, self._without_delete_signal(self.temp_table))

        # Optional caller-supplied guard: a target row is updated only when it also satisfies
        # update_condition (e.g. a version guard that keeps the newest write).
        if self.update_condition is not None:
            where_clause = and_(where_clause, self.update_condition)

        if self.dry_run:
            candidates = select(*[self.table.c[k] for k in self.key]).select_from(
                self.temp_table.join(self.table, on_clause)).where(where_clause)
            values = {name: self.temp_table.c[name] for name in non_key_cols}
            if manage_mark_reset:
                values[self.delete_mark_field] = literal(self.delete_mark_active_value,
                                                         type_=self.table.c[self.delete_mark_field].type)
            if self.merged_on_field is not None:
                values[self.merged_on_field] = None
            self.updated_row_count = _dry_run.count_and_record_candidates(self, 'updated', candidates, values)
            self.update_time = time.perf_counter() - start_time
            return

        update_values = {self.table.c[c]: self.temp_table.c[c] for c in non_key_cols}

        if self.delete_mark_field is not None and not self.delete_mark_from_data:
            mark_field = self.table.c[self.delete_mark_field]
            update_values[mark_field]=self.delete_mark_active_value

        if self.merged_on_field is not None:
            merged_on_field = self.table.c[self.merged_on_field]
            update_values[merged_on_field]=self._now()

        # Keep guards on the row being updated, not a second scan of the target:
        # PostgreSQL READ COMMITTED must recheck them after a concurrent write.
        # SQLAlchemy renders UPDATE ... FROM or a multi-table UPDATE per dialect.
        update_stmt = update(self.table).values(update_values).where(on_clause, where_clause)
        self.update_sql = str(update_stmt)
        self.updated_row_count = self._write_target(update_stmt, 'updated')
        self.update_time = time.perf_counter() - start_time


    def _write_target(self, statement, phase) -> int:
        if self.returning is None:
            return self._execute_dml(statement)
        names = self.key if self.returning == 'keys' else [c.name for c in self.table.c]
        # Consume the result before committing and count the returned rows,
        # not the driver's rowcount (often unavailable for DML RETURNING).
        with self.conn.execute(statement.returning(*(self.table.c[name] for name in names))) as result:
            rows = getattr(self._changes, phase)
            rows.extend(dict(zip(names, row)) for row in result)
            return len(rows)

    def _execute_dml(self, statement) -> int:
        """Runs an INSERT, UPDATE or DELETE and returns the number of rows it changed."""
        if statement.is_insert and (self.dialect_name == 'duckdb' or self.conn.dialect.driver in INSERT_COUNT_AS_TEXT_DRIVERS):
            # These drivers lose the count of an INSERT built by SQLAlchemy, but report it for the same
            # INSERT sent as plain SQL, so that is how it goes to them:
            # - DuckDB knows no rowcount, it answers every DML statement with a row that holds the count, and
            #   SQLAlchemy closes the result of an INSERT without RETURNING unread.
            # - psycopg (3) reports -1 for INSERT ... SELECT.
            # - mysql-connector in its pure Python mode reports -1 for INSERT ... SELECT. It falls back to that
            #   mode by itself once pyarrow is loaded into the process, which pandas 3 does.
            # - Oracle's SQLAlchemy execution context loses INSERT ... SELECT's rowcount as well.
            # render_postcompile: a value list of in_() is expanded into its parameters only when SQLAlchemy
            # executes a statement itself, and would reach the driver as a __[POSTCOMPILE_...] placeholder.
            compiled = statement.compile(dialect=self.conn.dialect, compile_kwargs={'render_postcompile': True})
            params = compiled.construct_params()
            if compiled.positional:
                params = tuple(params[name] for name in compiled.positiontup)
            return _affected_rows(self.conn.exec_driver_sql(str(compiled), params))
        return _affected_rows(self.conn.execute(statement))


    def _load_table_metadata_from_db(self,table_name,schema):
        if hook := self._dialect_hook('reflect_table'):
            return hook(self, table_name, schema)
        table_exists = self.inspector.has_table(table_name, schema)
        if table_exists:
            table = Table(table_name, self.metadata, autoload_with=self._reflection_bind, schema=schema,
                               extend_existing=True)
            return table

            
    
    def _prepare_new_types(self):
        self._check_given_types()
        if self.source_query is not None:
            _source_query.resolve_types(self)
        elif self.type_of_data != 'table':
            self._detect_missing_data_types()
        self._adapt_types_to_dialect()

    def _target_definition(self):
        # autoincrement=False: the key value always comes from the source data, so the database must
        # not generate it. Left at its default, a single-column integer key is created as
        # AUTO_INCREMENT / SERIAL / IDENTITY - which turns a key of 0 into 1 on MySQL, leaves the
        # PostgreSQL sequence behind the rows that were written, and makes MS SQL reject the
        # explicit insert altogether.
        cols = [Column(c, self.data_fields[c], primary_key = c in self.key, autoincrement=False)
                for c in self.data_fields]

        special_cols = [Column(c, self.new_fields[c]) for c in self.new_fields if c not in self.data_fields]

        return Table(self.table_name, self.metadata, *cols, *special_cols, schema=self.schema)

    def _create_table(self):
        if hook := self._dialect_hook('create_table'):
            return hook(self)
        self.table = self._target_definition()
        for f in self.table.c:
            if f.primary_key:
                logger.info(f'Table field "{f.name}" - {f.type}, primary key')
            else:
                logger.info(f'Table field "{f.name}" - {f.type}')

        # Created on the merge connection rather than through the engine: with an in-memory SQLite
        # database a second connection is a different database, so the table has to be made here.
        # A schema change is committed on its own, whatever commit_all_steps says, and is kept
        # alone in its transaction - the commit before matters as much as the one after.
        # checkfirst=False on purpose: it would put an existence query in front of the CREATE, and
        # the two together form the multi-statement transaction that CockroachDB rejects under a
        # weak isolation level. The table is known to be missing - that is why we are here.
        self.conn.commit()
        self.table.create(self.conn, checkfirst=False)
        self.conn.commit()

 
    @staticmethod
    def _truncate_to_bytes(s, max_bytes):
        # Postgres limits identifiers by bytes, not characters. Truncate the byte
        # representation and drop any incomplete trailing multibyte sequence.
        encoded = s.encode('utf-8')
        if len(encoded) <= max_bytes:
            return s
        return encoded[:max_bytes].decode('utf-8', errors='ignore')

    def _temp_table_timestamp(self) -> str:
        """
        Timestamp for the staging table name, normally from the destination clock.

        Fall back to the local clock if the driver returns no usable timestamp.
        """
        value = self._database_time()
        if isinstance(value, str):
            # sqlite has no datetime type and returns CURRENT_TIMESTAMP as text.
            value = datetime.fromisoformat(value)
        if not isinstance(value, datetime):
            # Nothing usable came back: the name still has to be built, and a local timestamp is
            # a better fallback than no timestamp at all.
            logger.warning(f'Database returned no usable timestamp ({value!r}), '
                           'naming the staging table by the local clock')
            value = datetime.now()
        return value.strftime(TEMP_TABLE_TIMESTAMP_FORMAT)


    def _create_temp_table(self):

        # tmp_<yymmddHHMMSS>_<table>_<hex8>, see TEMP_TABLE_PREFIX. Prefix, timestamp, separators
        # and unique_id are ASCII (1 byte each), so their char length can be subtracted as bytes;
        # only the table name part is truncated, so the surrounding parts stay intact and parsable.
        prefix = TEMP_TABLE_PREFIX + self._temp_table_timestamp() + '_'
        suffix = '_' + self.unique_id
        max_bytes = MAX_TEMP_TABLE_NAME_LEN - len(prefix) - len(suffix)

        temp_table_name = prefix + self._truncate_to_bytes(self.table_name, max_bytes) + suffix

        if hook := self._dialect_hook('create_temp_table'):
            return hook(self, temp_table_name)

        # autoincrement=False for the same reason as in _create_table: the staging table is loaded
        # with the key values of the source, never with generated ones.
        cols = self._staging_columns()

        # As everywhere else, the schema change is kept alone in its own transaction.
        if not self._external_transaction:
            self.conn.commit()

        # A TEMPORARY table lives in the session's own local buffers, so the staging data never
        # enters shared_buffers: it neither evicts the real working set nor makes every DROP scan
        # the whole buffer pool, which is what an UNLOGGED table costs on a server with large
        # shared_buffers. It also disappears with the session, so a crashed process leaves nothing
        # behind. Rows survive the commits between merge phases: ON COMMIT PRESERVE ROWS is the default.
        # MySQL refuses to open a TEMPORARY table twice in one statement ("Can't reopen table"), which a
        # condition of exec() that reads merge.temp_table again makes it do. MariaDB has no such limit.
        is_mariadb = getattr(self.conn.dialect, 'is_mariadb', False)
        if self.dialect_name in TEMPORARY_STAGING_DIALECTS or is_mariadb:
            self.temp_table = Table(temp_table_name, self.metadata, *cols, schema = self.temp_schema, 
                                    prefixes=['TEMPORARY'], info={'session_temporary': True})
            self.temp_table.create(bind=self.conn, checkfirst=False)
        
        else:
            table_exists = self.inspector.has_table(temp_table_name, self.temp_schema)
            if table_exists:
                raise TempTableAlreadyExists(f'Temp table "{temp_table_name}" already exists in schema "{self.temp_schema}"')
            if self._borrowed_connection:
                # The borrowed-session inspector opened a transaction on conn. Keep CREATE
                # separate from the catalog check, as required by CockroachDB at READ COMMITTED.
                self.conn.commit()
            self.temp_table = Table(temp_table_name, self.metadata, *cols, schema = self.temp_schema)
            self.temp_table.create(bind=self.conn, checkfirst=False)

        if not self._external_transaction:
            self.conn.commit()


    def _staging_columns(self):
        columns = [Column(c.name, c.type, primary_key=c.name in self.key, autoincrement=False)
                   for c in self.table.c if c.name != self.delete_signal_field]
        if self.delete_signal_field is not None:
            columns.append(_delete_signal.staging_column(self.delete_signal_field))
        return columns


    @property
    def _staging_fields(self):
        if self.delete_signal_field is None:
            return tuple(self.data_fields)
        return (*self.data_fields, self.delete_signal_field)


    def _with_delete_signal(self, staging):
        return staging.c[self.delete_signal_field] == 1


    def _without_delete_signal(self, staging):
        return staging.c[self.delete_signal_field] == 0


    def _validate_staged_delete_signals(self):
        signal = self.temp_table.c[self.delete_signal_field]
        invalid = select(signal).where(signal == _delete_signal.INVALID).limit(1)
        if hook := self._dialect_hook('staged_delete_signal_is_invalid'):
            found = hook(self, invalid)
        else:
            found = self.conn.scalar(invalid) is not None
        if found:
            raise _delete_signal.invalid_value(self.delete_signal_field)


    def _insert_data_to_temp(self):
        if hook := self._dialect_hook('insert_data_to_temp'):
            return hook(self)

        if self.bulk_load:
            from . import _bulk_load
            loader = _bulk_load.loader_for(self)
            if loader is not None:
                return loader(self)

        start_time = time.perf_counter()

        for begin in range(0, self.total_row_count, self.chunk_size):
            end = min(begin + self.chunk_size, self.total_row_count)
            self._insert_rows_to_temp(begin, end)

        end_time = time.perf_counter()
        self.temp_insert_time = end_time - start_time       


    def _insert_rows_to_temp(self, begin, end):
        """Inserts rows begin..end of the incoming data into the staging table, row by row."""
        if self.type_of_data == 'list of dict':
            data_slice = self.data[begin:end]

        elif self.type_of_data == 'dict of list':
            data_slice = [dict(zip(self.data.keys(), vals))
                          for vals in zip(*[v[begin:end] for v in self.data.values()])]

        elif self.type_of_data == 'pandas':
            import numpy as np  # numpy is a hard dependency of pandas, so it is already loaded
            data_slice = self.data.iloc[begin:end]
            data_slice = data_slice.replace({np.nan: None})
            data_slice = data_slice.to_dict(orient='records')

        elif self.type_of_data == 'polars':
            data_slice = self.data.slice(begin, end - begin)
            data_slice = data_slice.to_dicts()

        else:
            return

        if self.delete_signal_field is not None:
            name = self.delete_signal_field
            signals = _delete_signal.python_values(self, begin, end)
            data_slice = [dict(row, **{name: value}) for row, value in zip(data_slice, signals)]
        self.conn.execute(insert(self.temp_table), data_slice)
        
    def _insert_source_table_to_temp(self):
        if hook := self._dialect_hook('insert_source_table_to_temp'):
            return hook(self)

        start_time = time.perf_counter()

        target_fields = [self.temp_table.c[f] for f in self._staging_fields]
        if self.source_query is not None:
            select_stmt = _source_query.select_rows(self)
        else:
            select_stmt = select(*_delete_signal.source_projection(self, self.source_table.c))
            if self.source_condition is not None:
                select_stmt = select_stmt.where(self.source_condition)
            from ._source_select import validate_source_select
            validate_source_select(select_stmt)
        insert_stmt = insert(self.temp_table).from_select(target_fields,select_stmt)
        self.total_row_count = self._execute_dml(insert_stmt)
        if self.source_query is not None and self.total_row_count < 0:
            self.total_row_count = self.conn.scalar(select(func.count()).select_from(self.temp_table))

        end_time = time.perf_counter()
        self.temp_insert_time = end_time - start_time  


    def _drop_temp_table(self):
        if hasattr(self, 'temp_table') and self.temp_table is not None:
            if self._borrowed_connection and (self.conn.closed or self.conn.invalidated):
                raise IncorrectParameter('Cannot drop staging on a closed or invalidated borrowed connection')
            if self.dry_run:
                logger.info('Dry run for "%s": cleaning up staging table "%s".',
                            self.table_full_name, self.temp_table.fullname)
            if hook := self._dialect_hook('drop_table'):
                hook(self, self.temp_table)
            # TEMPORARY tables (sqlite/mysql/mariadb) are visible only on the connection
            # that created them: dropping via the engine runs on another pooled connection
            # where the table does not exist, leaving it alive until the pool recycles.
            elif self._external_transaction:
                self.temp_table.drop(self.conn, checkfirst=False)
            elif hasattr(self, 'conn') and not self.conn.closed:
                # checkfirst=False for the same reason as on creation, and there is nothing to
                # check anyway: the name carries a unique id, so this table is ours and exists.
                self.conn.commit()
                self.temp_table.drop(self.conn, checkfirst=False)
                self.conn.commit()
            elif inspect(self.engine).has_table(self.temp_table.name, self.temp_table.schema):
                # The connection is gone, so this runs on another one from the pool. A TEMPORARY
                # table would not be visible there at all - only a regular staging table can still
                # be dropped. Existence is checked separately, so the DROP stays alone in its
                # transaction.
                self.temp_table.drop(self.engine, checkfirst=False)
            self.temp_table = None


# Backwards-compatible public name. Keep an alias, not a subclass, so identity,
# isinstance checks and imports from dbmerge.dbmerge retain the same behavior.
dbmerge = DBMerge


def drop_table_if_exists(engine,table_name,schema=None):

    """
    Additional routine to drop table in DB if it exists. Use carefully.
    """

    if schema is not None and engine.dialect.name=='sqlite':
        logger.warning('sqlite engine does not support schemas. ' 
                       f'Omitting parameter schema = "{schema}"')
        schema=None

    if schema is None:
        table_full_name = table_name
    else:
        table_full_name = schema+'.'+table_name

    inspector = inspect(engine)
    metadata = MetaData()
    table_exists = inspector.has_table(table_name, schema)
    if table_exists:
        # DROP needs the name only, and SQLAlchemy 2.1 can not reflect a DuckDB table at all (see duckdb.py).
        if engine.dialect.name == 'duckdb':
            table = Table(table_name, metadata, schema=schema)
        else:
            table = Table(table_name, metadata, autoload_with=engine, schema=schema)
        logger.debug(f'Deleting table "{table_full_name}"')
        # checkfirst=False: has_table above has already answered that question, and asking again
        # would put a second statement in the transaction that carries the DROP - which CockroachDB
        # rejects under a weak isolation level.
        table.drop(engine, checkfirst=False)

  
def format_ms(seconds):
    """Format seconds as a duration rounded to milliseconds; negative values show '-'."""

    milliseconds = round(seconds * 1000)
    if milliseconds < 0:
        return "-"
    
    seconds, ms = divmod(milliseconds, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    
    parts = []
    if hours:
        parts.append(f"{hours}h")
    if minutes:
        parts.append(f"{minutes}m")
    if seconds:
        parts.append(f"{seconds}s")
    if ms and milliseconds<1000:
        parts.append(f"{round(ms)}ms")

    if not parts:
        return "0ms"

    return " ".join(parts[:2])