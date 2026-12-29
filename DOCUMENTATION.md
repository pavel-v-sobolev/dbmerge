# DBMerge API Documentation

`DBMerge` performs bulk UPSERT by key: it inserts new rows and updates changed rows. It can also delete or mark missing rows when explicitly configured. Use it as a context manager so staging and connection resources are cleaned up. For runnable examples, see [DBMerge recipes](GUIDES.md).

---

## Class: `DBMerge`

`DBMerge` is the canonical class name. The legacy `dbmerge` import remains an alias
of the same class, from both `dbmerge` and `dbmerge.dbmerge`; existing code needs
no changes.

### Initialization: `__init__`

The initialization method prepares the database and internal structures before the actual merge operation occurs. 

**Key Preparation Steps:**
1. Inspects the target table and creates it if missing and `can_create_table=True`.
2. Adds missing columns if `can_create_columns=True`, using supplied or inferred types.
3. Creates a staging table. Preparation may commit DDL before `exec()` is called, even if execution later fails or cannot acquire a lease.

**Recommended Usage (Context Manager):**
```python
from dbmerge import DBMerge

with DBMerge(engine=engine, data=data, table_name="YourTable", key=["id"]) as merge:
    result = merge.exec()
```

#### Arguments

Supply exactly one input: `data`, `source_table_name`, or `source_query`.

- **`tracker`** *(MergeTracker | None, optional)*: Caller-owned journal. `None` disables tracking. Construct and close it with a context manager; see [tracking and leases](#optional-merge-tracking-and-leases).
- **`lease_options`** *(LeaseOptions | None, optional)*: Enable an execution lease; requires `tracker`. A busy lease or acquisition timeout raises `LeaseBusy` from `exec()`. Constructor DDL is outside this lease.
- **`lease_handle`** *(LeaseHandle | None, optional)*: Borrow an existing acquisition, usually `ctx.lease_handle` in a mart callback. Requires `tracker`; do not also supply `lease_options`.
  With a local journal, leased writes require transactions and recheck ownership before each target commit. Use `commit_all_steps=False` to roll back all target DML together on loss. External journals cannot protect a destination commit. See [leases](TRACKING_AND_MARTS.md#leases).
- **`use_safe_border`** *(bool, optional)*: Default `False`. Protect target rows at/after the destination's safe boundary from updates and marks. Requires `tracker`, a timestamp `merged_on_field`, and `delete_mode='no'` or `'mark'`; missing keys can still be inserted. See [tracking and marts](TRACKING_AND_MARTS.md).
- **`engine`** *(sqlalchemy.engine.Engine | clickhouse_connect client)*: The SQLAlchemy engine connected to your database. Tested with PostgreSQL, MariaDB/MySQL, SQLite, MS SQL, CockroachDB, DuckDB, ClickHouse and Oracle — [COMPATIBILITY.md](COMPATIBILITY.md) lists the drivers and versions. For ClickHouse it may also be a clickhouse-connect client — see [ClickHouse](#clickhouse). Oracle support has limitations — see [ORACLE.md](ORACLE.md).
- **`con`** *(Engine | Connection, optional, keyword-only)*: Alternative to `engine`. Supply exactly one. Use `engine=` for ordinary merges; use [`con=` with an open SQLAlchemy connection](#using-an-existing-connection) when you need a specific session or want to use your own transaction.
- **`table_name`** *(str)*: The name of the target table where data will be merged.
- **`data`** *(list[dict] | dict[str, list] | pd.DataFrame | pl.DataFrame | None, optional)*: The source data to merge. Accepts a list of dictionaries (e.g., `[{'col1': 'val1'}, ...]`), a dict of lists (e.g., `{'col1': ['val1', ...], ...}`) or a Pandas/Polars DataFrame. For a list of dictionaries, every row must have the same keys as the first one, and a DataFrame must not have two columns of one name: otherwise the values of a column would be lost, so either raises `IncorrectDataError`. A column the target computes itself (`GENERATED ALWAYS AS …`) can not be written, and raises `IncorrectParameter` when it comes in `data` (on DuckDB the database refuses it itself).
- **`delete_mode`** *(Literal['no', 'delete', 'mark', 'signal'], optional)*: Defines when to delete or mark target rows.
  - `'no'` (default): Do not delete or mark rows by absence.
  - `'delete'`: Physically delete target rows missing from the source.
  - `'mark'`: Mark target rows missing from the source in `delete_mark_field`.
  - `'signal'`: Physically delete only existing rows explicitly flagged in `delete_signal_field`. Target keys absent from the source are untouched.
  
  > Use `'delete'` or `'mark'` only for a complete snapshot of the intended scope. For a complete slice, pass `delete_condition` to `exec()`. For an incremental batch, use `'no'` or `'signal'`.
- **`delete_signal_field`** *(str | None, optional)*: Source-only column, required with `'signal'` and rejected in any other mode. `True` or integer `1` signals deletion; `False`, integer `0`, and `NULL` follow the normal merge path. Invalid values raise an error before target DML. Use a Boolean or integer source column (in pandas, use `boolean` or `Int64` for a nullable flag). The column is not created or written in the target. A signalled row is never inserted or updated, even when its key is unknown or `delete_condition` blocks the deletion. `delete_mark_field` and `use_safe_border` cannot be used with `'signal'`.
- **`delete_mark_field`** *(str, optional)*: The column used to flag a record as deleted. Must be a **Boolean** or **Integer** column. A row missing from the source is set to `True`/`1`; inserted or resurrected (reappeared) rows are set to `False`/`0`, so a flag DBMerge manages is never `NULL`. If this column is present in the incoming `data`, the supplied value is used as-is, `NULL` included. It must be a column of its own: it cannot be part of `key`, nor the same column as `merged_on_field` or `inserted_on_field`. On MySQL/MariaDB a `BOOLEAN` column is really `TINYINT(1)` and is read back as an integer, so the flag there is `0`/`1` rather than `False`/`True`.
- **`delete_mark_values`** *(dict[str, Any] | None, optional)*: Extra columns to write when a row is marked as deleted, as `{column name: value}`. Requires `delete_mode='mark'`. Without it, a marked row keeps the values of the last load that still contained it; with it, you can also record something about the marking itself — for example `delete_mark_values={'load_id': 42}` writes `42` into the `load_id` column of every row that disappeared from the source. The columns must exist in the target table. They cannot be part of `key` (that would rewrite the identity of the row being marked), and `delete_mark_field`, `merged_on_field` and `inserted_on_field` are managed automatically and cannot be listed here either.
- **`merged_on_field`** *(str | None, optional)*: The name of a timestamp column. Automatically updated to the current datetime whenever a row is inserted, updated, or marked as deleted. This column is always managed automatically: if present in the incoming `data`, the supplied values are ignored.
- **`inserted_on_field`** *(str | None, optional)*: The name of a timestamp column. Automatically set to the current datetime when a new row is initially inserted. It is ignored during updates or deletions. This column is always managed automatically: if present in the incoming `data`, the supplied values are ignored.
- **`skip_update_fields`** *(list, optional)*: A list of column names to exclude from the `UPDATE` operation. These fields will only be written during the initial `INSERT`. Such a column is also never compared, so a difference in it alone does not update the row — a column that is never written cannot be a reason to update it.
- **`skip_compare_fields`** *(list, optional)*: A list of column names that are written, but never compared. The row is updated only when some **other** column differs; then these columns are written together with the rest. A row whose only difference is in these columns is not updated at all, so `merged_on_field` is not bumped and the row does not look changed.

  Use it for a column that gets a new value on every load — a load id, an import timestamp — which would otherwise make every row look modified:

  ```python
  skip_compare_fields=['load_id']   # written on update, but never causes one
  ```

  The difference from `skip_update_fields` is what happens when the row does change: skipped-update columns are still not written and keep their inserted value, skipped-compare columns are written.
- **`force_update`** *(bool, keyword-only, default `False`)*: Update every eligible key match without comparing values. Use this to refresh `merged_on_field` on an identical replay, even for key-only input. `skip_compare_fields` has no effect in this mode. `skip_update_fields`, `inserted_on_field`, `update_condition`, safe borders, lease checks and delete signals still apply. With no writable fields, managed mark or merge timestamp there is no update. Inserts and missing-row handling do not change.

  Forced updates count as updates, including in preview and `returning`. They can fire triggers, generate extra writes and notify tracked consumers. ClickHouse writes a new version; its normal version ordering still applies. Timestamp precision is unchanged, so two writes may get the same timestamp.
- **`key`** *(list | None, optional)*: Column names that uniquely identify each source and target row. If omitted, DBMerge uses the existing target's primary key (`ORDER BY` on ClickHouse). Supply it when creating a target, even if the source table has a key of its own.

  The key is always supplied by your data, so a key column DBMerge creates is never a generated one: no `AUTO_INCREMENT`, `SERIAL` or `IDENTITY`. If you want the database to generate surrogate ids, add that column to your schema yourself — it is not part of the merge key.
- **`data_types`** *(dict[str, types.TypeEngine] | None, optional)*: A dictionary mapping target column names to SQLAlchemy types. DBMerge creates declared columns even when the current batch omits them. For example, `data=[{'id': 1}]` with `key=['id']` and `data_types={'name': String(100)}` creates both columns. A missing `name` is not compared or updated and allows an INSERT default; an explicit `name=None` supplies SQL NULL. Managed columns retain their normal behavior and `delete_signal_field` stays staging-only. Existing column types do not change. `can_create_table` and `can_create_columns` still control DDL. Undeclared source types are inferred as before.

  A type given here is authoritative: it is used exactly as written and is never substituted, even when the engine then refuses to create a column from it. Types that were auto-detected instead are adapted to the target engine where the generic type would not work — on MySQL/MariaDB a string of unknown length becomes `LONGTEXT`, on MySQL/MariaDB/MS SQL/DuckDB a number of unknown precision becomes a double (DuckDB would round it to three decimal places), and on MySQL/MariaDB/MS SQL a datetime keeps its microseconds.

  On MySQL/MariaDB a **string column of the merge key** must be given an explicit length here: InnoDB indexes at most 3072 bytes per key, shared by all of its columns, so no default length is safe.
- **`schema`** *(str | None, optional)*: The database schema of the target table. Defaults to `None` (uses the database default schema, e.g., `public` in PostgreSQL). Ignored by SQLite. **Required** for MariaDB/MySQL (must be set to your database name). On ClickHouse it is a database, and defaults to the current database of the connection.
- **`temp_schema`** *(str | None, optional)*: The schema where the temporary staging table will be created. Defaults to `schema`. The table is named `tmp_<yymmddHHMMSS>_<table>_<hex8>` and dropped when the context manager exits — see [The Staging Table](#the-staging-table) for the naming rules and for how it is created on each engine. Quietly ignored on PostgreSQL and DuckDB, which keep temporary tables in a schema of their own, and on ClickHouse whenever the staging table is a temporary one there.
- **`source_table_name`** *(str | None, optional)*: If provided, data will be sourced directly from another existing database table or view instead of Python memory. Mutually exclusive with `data` — passing both raises `IncorrectParameter`. A column the target computes itself (`GENERATED ALWAYS AS …`) is left out: the target computes it anyway. On ClickHouse it can also be a table of a PostgreSQL or MySQL database attached to ClickHouse — see [Source tables on ClickHouse](#source-tables-on-clickhouse).
- **`source_schema`** *(str | None, optional)*: The database schema of the source table or view (only with `source_table_name`).
- **`source_query`** *(str | SelectBase | TextClause | None, keyword-only)*: Load from a query instead of `data` or `source_table_name`. Do not pass `source_schema` with a query; qualify input tables in the query itself. See [Source queries](#source-queries).
- **`can_create_table`** *(bool, optional)*: Defaults to `True`. Allows the module to automatically create the target table if it does not exist.
- **`can_create_columns`** *(bool, optional)*: Defaults to `True`. Allows the module to append missing columns to the target table.
- **`can_create_schemas`** *(bool, optional)*: Defaults to `True`. Allows the module to automatically create the target schema in the database if it does not exist.
- **`commit_all_steps`**, **`chunk_size`**, **`bulk_load`**: Constructor defaults for [`exec()`](#execution-exec). For each option, an explicit execution value overrides the constructor; `None` uses the constructor setting. The constructor defaults are `False`, `None` (select the backend/loader default), and `True`, respectively.
- **`retry_count`**: Additional attempts after the first, not the total number of attempts. `None` selects the backend policy described below; `0` disables DBMerge retries, not retries internal to a driver.
- **`dry_run`** *(bool, keyword-only)*: Defaults to `False`. Report planned target schema changes and count candidate rows without writing to the target. Staging is still created and loaded. See [Previewing a merge](#previewing-a-merge).
- **`returning`** *(`None` | `'keys'` | `'rows'`, keyword-only)*: Defaults to `None`. Collect affected rows or their merge keys in `result.changes`. In a dry run, these are candidates. See [Returning affected rows](#returning-affected-rows).

#### Using an existing connection

`con=engine` is equivalent to `engine=engine`. If `con` is an open synchronous SQLAlchemy `Connection`, DBMerge uses that session for metadata, staging, and writes. It does not close or replace the connection. Keep it open and do not run unrelated work on it or change its transaction until the merge context exits.

- **No active transaction when constructing `DBMerge`:** DBMerge manages its transactions on that connection, including `commit_all_steps`. Use this to access session-local objects such as a temporary source table that survives a commit.
- **Active transaction when constructing `DBMerge`:** You own the transaction, even if a previous statement opened it implicitly. This mode is supported on **PostgreSQL and SQLite**, without `AUTOCOMMIT`, and requires an existing target. DBMerge does not create target schemas, tables or columns in this mode. It uses a savepoint for its staging and writes, releases it on success, and rolls it back if the merge fails or the context exits without executing. Your outer transaction still needs a commit or rollback. Omit `commit_all_steps` in both the constructor and `exec()`; neither `True` nor `False` applies.

```python
with (
    engine.begin() as conn,
    DBMerge(con=conn, data=data, table_name="orders", key=["id"]) as merge,
):
    result = merge.exec()
```

On SQLite, the `sqlite3` driver must also be in an actual transaction. In legacy transaction mode, `conn.begin()` or a `SELECT` alone is not enough. On a fresh connection, call `conn.exec_driver_sql("BEGIN")` before constructing `DBMerge` and commit or roll back on `conn` afterward. Prior DML that already started a SQLite transaction also suffices. Another option on Python 3.12+ is `connect_args={"autocommit": False}` when creating the engine; with that setup, use the `engine.begin()` example above without issuing a second `BEGIN`. If you need to use `conn` before or after the merge within the same transaction, keep the two `with` blocks separate.

`MergeTracker`, `MartLoop` and `Lease` still take an `Engine`. Do not attach a tracker or lease to a merge in an external transaction, or pass that merge to `tracker.exec_merge()`. To journal it, use `tracker.exec(operation, ...)` with a callback that opens and commits the data transaction before returning. A mart callback likewise must commit before returning or yielding a completed rebuild block.

When using a supplied `Connection`, CockroachDB serialization errors are not retried on a fresh connection. SQL Server accepts a supplied `Connection` only if no transaction is active; DBMerge then manages the transactions on that connection. With `mssql-python` this uses ordinary inserts to keep the staging load on the supplied connection. `engine=` and `con=engine` still allow the native bulk copy, which opens a second connection.

#### Exceptions

All exceptions subclass `RuntimeError`, and can be imported from the package root (`from dbmerge.dbmerge import …` works as well):

```python
from dbmerge import IncorrectParameter, IncorrectDataError, NoKeyError, TableNotFoundError, TempTableAlreadyExists
```

- **`IncorrectParameter`**: arguments are wrong, missing, or conflict with each other (two roles on one column, `delete_mark_values` pointing at a key or managed column, a non-boolean `commit_all_steps`, `source_schema` without `source_table_name`, a column the target computes itself brought in `data`).
- **`NoKeyError`**: no usable merge key could be determined, or a key column is also used for another role.
- **`IncorrectDataError`**: the input data has an unsupported shape (rows of a list of dicts with different keys, two DataFrame columns of one name), a column type could not be resolved, or on ClickHouse a value does not fit its column (the error names the column and the row).
- **`TableNotFoundError`**: the target table does not exist and `can_create_table=False`.
- **`TempTableAlreadyExists`**: a staging table with the generated name already exists.

#### Instance Attributes (Available after initialization)
- **`table`**: The SQLAlchemy `Table` object representing your target table.
- **`temp_table`**: The SQLAlchemy `Table` object representing the temporary staging table.
- **`source_table`**: The source table/view for `source_table_name`, the query subquery for `source_query`, or `None` for Python `data`. Use its `.c` collection for `source_condition`.

---

### Execution: `exec()`

Call `exec()` once per merge. After execution completes or fails during the merge phases, open a new instance to run again. If lease acquisition raises `LeaseBusy` before execution starts, the still-open instance can be retried.

**Execution Workflow:**
1. Inserts the source data into the temporary staging table.
2. **Update:** Updates eligible matching rows when values differ, or on every match with `force_update=True`.
3. **Insert:** Copies rows from the temporary table to the target table that do not currently exist.
4. **Delete / Mark (opt-in):** Deletes or marks target rows whose keys are absent from staging, or deletes explicitly signalled keys in `signal` mode, subject to `delete_condition` if supplied.

Because updates run before deletes, a `UNIQUE` constraint on columns other than the key can stop a valid snapshot. When a value moves to another row while the row that holds it now leaves the source — code `'B'` goes from row 2, which is deleted, to row 1 — the update meets the old row 2 still in place and fails with an `IntegrityError`. Such a change takes two merges, or the constraint has to be checked differently.

**Scoped Deletion Example:**
If you load data in chunks (e.g., monthly snapshots), you can restrict the deletion scope using the `delete_condition` argument so that it only affects the relevant timeframe.

```python
from datetime import date

with DBMerge(data=data, engine=engine, table_name="YourTable", delete_mode='delete') as merge:
    # Restrict deletion scope to January 2025
    condition = merge.table.c['Date'].between(date(2025, 1, 1), date(2025, 1, 31))
    result = merge.exec(delete_condition=condition)
```

**Conditional Update Example:**
By default the update phase overwrites a target row whenever any field differs from the source. Pass an `update_condition` to restrict which rows may be overwritten. For example, keep rows a user has marked as protected and refresh everything else:

```python
with DBMerge(data=data, engine=engine, table_name="YourTable") as merge:
    # Never overwrite rows flagged as protected in the target table.
    result = merge.exec(update_condition=merge.table.c['is_protected'] == False)
```

Rows that fail the condition are simply filtered out of the set of rows to update — they are left untouched (never deleted). The condition applies to the update phase only; the insert phase still inserts rows that are missing from the target. You can also compare the incoming value against the stored one (e.g. only overwrite when `merge.temp_table.c['updated_at'] >= merge.table.c['updated_at']`) to keep the freshest write.

**Conditional Insert Example:**
By default the insert phase adds every source row that is missing from the target. Pass an `insert_condition` to restrict which of those rows are inserted:

```python
with DBMerge(data=data, engine=engine, table_name="YourTable") as merge:
    # Insert only rows with a positive amount.
    result = merge.exec(insert_condition=merge.temp_table.c['amount'] > 0)
```

Build the condition on `merge.temp_table` (the row being inserted). Do **not** reference `merge.table` directly here — during insert the target row is absent (`NULL`) by definition. To look at *other* target rows, use a correlated `EXISTS` over a separate alias of the target:

```python
from sqlalchemy import exists

with DBMerge(data=data, engine=engine, table_name="YourTable") as merge:
    # Skip inserting into a category that already has a locked row.
    g = merge.table.alias()
    guard = ~exists().where((g.c['category'] == merge.temp_table.c['category']) & (g.c['locked'] == True))
    result = merge.exec(insert_condition=guard)
```

#### Arguments
- **`delete_condition`** *(ColumnElement, optional)*: An SQLAlchemy binary expression used in the `WHERE` clause during the delete/mark phase. Essential for chunked or partitioned data syncs.
- **`source_condition`** *(ColumnElement, optional)*: Filter the rows from `source_table_name` or the output of `source_query`, using `merge.source_table.c`.
  For Python `data`, filter the input before constructing the merge.
  Build it on `merge.source_table`, not `merge.table` (the destination). A disconnected
  outer `FROM`, such as a destination-only filter that silently creates a cross join,
  raises `IncorrectParameter` before staging INSERT or destination DML. Linked JOINs,
  aliases and nested `IN`/`EXISTS` queries remain supported. Use `delete_condition`
  with `merge.table` to limit destination deletions. Staging DDL may already have
  occurred in the constructor. This validation is not a guarantee of correct filter semantics.
- **`update_condition`** *(ColumnElement, optional)*: An SQLAlchemy binary expression added to the `WHERE` clause of the update phase. A target row must satisfy this condition even with `force_update=True`. Build it on `merge.table` (target) and `merge.temp_table` (staging).
- **`insert_condition`** *(ColumnElement, optional)*: An SQLAlchemy binary expression added to the `WHERE` clause of the insert phase. A source row missing from the target is inserted only when it also satisfies this condition. Build it on `merge.temp_table` (the row being inserted); to inspect other target rows use a correlated `EXISTS` over `merge.table.alias()`.
- **`retry_count`** *(int | None, keyword-only)*: `None` inherits the constructor setting. A non-negative integer overrides it for this execution. With `retry_count=2` the limit is three attempts. Constructor setup and journal operations are outside this retry budget.
  - CockroachDB defaults to five retries of the data phases on serialization failure (`40001`), with a new connection and reloaded staging. Earlier step commits are not undone; prefer the default single data commit.
  - ClickHouse defaults to three retries shared across all data phases. After a transport error, including a lost target response, DBMerge recreates staging, re-reads the source and repeats update, insert and delete/mark. Earlier writes are not rolled back. Unchanged rows are normally skipped; `force_update=True` can write extra versions and advance timestamps. Set `retry_count=0` if replay is unsafe. Counts and timings reflect only the last successful attempt. `MergeTracker` also reports a change when an earlier attempt may have written to the target.
  - Base delays double from 5 s up to 60 s for ClickHouse and from 50 ms up to 1 s for CockroachDB. Random jitter of ±20% applies after capping. DBMerge logs `WARNING` before each retry (table, phase, exception type, retry number and delay) and one `ERROR` when a retryable failure exhausts the budget, then re-raises the original exception.
  - Other dialects and borrowed SQLAlchemy connections default to zero and reject positive counts. Negative counts, booleans and non-integers are invalid.
- **`commit_all_steps`** *(bool | None, optional)*: `None` uses the constructor setting (normally `False`). If `True`, the staging load and each target phase commit separately. If `False`, a transactional backend commits the data once after all phases complete. Pass a boolean, not a string such as `'false'`.

  It applies to the **data only**, and only when DBMerge manages the transaction. In that case, schema changes — creating the target table, adding columns, creating and dropping the staging table — commit separately, so `commit_all_steps=False` does not make them roll back with the data.

  It has no effect on ClickHouse, which has no transactions: every statement there is final as soon as it runs.
- **`chunk_size`** *(int, optional)*: Defaults to `10000`; to `100000` for the bulk copy of mssql-python, where every chunk opens a connection of its own; and to `1000000` on ClickHouse, where every insert creates a new part of the table and small ones are costly. Defines the batch size when inserting raw data (from lists of dicts, dicts of lists or Pandas/Polars DataFrames) into the temporary table to avoid memory/query-size limits. Must be a positive integer.
- **`bulk_load`** *(bool, optional)*: Defaults to `True`. Loads the staging table in bulk where the database and its driver allow it — `COPY FROM STDIN` on PostgreSQL and CockroachDB, bulk copy with mssql-python, `fast_executemany` with pyodbc, Arrow on DuckDB — instead of SQLAlchemy's row by row `INSERT`. The values stored are the same either way — except on CockroachDB, whose COPY does not apply the limits of column types (see [CockroachDB](COMPATIBILITY.md#cockroachdb)); `False` turns it off. ClickHouse always loads in bulk. See [Bulk Staging Load](COMPATIBILITY.md#bulk-staging-load) for each driver, the speed-ups, and the data that still goes row by row.

#### Execution Results & Statistics
`exec()` returns a `mergeResult` dataclass. The same statistics are also available as attributes on the `dbmerge` instance after `exec()` completes.

Fields of the returned `mergeResult` (and matching instance attributes):

- **`total_row_count`**: Total number of rows processed from the source data.
- **`inserted_row_count`**: Number of new rows inserted into the target table.
- **`updated_row_count`**: Number of existing rows successfully updated.
- **`deleted_row_count`**: Number of rows deleted (or flagged as deleted).
- **`total_time`**: The sum of `temp_insert_time`, `insert_time`, `update_time` and `delete_time`, in seconds. Schema changes, commits and the cleanup of the staging table are not part of it.
- **`temp_insert_time`**: Time taken (in seconds) to load data into the temporary table.
- **`insert_time`**: Time taken (in seconds) to perform the target `INSERT` step.
- **`update_time`**: Time taken (in seconds) to perform the target `UPDATE` step.
- **`delete_time`**: Time taken (in seconds) to perform the `DELETE` or `MARK` step.
- **`table_created`**: `True` when this merge created the target table. Its columns are **not** listed in `added_fields` — there was no previous version of the table to add them to.
- **`added_fields`**: A `{column name: SQLAlchemy type}` mapping of the columns this merge added to an already existing target table. The type is the one the column was really created with, after any adjustment made for the target engine — so on MySQL/MariaDB a string of unknown length appears as `LONGTEXT`, not as the generic `String`. The automatically managed columns (`merged_on_field`, `inserted_on_field`, and an auto-managed `delete_mark_field`) are left out — they carry no source data. A delete flag supplied in `data` is a data column and is reported. With `can_create_columns=False` the mapping stays empty: the missing columns are dropped from the merge instead of being created.
- **`dry_run`**, **`schema_plan`**: Identify preview results and their planned target DDL. `schema_plan` is `None` on a real run.
- **`changes`**: A `MergeChanges` result with `inserted`, `updated` and `deleted` lists, or `None` if `returning` was not requested.

`table_created` and `added_fields` are known once the context manager is entered, so they can also be read off the `dbmerge` instance before `exec()`.

They exist for consumers that maintain a derived dataset incrementally from a `merged_on_field` watermark. Such a consumer can not notice a new column on its own: the watermark only moves on rows whose **values** changed, and adding a column changes no values — every row already in the table keeps its old timestamp and stays outside the increment. `added_fields` is that missing signal, and is typically used to flag the derived dataset for a full recalculation:

```python
with DBMerge(engine=engine, data=data, table_name="Facts", merged_on_field='merged_on') as merge:
    result = merge.exec()

if result.added_fields:
    logger.info(f"Facts gained columns {result.added_fields} - marts built on it need a full rebuild")
```

The executed SQL statements are exposed only on the `dbmerge` instance (not in `mergeResult`):

- **`insert_sql`**: The `INSERT` statement of the insert phase, as SQLAlchemy renders it, with placeholders in place of the values.
- **`update_sql`**: The `UPDATE` statement of the update phase, rendered the same way.
- **`delete_sql`**: The `DELETE` (or mark) statement of the delete phase, rendered the same way.

---

## Previewing a merge

```python
with DBMerge(engine=engine, table_name="Facts", data=data, key=["id"],
             delete_mode="delete", dry_run=True, returning="keys") as merge:
    result = merge.exec(delete_condition=merge.table.c.id >= 100)
    print(result.schema_plan)
    print(result.inserted_row_count, result.updated_row_count, result.deleted_row_count)
    print(result.changes.deleted)
```

A dry run reads and stages the source normally, including `source_condition` and the selected bulk loader. It does not create the target schema or table, add target columns, or write target rows. Staging still requires its usual privileges; if its schema does not exist, point `temp_schema` at an existing one where applicable. Normal staging cleanup applies, including the possibility of leftover regular staging after abrupt process termination. The preview does not use tracking, leases or `use_safe_border`.

`MergeSchemaPlan.create_schema` is the name of the missing target schema (if any). `create_table` indicates a missing target. `columns` maps names to SQLAlchemy types for the whole new table or just the planned additions to an existing one, including managed columns. `skipped_columns` lists columns omitted because `can_create_columns=False`. If an operation is blocked, `blocked_reason` explains why; staging and candidate counts are skipped, so zero counts in that case are not a no-op prediction. `table_created` and `added_fields` report only actual changes and are always empty in a dry run.

The row counts are predictions, not a reservation or a test of target constraints. Each phase reads the unchanged target at the applicable isolation level: an insert guard that reads a row changed by the update phase could behave differently in a real merge. Concurrent changes can also alter the result. A dry run does not execute target triggers or verify write privileges, DDL, or DML constraints against the target. Build SQLAlchemy conditions from the merge's `table`, `temp_table` and `source_table`; raw SQL naming the physical target cannot be redirected to the preview's logical schema. As with ordinary merges, use trusted, side-effect-free SQL for source queries and conditions.

Enable `INFO` on the `dbmerge` logger to see the target DDL plan and any blockers during construction, then staging activity and predicted counts during execution. The summary distinguishes deleting, marking as deleted, and deletion being disabled. These diagnostics do not include row values.

See [feature compatibility](COMPATIBILITY.md#preview-and-returning) for supported backends.

## Returning affected rows

Use `returning="keys"` for dictionaries containing just the merge-key columns (including every component of a composite key), or `returning="rows"` for row images. The lists are not ordered. A successful no-op returns empty lists; the default `returning=None` does not collect rows.

| List | Row image |
|---|---|
| `inserted` | After insertion |
| `updated` | After update, including reactivation of a marked row |
| `deleted`, `delete_mode="delete"` or `"signal"` | Before removal |
| `deleted`, `delete_mode="mark"` | After marking; rows already marked are omitted |

In a regular PostgreSQL, SQLite, CockroachDB, DuckDB or SQL Server merge, rows come from the DML statement itself (`RETURNING`, or `OUTPUT` on SQL Server). This is not a journal of cascades, trigger side effects, or later changes. In particular SQLite does not include subsequent `AFTER` trigger changes in the returned row image. With a caller-owned transaction, the returned rows are not committed until the caller commits. A failed merge raises rather than returning a partial change list, even if earlier phases were committed.

SQL Server rejects targets with enabled DML triggers when real `returning` is requested, even if the input would not fire that trigger. `dry_run` can still preview such a target without firing the trigger. SQL Server's normal `OUTPUT` restrictions also apply to returned columns, for example computed columns that use data-accessing scalar functions; use `returning="keys"` if only a non-key column is incompatible.

With `dry_run=True`, the same lists describe candidates. Row images combine staged assignments and values from the unchanged target; columns whose values are only known at write time (for example new audit timestamps, generated columns recomputed on write, or omitted columns with server defaults) are left out. A known SQL `NULL` is represented by `None`.

The collected lists are materialized in memory. Prefer `"keys"` for smaller results or `None` for counts only on large merges. `chunk_size` controls staging loads, not the size of `changes`.

## The Staging Table

Every merge loads its input into a staging table. DBMerge attempts to drop it after execution or on context exit if execution did not run. The name follows a fixed shape:

```
tmp_260823224826_Facts_0472030e
│   │            │     └─ random hex, keeps parallel merges of one table apart
│   │            └─ the target table name
│   └─ creation time, yymmddHHMMSS
└─ fixed prefix marking the table as disposable
```

The prefix identifies staging tables, the timestamp helps estimate their age, and the random suffix reduces collisions between concurrent merges. The timestamp comes **before** the table name so a listing sorted by name groups tables by creation time.

**Why the name carries a timestamp at all:** PostgreSQL records no creation time for a table, so the name is the only place it can live. That is what makes a leftover recognizable — see below.

The timestamp normally comes from the destination database clock and follows its time zone rules; DBMerge falls back to the local clock if no usable database timestamp is returned. It is independent of the tracking clock used for audit columns during a tracked merge.

**Length.** The whole name is kept within 58 bytes, leaving room under PostgreSQL's 63-byte identifier limit for the `_pkey` suffix it adds to the primary key. Only the middle part — the target table name — is shortened, so the prefix, timestamp and suffix always stay intact and the name stays parsable. Truncation counts bytes, not characters, and never splits a multibyte character:

```
tmp_260823224826_Fact1Fact2Fact3Fact4Fact5Fact6Fa_7c7f55e5     58 bytes
tmp_260823194756_Продажи_по_магази_d15633ca                    58 bytes
```

**Lifetime.** On PostgreSQL, SQLite, MariaDB and DuckDB the staging table is a real `TEMPORARY` table: it belongs to the session that created it, is invisible to every other connection, and the database removes it when that session ends — so even a process killed mid-merge leaves nothing behind. On ClickHouse it is a `TEMPORARY` table too, except in the cases listed under [ClickHouse](#the-staging-table-on-clickhouse).

On PostgreSQL this also keeps the staging data out of `shared_buffers` entirely; it is cached in the session's own `temp_buffers` instead. Two things follow on a busy server: the staging data never evicts the real working set, and dropping the table does not make PostgreSQL scan the whole buffer pool (a cost that grows with `shared_buffers` and is paid again on every standby replaying the drop). Measured on a 14 MB staging table: an `UNLOGGED` table occupied 1277 pages of `shared_buffers`, a `TEMPORARY` one occupied none, with no difference in merge time.

Because PostgreSQL keeps temporary tables in its own per-session schema, `temp_schema` does not apply there and is quietly ignored. The same holds for DuckDB, which keeps them in its `temp` catalog.

**Leftovers** can outlive the session on MS SQL Server, CockroachDB, MySQL, or ClickHouse when staging is a regular table. Oracle's [global temporary table](ORACLE.md#implementation) also leaves a definition if cleanup cannot run, but its rows are session-private. MySQL uses a regular table so statements can reference staging more than once (`Can't reopen table` otherwise). The name helps identify candidates for cleanup. For example, on a backend with PostgreSQL-style catalog and date functions:

```sql
-- staging tables older than a day, in creation order
SELECT table_name FROM information_schema.tables
WHERE table_schema = 'tmp'
  AND table_name LIKE 'tmp\_%'
  AND substring(table_name, 5, 12) < to_char(now() - interval '1 day', 'YYMMDDHH24MISS')
ORDER BY table_name;
```

Do not drop a staging table just because it looks old: a long-running merge is still using it. Compare against the age of the merges you actually run.

Should the staging table fail to drop when the merge ends, DBMerge logs a warning with its name only if the table can outlive the database session. A session-scoped `TEMPORARY` table is cleaned up when the session ends. A drop failure does not raise: the data of a merge that succeeded is committed already, and the error of a merge that failed must not be replaced.

---

## Audit Timestamps

Without a tracker, `merged_on_field` and `inserted_on_field` are filled by the destination database's current-time function. With a tracker (including `tracker.exec_merge(merge)`), DBMerge reads the **tracker engine's clock before each write phase** and binds that timestamp into the destination SQL. This avoids using different clocks for the journal and audit columns when, for example, PostgreSQL tracks a ClickHouse merge. Destination column precision/timezone rules still apply; use compatible timestamp types and UTC sessions across engines. `inserted_on_field` remains unchanged on updates.

These are database-clock timestamps, not commit timestamps. A transaction can commit after its audit timestamp. The exact time zone and resolution depend on the clock and column type.

When DBMerge creates the audit column itself, it creates a **naive** timestamp (`DATETIME`, or `timestamp without time zone` on PostgreSQL), so the offset the clock function carried is dropped at write time. The table below describes that default.

You can change it by giving the column a timezone-aware type instead — either pre-create it in your schema, or pass `data_types={'Merged On': DateTime(timezone=True)}`. On PostgreSQL and CockroachDB the column then becomes `timestamptz`, `now()` supplies a real offset, and the instant is preserved:

```python
from sqlalchemy import DateTime

with DBMerge(engine=engine, data=data, table_name="Facts", key=['id'],
             merged_on_field='Merged On',
             data_types={'Merged On': DateTime(timezone=True)}) as merge:
    result = merge.exec()
# stored: 2026-08-12 22:26:34.416479+03:00
```

This does not help everywhere: MySQL/MariaDB have no type that stores an offset, and on MS SQL `CURRENT_TIMESTAMP` itself returns a value without one, so a `datetimeoffset` column would merely label server-local time as UTC.

| Engine | Emitted SQL | Timezone of the stored value | Resolution |
|---|---|---|---|
| PostgreSQL | `now()` | session `TimeZone` — `now()` returns a `timestamptz`, which the naive column converts to local time and strips | microseconds |
| CockroachDB | `now()` | session `TimeZone`, which defaults to UTC | microseconds |
| MySQL / MariaDB | `NOW(6)` | server/session `time_zone` | microseconds |
| SQLite | `CURRENT_TIMESTAMP` | **always UTC** | whole seconds |
| MS SQL Server | `CURRENT_TIMESTAMP` | server timezone | ~3.3 ms (it returns a `datetime`) |
| DuckDB | `now()` | session `TimeZone`, which defaults to the local timezone of the machine | microseconds |
| ClickHouse | `now64(6)` | stores the instant; shown in the column's timezone, or else the server's | microseconds |

Two consequences worth planning around:

- **Do not assume a naive timestamp means UTC.** SQLite's clock is UTC; other backends follow the clock and storage rules above. Use compatible UTC settings, or a timezone-aware column where the engine preserves the instant.
- **Resolution limits incremental reads.** `WHERE merged_on > :watermark` can miss rows written in the same tick or committed after a read with an earlier audit timestamp. Re-read an overlapping window with an idempotent consumer, or use a change cursor that reflects commit order. Adding a row key is useful for paging a stable result, not for detecting later writes with the same timestamp.

For untracked PostgreSQL and CockroachDB merges, `now()` returns the *transaction* start time. Separate phase commits can produce different update and insert timestamps; a single data transaction shares one timestamp. Tracked merges sample the tracking database clock separately before each write phase.

If you need a single timestamp with guaranteed semantics across every engine, do not use these parameters — pass your own column in `data` with a value you computed (e.g. `datetime.now(timezone.utc)`), and it will be stored as an ordinary field.

---

## Geographic coordinates

For portable storage, use separate `longitude` and `latitude` columns. This works across the DBMerge database matrix and supports missing coordinates. `Numeric(11, 8)` with Python `Decimal` values is one option; SQLite uses numeric affinity and does not enforce decimal precision or scale. Coordinate bounds and the coordinate reference system are the application's responsibility.

```python
from decimal import Decimal
from sqlalchemy import Numeric
from dbmerge import DBMerge

with DBMerge(
    engine, "places", key=["id"],
    data=[{"id": 1, "longitude": Decimal("-122.4194"), "latitude": Decimal("37.7749")}],
    data_types={"longitude": Numeric(11, 8), "latitude": Numeric(11, 8)},
) as merge:
    merge.exec()
```

DBMerge also supports native point columns on PostgreSQL and ClickHouse. For both, use `(longitude, latitude)` if storing GPS coordinates by convention; neither column type stores a CRS or validates latitude and longitude. Use an ordinary column such as `id` as the merge key.

```python
from dbmerge import DBMerge
from dbmerge.postgresql import Point

with DBMerge(
    postgres_engine, "places", key=["id"],
    data=[{"id": 1, "location": (-122.4194, 37.7749)}],
    data_types={"location": Point()},
) as merge:
    merge.exec()
```

- **PostgreSQL:** `Point()` is the built-in planar `point`, not PostGIS `geometry` or `geography`. It accepts `(x, y)` pairs, PostgreSQL point text and `None`. DBMerge reflects existing `point` columns and compares their binary coordinates without a tolerance, including NULL transitions. `source_table_name` preserves the type. For `source_query` creating a new point column, use typed SQLAlchemy output or specify `Point()` in `data_types`.
- **ClickHouse:** use `sqla_type_from_name('Point')` from `clickhouse_connect.cc_sqlalchemy.datatypes.base` in `data_types`. `Point` stores two `Float64` coordinates; use two nullable scalar columns if missing points are needed. For Python input, a staging load containing `Point` uses the native client protocol instead of Arrow. For a custom `source_query` reading a `ReplacingMergeTree` source, include `FINAL` when only the current versions should be loaded; DBMerge adds it automatically only for `source_table_name`.

See [compatibility by database](COMPATIBILITY.md#geographic-coordinates) for the distinction between coordinate storage and native GIS types.

## Source queries

Pass SQL text or a SQLAlchemy `select()`, `union_all()` or `text()` statement. The query runs on the merge connection and loads staging via `INSERT … SELECT`. Use a query valid as a subquery on your database, with unique output names matching the target. For raw SQL, use trusted text; bind runtime values rather than interpolating them. Setup may describe or sample the query before `exec()`; `source_condition` filters the staging load, not that sample. For a ClickHouse query over `ReplacingMergeTree`, write `FINAL` explicitly if it should read only current versions.

```python
from sqlalchemy import text
from dbmerge import DBMerge

query = text("SELECT id, amount FROM sales WHERE amount >= :minimum").bindparams(minimum=100)
with DBMerge(engine, "sales_summary", source_query=query, key=["id"]) as merge:
    result = merge.exec()
```

An existing target supplies types for matching columns. For new columns, DBMerge uses SQLAlchemy output types, `data_types` overrides, or query metadata when available. If metadata lacks types, DBMerge samples up to 100 rows; for an empty result, all-NULL values or types that cannot be inferred (such as decimal precision), pass explicit `data_types` or typed SQLAlchemy columns. An empty query is an empty source: `delete_mode='delete'` or `'mark'` can still affect target rows in scope.

## ClickHouse

ClickHouse has no `UPDATE` suited to merging and no transactions, so DBMerge merges into it differently: a changed row is written as a new version of itself, and a `ReplacingMergeTree` table keeps only the last version of every key. The interface stays the same.

```python
import clickhouse_connect
from sqlalchemy import create_engine
from dbmerge import DBMerge

engine = create_engine("clickhousedb://default:@localhost:8123/default")   # a SQLAlchemy engine,
engine = clickhouse_connect.get_client(host="localhost")                     # or a clickhouse-connect client

with DBMerge(engine=engine, data=data, table_name="Facts", key=['Shop', 'Product', 'Date']) as merge:
    result = merge.exec()
```

Install it with `pip install dbmerge[clickhouse]`, which adds clickhouse-connect and pyarrow. A client passed in stays yours: DBMerge does not close it. `schema` is a ClickHouse database and defaults to the current database of the connection. The server must be 23.8 or newer.

### The target table

It has to be a `ReplacingMergeTree` — plain, `Replicated` or `Shared`. Before anything is written, DBMerge checks that:

- `ORDER BY` lists exactly the merge key columns, in any order. `ReplacingMergeTree` keeps one row per value of `ORDER BY`: an extra column there splits one key into several rows, a missing one merges different keys. Without the `key` argument, the key is taken from `ORDER BY`.
- `PARTITION BY` uses only key columns. Rows are replaced only within a partition, so the versions of a key spread over two partitions would never be merged.
- With a version column, `ReplacingMergeTree(ver)`, the data carries `ver`, or `ver` is the `merged_on_field`. Otherwise every new version would get the default `0` and lose to the row it replaces.
- The data does not try to write `MATERIALIZED`, `ALIAS` or `EPHEMERAL` columns.

A table that fails a check raises `NoKeyError` or `IncorrectParameter`.

A table DBMerge creates is `ENGINE = ReplacingMergeTree ORDER BY (<key>)`, with no version column or partitioning. Key columns are non-nullable. Auto-mapped non-key types are usually nullable; native types use their declared nullability, and types such as `Point` cannot be wrapped in `Nullable`. The table below shows the default mappings:

| SQLAlchemy type | Detected from the data | Given in `data_types` |
|---|---|---|
| `Boolean` | `Bool` | `Bool` |
| `SmallInteger` / `Integer` / `BigInteger` | `Int16` / `Int32` / `Int64` | the same |
| `Float`, `Numeric` without precision | `Float64` | `Float64` |
| `Numeric(p, s)` | `Decimal(p, s)` | `Decimal(p, s)` |
| `String`, `Text` (any length) | `String` | `String` |
| `DateTime` | `DateTime64(6)` | `DateTime` (whole seconds) |
| `DateTime(timezone=True)` | `DateTime64(6, 'UTC')` | `DateTime('UTC')` |
| `Date` | `Date32` (1900–2299) | `Date` (1970–2149) |
| `Uuid` | `UUID` | `UUID` |
| `JSON`, `LargeBinary` | `String`; dicts and lists are written as JSON text | `String` |

Any ClickHouse type can be given in `data_types` as it is, and is then used exactly as written, nullability included:

```python
from clickhouse_connect.cc_sqlalchemy.datatypes.base import sqla_type_from_name

data_types={'Shop': sqla_type_from_name('LowCardinality(String)')}
```

A `NULL` arriving for a column that is not `Nullable` fails the load. It is not stored as `0`, `''` or `1970-01-01`, as ClickHouse would otherwise do.

### How the merge runs

1. Python data loads into staging in chunks of 1,000,000 rows by default. It uses Arrow when available, or clickhouse-connect's native loader when pyarrow is missing or staging contains a `Point`. SQL sources load with `INSERT … SELECT` instead.
2. **Changed rows** are compared with the current version of the target rows and written anew as `INSERT … SELECT`. Columns the merge does not write keep their current value in the new version: `skip_update_fields`, `inserted_on_field`, and columns the data does not have.
3. **New rows** are inserted when the target has no version of their key at all.
4. **Mark** writes a new version of each row missing from the source, with `delete_mark_field` set.
5. **Delete** is a lightweight `DELETE` of every version of the keys missing from the source.

The conditions of `exec()` are built on `merge.table` and `merge.temp_table` as everywhere else. In `update_condition` and `delete_condition`, `merge.table` stands for the current version of the row. A `datetime` in a condition is compared as the moment it names, microseconds included, with a `DateTime` or a `DateTime64` of any time zone: an aware one by its offset, a naive one in the time zone of the server.

DBMerge itself needs nothing beyond ClickHouse 23.8: its own statements use only joins and `IN` / `NOT IN` over subqueries that do not refer to the outer row. A condition you write yourself may need a newer server, though — when it holds a **correlated subquery**, one that refers to the row being checked, like the `EXISTS` guard in [Conditional Insert Example](#execution-exec): `g.c['category'] == merge.temp_table.c['category']` inside it refers to the staging row. ClickHouse runs such a condition out of the box from 25.8 on; on 25.4–25.7 only with the setting `allow_experimental_correlated_subqueries = 1`, which can go into the engine URL (`clickhousedb://…/default?allow_experimental_correlated_subqueries=1`); 25.3 and older can not run it at all. On an older server, write the same condition with `NOT IN` over a subquery that stands on its own:

```python
from sqlalchemy import select

with DBMerge(data=data, engine=engine, table_name="YourTable") as merge:
    # The guard above, without a correlated subquery: ClickHouse 23.8 runs it.
    locked = select(merge.table.c['category']).where(merge.table.c['locked'] == True)
    result = merge.exec(insert_condition=merge.temp_table.c['category'].not_in(locked))
```

The statistics differ slightly from the other engines:

- `updated_row_count`, `inserted_row_count` and, with `delete_mode='mark'`, `deleted_row_count` are the rows each step actually wrote.
- With `delete_mode='delete'` or `'signal'`, `deleted_row_count` is counted right before the `DELETE`, which reports no count of its own. If other processes write to the table at the same time,
- Changed rows are written by an `INSERT`, so their time is part of `insert_time`, and `update_time` is `0`. `update_sql` holds that `INSERT … SELECT`.

### Reading the table: FINAL

`ReplacingMergeTree` removes older versions in background merges, at a time of its choosing. Until then, the table holds a changed row twice, the old version next to the new one. Read it with `FINAL` to see one row per key:

```sql
SELECT * FROM Facts FINAL WHERE Date = '2025-01-01'
```

`SETTINGS final = 1` does the same for every table in a query. Rows removed by `delete_mode='delete'` or `'signal'` disappear from every read at once.

### The staging table on ClickHouse

It is a `TEMPORARY` table in the session of the clickhouse-connect client: no other connection sees it, and the server drops it with the session. `temp_schema` is then ignored. It is a regular table in `temp_schema` (which defaults to `schema`) in two cases:

- **`delete_mode='delete'` or `'signal'`**: a `DELETE` runs as a mutation, which can not read a temporary table.
- **a client without a session**, created with `autogenerate_session_id=False` (for example to share it between threads): a temporary table would be gone right after it was created.

A regular staging table can be left over by a process killed mid-merge; its name tells how old it is — see [The Staging Table](#the-staging-table).

### Source tables on ClickHouse

`source_table_name` takes any table or view ClickHouse can read, and the server copies it into the staging table itself, without the data passing through Python. That includes a PostgreSQL or MySQL database attached to ClickHouse with its database engine. See [PostgreSQL to ClickHouse](POSTGRESQL_TO_CLICKHOUSE.md) for setup and a complete merge example.

- `source_schema` is a ClickHouse database and defaults to the current one.
- A view of the attached database is a source as well, though `system.tables` lists only its tables.
- ClickHouse sends to PostgreSQL or MySQL only the part of `source_condition` that compares columns with constants, and applies the rest itself, after reading the whole source. An `IN` or `NOT IN` of one column over a subquery is therefore run by DBMerge first, and its rows go into the condition as constants: a merge of the rows changed since the last run reads only those rows from PostgreSQL. An `IN` of several columns (`tuple_(…).in_(…)`) is left to ClickHouse, as PostgreSQL fails on a list of some thousands of tuples, and so is a subquery correlated with the source, which names it along with other tables.

  ```python
  with DBMerge(engine=engine, source_table_name='orders_view', source_schema='shop_pg',
               table_name='Orders', key=['id']) as merge:
      view = merge.source_table
      changed = select(view.c['id']).where(view.c['changed_on'] > last_run)
      merge.exec(source_condition=view.c['id'].in_(changed))
  ```
- A `timestamptz` column of PostgreSQL comes as `DateTime64(6)` in the time zone of the PostgreSQL session, and a condition on it is compared in the time zone of ClickHouse: keep the two the same.
- A `ReplacingMergeTree` source is read with `FINAL`, so only the current version of each row is merged.
- A target created from a source takes the column types of the source. The key columns are made not nullable, since `ORDER BY` refuses nullable columns, and PostgreSQL tables come with every column nullable that is not `NOT NULL` there.
- A table of a database engine has no sorting key, so `key` must be given when the target does not exist yet.
- A `NULL` for a target column that is not `Nullable` fails the load, as it does from `data`.

### Duplicate keys on ClickHouse

The staging table on ClickHouse has no primary key, so duplicate keys in the source are not refused. All of them are written and counted, and `ReplacingMergeTree` keeps one — in practice the last, but this is not guaranteed. Remove duplicates from the source if it matters which one stays. A `NULL` in a key column still fails the load, as on the other engines, since `ORDER BY` columns are not nullable.

### Not supported

- `commit_all_steps`: there are no transactions, every statement is final as soon as it runs.
- clickhouse-sqlalchemy (`clickhouse://` engines): its driver opens a new session for every statement, so the temporary staging table would not survive. Use clickhouse-connect.

---

## Before You Run a Merge

Review these three behaviors before running a merge against an existing dataset: deletion scope, inferred schema, and transaction boundaries.

### 1. Choose the deletion scope

The default `delete_mode='no'` keeps missing rows. With `'delete'` or `'mark'` and no `delete_condition`, every target row whose key is absent from the source is deleted or flagged:

- An accepted **empty** source deletes or marks every target row.
- A source covering only part of the table (one shop, one month, one partition) also deletes or marks target rows outside that slice.

For a complete snapshot of one slice, scope the deletion to that slice. For a batch of changes, keep `delete_mode='no'` unless the batch carries explicit delete signals; in that case use [`delete_mode='signal'`](GUIDES.md#incremental-batch-with-delete-signals).

```python
with DBMerge(data=january_data, engine=engine, table_name="Facts", delete_mode='delete') as merge:
    # Only January rows may be deleted, whatever else the table contains.
    result = merge.exec(delete_condition=merge.table.c['Date'].between(date(2025, 1, 1), date(2025, 1, 31)))
```

A successfully loaded empty source still participates in deletion or marking. For example, `data=[]` is accepted for an existing target but cannot create one; an empty dict (`{}`) is rejected. Verify the snapshot completed before enabling deletion; do not use an empty export as a fallback for upstream failure.

#### The merge key must be unique in the target table

Duplicates **in the source** are caught for you: the staging table is built with a primary key over `key`, so duplicate or `NULL` key values fail on load before the target is touched. ClickHouse is the exception — see [Duplicate keys](#duplicate-keys-on-clickhouse).

The **target** is the database's responsibility. If it has no primary key or unique index on the key columns and already contains duplicate key values, every phase treats them as one logical row and rewrites all of them:

```python
# target (no primary key): (1,'a'), (1,'b'), (2,'c'), (2,'d')
# source: [{'id': 1, 'v': 'NEW'}] with delete_mode='delete'
# result: (1,'NEW'), (1,'NEW')     <- 'b' silently replaced by a copy of 'NEW'
```

The source is valid here; only the target is at fault, and no error is raised. Put a primary key or unique index on the key columns. If you cannot, check the target yourself before merging:

```sql
SELECT id, COUNT(*) FROM your_table GROUP BY id HAVING COUNT(*) > 1;
```

### 2. Review inferred column types

When DBMerge adds a table or column, SQL sources can provide types and Python inputs can supply types through their schema or sampled values. Inference from values cannot reliably recover the intended schema:

- **Precision and scale** of a decimal — a sample of `1.75` says nothing about whether the column must hold four decimal places.
- **Length** of a string — the widest value in the sample is not the widest value the column will ever see.
- **Timezone policy** — whether naive values are local or UTC, and whether the offset must survive a round trip.
- **Key semantics** — whether an integer key is externally assigned or should be generated by the database.

The resulting generic type is then resolved by each backend's own defaults, so the same data produces a different physical column on PostgreSQL, MySQL and MS SQL. Where the column matters, say what you mean:

```python
from sqlalchemy import String, Numeric, Double, DateTime

with DBMerge(engine=engine, data=data, table_name="Facts", key=['id'],
             data_types={'Name': String(100),
                         'Price': Numeric(12, 2),
                         'Ratio': Double(),
                         'Ts': DateTime(timezone=True)}) as merge:
    result = merge.exec()
```

Automatic DDL is a convenience for development and ad-hoc loads. For production, manage the schema with your own migrations and run with `can_create_table=False, can_create_columns=False` or revoke DDL privileges from your merge user.

### 3. Choose when changes are committed

When DBMerge manages the transaction, `exec()` defaults to `commit_all_steps=False`: staging load, update, insert and delete/mark share one data commit. Choose `True` to commit each phase separately and release locks earlier.

This setting controls data commits only. When DBMerge manages the transaction, creating or altering the target and creating or dropping the staging table are separate from the data transaction. With `commit_all_steps=False`, the data changes commit together on a transactional backend, but schema changes do not roll back with them.

The order is update → insert → delete. If a phase fails, DBMerge attempts to roll back uncommitted work, but earlier commits remain. Inspect the target and retry only when the source and merge options are safe to replay.

To commit the data changes together on a transactional backend:

```python
with DBMerge(engine=engine, data=data, table_name="Facts", delete_mode='delete') as merge:
    result = merge.exec(commit_all_steps=False)
```

A failure before the data commit rolls back the transactional data changes, not DDL. A later failure (for example, publishing the tracking journal) cannot undo a completed data commit. A single transaction can hold locks longer; even with step commits, each bulk phase may still be one large statement. `commit_all_steps=False` does not make ClickHouse merges atomic.

### Checklist before a production merge

1. The key columns have a primary key or unique index in the target table.
2. Deletion or marking **by absence** is enabled only for a complete snapshot of the target or of a slice scoped by `delete_condition`. For a batch of changes, use `'no'` or explicit `'signal'` mode.
3. `data_types` is explicit for every decimal, float, datetime and string column — or the schema is pre-created with `can_create_table=False` and `can_create_columns=False`.
4. `commit_all_steps` is chosen deliberately for the size of the dataset — remembering that it never covers schema changes.
5. The merge is safe to re-run, so a partial failure can be resolved by repeating it.

### Optional merge tracking and leases

Pass `tracker=` to journal `merge.exec()`; read its record from
`merge.tracking_record`. The return value is still a `mergeResult`, even for a
successful no-op. Alternatively use `tracker.exec_merge(merge)`, which returns
`(record, result)`. Configure the lease on the merge or the adapter, not both.

A busy execution lease raises `LeaseBusy` before data writes. An open merge can
be retried. A stale borrowed handle raises `LeaseLost`. See the
[tracking guide](TRACKING_AND_MARTS.md#tracking) and
[lease options and limits](TRACKING_AND_MARTS.md#leases) for examples and defaults.
For `MartHandler.run_once()` and the `rebuild(ctx)` contract, see
[Marts](TRACKING_AND_MARTS.md#marts) and
[full and selective rebuilds](TRACKING_AND_MARTS.md#rebuild-all-data-or-selected-periods).

### Protecting newer target rows

`use_safe_border=True` requires an open `tracker`, `delete_mode='no'` or `'mark'`,
and a timestamp `merged_on_field` (the existing last-update field; there is no
separate `update_on` argument). At execution, before staging the source, dbmerge
captures `tracker.safe_boundary()` for the destination across **all scopes**.
Updates and tombstone writes then require `merged_on IS NULL OR merged_on < border`,
in addition to any custom conditions. Rows equal to the boundary are protected too.
Missing keys may still be inserted; `inserted_on_field` is not a concurrency guard.
The captured value is exposed as `merge.safe_border`.

This protects newer target writes, not a consistent source snapshot or arbitrary
out-of-order input. For externally prepared `data`, the snapshot must not predate
the captured boundary in a way that could overwrite newer data. Tracked writers
must refresh the timestamp, and soft-deleted rows must be retained. Hard deletes
are rejected because they discard that evidence. Precision loss can conservatively
skip additional rows. ClickHouse still requires a suitable version column and
`FINAL` reads; timestamp equality/version ties and cross-engine races are not solved
by a boundary filter. Skipped rows are not automatically retried or journaled as changes.
See [Tracking and Marts](TRACKING_AND_MARTS.md) for lifecycle and concurrency contracts.
