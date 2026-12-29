# DBMerge Compatibility

## Databases and Drivers

Select a database for general compatibility notes or a driver for details on its behavior. For loader settings and fallbacks, see [Bulk Staging Load](#bulk-staging-load).

| Database | Driver | Engine URL | SQLAlchemy 2.0 | SQLAlchemy 2.1 | Bulk staging load | Measured: row by row → bulk |
|---|---|---|---|---|---|---|
| [PostgreSQL](#postgresql) | [psycopg2](#postgresql-drivers) | `postgresql+psycopg2://` | ✅ | ✅ | `COPY FROM STDIN` | 1M rows: 24 s → 5.5 s |
| [PostgreSQL](#postgresql) | [psycopg 3](#postgresql-drivers) | `postgresql+psycopg://` | ✅ | ✅ | `COPY FROM STDIN` | 1M rows: 15.6 s → 5.3 s |
| [PostgreSQL](#postgresql) | [pg8000](#pg8000) | `postgresql+pg8000://` | ✅ | ✅ | `COPY FROM STDIN` | 1M rows: 192 s → 5.4 s |
| [CockroachDB](#cockroachdb) | [psycopg2 + sqlalchemy-cockroachdb](#cockroachdb-drivers) | `cockroachdb://` | ✅ | ✅ ³ | `COPY FROM STDIN` | 1M rows: 24 s → 5.5 s |
| [CockroachDB](#cockroachdb) | [psycopg 3 + sqlalchemy-cockroachdb](#cockroachdb-drivers) | `cockroachdb+psycopg://` | ✅ | ✅ ³ | `COPY FROM STDIN` | 1M rows: 15.6 s → 5.3 s |
| [MariaDB](#mariadb) | [MariaDB Connector/Python](#mariadb-connectorpython) | `mariadb+mariadbconnector://` | ✅ | ✅ | — | — |
| [MySQL](#mysql) | [PyMySQL](#mysql-drivers) | `mysql+pymysql://` | ✅ | ✅ | — | — |
| [MySQL](#mysql) | [mysql-connector-python](#mysql-drivers) | `mysql+mysqlconnector://` | ✅ | ✅ | — | — |
| [MySQL](#mysql) | [mysqlclient](#mysql-drivers) | `mysql+mysqldb://` | ✅ | ✅ | — | — |
| [MS SQL Server](#ms-sql-server) | [pyodbc + ODBC Driver 18](#pyodbc) | `mssql+pyodbc://` | ✅ | ✅ | `fast_executemany` | 100k rows: 61.7 s → 3.1 s |
| [MS SQL Server](#ms-sql-server) | [mssql-python](#mssql-python) | `mssql+mssqlpython://` | — ¹ | ✅ | bulk copy | 200k rows: 121.6 s → 2.5 s |
| [MS SQL Server](#ms-sql-server) | [pymssql](#pymssql) | `mssql+pymssql://` | ⚠️ ² | ⚠️ ² | — | — |
| [SQLite](#sqlite) | [sqlite3 (standard library)](#sqlite3) | `sqlite://` | ✅ | ✅ | — | — |
| [DuckDB](#duckdb) | [duckdb_engine](#duckdb_engine) | `duckdb://` | ✅ | ✅ | Arrow | 200k rows: 3.6 s → 0.34 s |
| [ClickHouse](#clickhouse) | [clickhouse-connect](#clickhouse-connect) | `clickhousedb://`, or a client | ✅ | ✅ | Arrow | 1M rows: 20 s → 1.3 s |
| [Oracle XE 21c](#oracle) | [python-oracledb (Thin)](#python-oracledb) | `oracle+oracledb://` | ⚠️ ⁴ | ⚠️ ⁴ | executemany (array DML) | 200k rows: 0.76 s → 0.33 s |

✅ tested  ·  ⚠️ tested with the limitation in the note  ·  — unavailable or no specialized loader/measurement, depending on the column. A tested combination does not imply that every database-specific type or feature is portable.

1. SQLAlchemy has the `mssql+mssqlpython` dialect only from 2.1 on.
2. pymssql truncates microseconds to milliseconds and has no specialized staging loader. Prefer [pyodbc](#pyodbc) or [mssql-python](#mssql-python) for fast staging.
3. sqlalchemy-cockroachdb 2.0.4 declares `SQLAlchemy<2.1`, so with SQLAlchemy 2.1 it has to be 2.0.3, the last release without that limit. The tests ran with 2.0.3 on SQLAlchemy 2.1 and with 2.0.4 on SQLAlchemy 2.0.

4. Oracle XE 21.3 runs the shared merge suite on SQLAlchemy 2.0 and 2.1. The native-JSON scenario is skipped; loader parity uses explicit JSON text. Additional Oracle tests cover LOBs, transaction cleanup and the array-DML loader. See [Oracle support](ORACLE.md) for limitations and test setup.

**Versions in the tests:** PostgreSQL 18, CockroachDB 24.3, MariaDB 10.11, MySQL 8.4, SQL Server 2022, SQLite 3.50, DuckDB 1.5 and 2.0, ClickHouse 23.8, 24.8 and 26.10; Python 3.14 and 3.15 with pandas 3, polars and pyarrow, and Python 3.10 and 3.12 without pyarrow (SQLite, DuckDB, PostgreSQL). The oldest ClickHouse DBMerge accepts is 23.8. SQLAlchemy 2.1 needs Python 3.11 or newer.

## Database-Specific Notes & Limitations

### PostgreSQL

- Staging uses a session-local `TEMPORARY` table. Other connections cannot see it, and PostgreSQL drops it when the session ends. DBMerge ignores `temp_schema`.
- Use `JSONB` rather than `JSON` for data that DBMerge needs to compare. PostgreSQL does not provide an equality operator for `JSON`.

#### PostgreSQL drivers

- **psycopg2, psycopg 3 and pg8000** use `COPY FROM STDIN` where possible. In a `timestamp` column without time zone, psycopg2 and psycopg 3 convert an aware `datetime` to the session `TimeZone`, while pg8000 converts it to UTC. For example, with `TimeZone='Europe/Moscow'`, `2025-06-01 12:00:00+00:00` is stored as `15:00:00` by psycopg2 and psycopg 3, and as `12:00:00` by pg8000. Bulk loading follows the driver's behavior. `timestamptz` (`DateTime(timezone=True)`) preserves the instant with all three.
- With these drivers, a float in an unconstrained `NUMERIC` column may be stored with a different scale by `COPY` and a regular `INSERT` (`1.0` versus `1`). The values compare equal, so a subsequent merge does not update the row.

##### pg8000

**pg8000 1.31.5** does not connect with scramp 1.5.0 (`AttributeError: module 'scramp' has no attribute 'make_channel_binding'`). Use pg8000 1.31.6, which fixes it, or pin `scramp<1.5` if you must stay on pg8000 1.31.5. See also the [shared PostgreSQL driver notes](#postgresql-drivers).

### CockroachDB

- Staging uses a regular table. `exec(commit_all_steps=False)` groups the data writes into one transaction, not the DDL. In a single-node benchmark of 200,000 inserted rows, this took about 6 s versus 16 s with step commits; the update phase showed no difference.
- Under the default `SERIALIZABLE` isolation level, a merge can encounter a retryable serialization error (`SQLSTATE 40001`). When DBMerge owns the connection, it retries the whole merge with a fresh connection and staging table (`retry_count=None`: five retries; `0`: disabled). Earlier commits remain in place when step commits are enabled. The tests also exercise `READ COMMITTED`.
- `COPY` does not enforce column limits in the same way as `INSERT`: a value can be truncated to `VARCHAR(n)` or `CHAR(n)`, and `DECIMAL(p,s)` values can retain extra digits or exceed the declared precision. This was checked on CockroachDB 24.3 and 26.3. If you rely on the validation or rounding of regular inserts, use `exec(bulk_load=False)`.

#### CockroachDB drivers

Use the `sqlalchemy-cockroachdb` dialect with psycopg2 or psycopg 3 over the PostgreSQL wire protocol. See the [driver matrix](#databases-and-drivers) for the dialect versions tested with each SQLAlchemy version.

### MySQL

- Staging uses a regular table. MySQL cannot refer to a temporary table twice in one statement (`Can't reopen table`), which can happen when `update_condition` or `insert_condition` refers to `merge.temp_table`. A regular staging table can be left behind if the process is killed; see [The Staging Table](DOCUMENTATION.md#the-staging-table).

#### Behavior shared by MySQL and MariaDB

- `schema` is required and is the target database name. `temp_schema` defaults to `schema`. Set `source_schema` to the source database name when using `source_table_name`.
- Change detection uses the column's collation. A case-insensitive collation can treat `'test'` and `'Test'` as equal, and some collations also ignore trailing spaces (`'test'` versus `'test '`). Choose a collation that distinguishes the differences you need to detect.
- Give string columns of a new merge key an explicit length, for example `data_types={'code': String(100)}`. InnoDB's index-length limit is measured in bytes and shared by all columns in the key (3072 bytes with a 16 KiB page and `DYNAMIC` or `COMPRESSED` row format). Non-key strings without a specified length become `LONGTEXT`.
- Datetime columns do not preserve per-value UTC offsets. To preserve the instant, normalize aware values to UTC before merging; store the original offset separately if you need it.
- `BOOLEAN` is stored as `TINYINT(1)`. Raw SQL may return `0` or `1` for `delete_mark_field`, depending on the driver and result typing.

#### MySQL drivers

The tested drivers are PyMySQL, mysql-connector-python and mysqlclient. DBMerge uses regular inserts rather than a specialized staging loader for these drivers.

### MariaDB

- Staging uses a session-local `TEMPORARY` table. The [MySQL and MariaDB shared notes](#behavior-shared-by-mysql-and-mariadb) cover schemas, collation, strings, timestamps and booleans.
- With SQLAlchemy 2.1, `Uuid` creates a native `UUID` column; with 2.0 it creates `CHAR(32)`. MariaDB's native type rejects nonstandard UUIDs such as `87654321-4321-8765-4321-876543218765`; values from `uuid.uuid4()` work.

#### MariaDB Connector/Python

DBMerge uses regular inserts for staging with this driver.

### MS SQL Server

- Staging uses a regular table. A `datetimeoffset` column preserves the offset of each value, unlike a timezone-naive `datetime` or `datetime2` column.

#### pyodbc

pyodbc uses `fast_executemany`. DBMerge sends aware values for `datetimeoffset` as text including their offsets, because binding them directly on that path can use the client's offset instead. If `fast_executemany` fails, DBMerge rolls back the chunk to a savepoint and retries with regular inserts. On Python 3.15, pyodbc 5.3.0 has to be built from source, which requires a C++ compiler and the unixODBC headers (`unixodbc-dev` on Debian and Ubuntu).

#### mssql-python

mssql-python uses bulk copy with SQLAlchemy 2.1 or later. Bulk copy runs on a second connection. With `con=` set to an open `Connection`, DBMerge uses regular inserts on that connection instead. A chunk also falls back to regular inserts if bulk copy fails or if it contains a non-UTC `datetimeoffset` value: Arrow normalizes the offset to UTC, and the tuple path can shift the wall-clock time.

#### pymssql

pymssql uses regular inserts and truncates microseconds to milliseconds (`12:00:00.123456` becomes `12:00:00.123`). DBMerge does not use this driver's `bulk_copy`: it rejects `date` values, drops offsets from aware `datetime` values and stores an empty string as `NULL`.

### SQLite

- DBMerge ignores `schema`, `source_schema` and `temp_schema` on SQLite, logging a warning for each setting supplied. Staging uses a session-local temporary table.

#### sqlite3

DBMerge uses regular inserts for staging with the standard-library `sqlite3` driver.

### DuckDB

- Use a database file if you need other connections to see the merge results. An unnamed in-memory database is local to the physical connection that opened it.
- Staging uses a temporary table in DuckDB's `temp` catalog; DBMerge ignores `temp_schema`.

#### duckdb_engine

With `duckdb_engine`, DBMerge reads types from DuckDB's own catalog because SQLAlchemy reflection fails under 2.1 ([duckdb#27168](https://github.com/duckdb/duckdb/issues/27168)) and misreads some types under 2.0. Staging uses Arrow when available and falls back to regular inserts if Arrow cannot represent a chunk (for example, because a column contains mixed types).

### ClickHouse

- Use a `ReplacingMergeTree` whose `ORDER BY` matches the merge key. An update writes a new version of the row; read with `FINAL` when you need the current version. See the [ClickHouse guide](CLICKHOUSE.md).
- Built-in merge operations require ClickHouse 23.8 or later. User-supplied SQL can require a newer server; see [ClickHouse conditions](DOCUMENTATION.md#how-the-merge-runs).
- `source_table_name` can name a table in a PostgreSQL or MySQL database attached to ClickHouse. CI covers PostgreSQL 16 and 18 with ClickHouse 23.8 and newer; MySQL 8.4 was checked manually.

#### clickhouse-connect

Use `clickhouse-connect` (`pip install dbmerge[clickhouse]`), either with a `clickhousedb://` engine or directly as a client. Python data loads in bulk via Arrow when available, or through the driver's native protocol when pyarrow is missing or staging contains a `Point`. `bulk_load` has no effect; SQL sources use `INSERT … SELECT` regardless of `bulk_load` or `chunk_size`. DBMerge rejects `clickhouse-sqlalchemy` engines (`clickhouse://`, `clickhouse+native://`): they do not retain the session-local staging table across statements.

### Oracle

- Staging uses a `GLOBAL TEMPORARY` table. Rows are session-local, but the table definition can remain if the process exits before cleanup.
- Inferred non-key strings become `CLOB`, datetimes become `TIMESTAMP`, and floats become `BINARY_DOUBLE`. Give string keys an explicit `String(length)`.
- Oracle schemas are users and must already exist; DBMerge does not create them. See [Oracle support](ORACLE.md) for cross-schema privileges and JSON, LOB and other type limitations.

#### python-oracledb

Install `python-oracledb` with `pip install dbmerge[oracle]`. Thin mode was tested against Oracle XE 21c. The specialized staging loader calls `cursor.executemany` directly (array DML). If the driver rejects a chunk, for example with `DPY-3013` for mixed Python types, DBMerge rolls back to a savepoint and retries with regular inserts.

---

## Preview and Returning

| Backend | `dry_run` (counts, keys or rows) | `returning` on a real merge |
|---|---|---|
| PostgreSQL | Supported | Supported |
| SQLite | Supported | SQLite 3.35 or later |
| CockroachDB | Supported | Native `RETURNING` (tested on 24.3) |
| DuckDB | Supported | Native `RETURNING` (tested on 1.5 and 2.0) |
| MS SQL Server | Supported | Native `OUTPUT` on targets without enabled DML triggers (tested on 2022) |
| MariaDB | Supported | Not supported: 10.11 lacks `UPDATE ... RETURNING`; 13.0 only supports it for single-table updates, not DBMerge's joined update |
| MySQL | Supported | Not supported: the 8.4 DML statements do not return affected rows |
| Oracle | Supported | Not supported: XE 21c does not accept `RETURNING INTO` on DBMerge's bulk `INSERT ... SELECT` |
| ClickHouse | Not supported: needs a separate forecast for `ReplacingMergeTree` row versions | Not supported: even `INSERT ... RETURNING` in 26.11 does not cover the physical delete phase |

See [preview semantics](DOCUMENTATION.md#previewing-a-merge) and [returned row images](DOCUMENTATION.md#returning-affected-rows). Unsupported modes are refused before target DDL or DML.

## Geographic Coordinates

The merge CI checks separate numeric latitude and longitude columns on all supported databases. Native GIS functionality offered by a database does not imply that DBMerge can reflect, stage and compare that type.

| Database | Point / GIS representation available in the database | Native point verified in DBMerge |
|---|---|---|
| PostgreSQL | Built-in planar `point`; `geometry` / `geography` with PostGIS | Built-in `point` only |
| ClickHouse | `Point` (`Tuple(Float64, Float64)`) | `Point` (not nullable) |
| MySQL / MariaDB | `POINT`, among other spatial types | Not covered |
| SQL Server | `geometry` / `geography` | Not covered |
| CockroachDB | `GEOMETRY` / `GEOGRAPHY` | Not covered |
| DuckDB | `GEOMETRY`, `POINT_2D` with the spatial extension | Not covered |
| Oracle | `SDO_GEOMETRY` | Not covered |
| SQLite | No built-in GIS type; extensions can provide GIS support | Not covered |

See [geographic coordinate examples](DOCUMENTATION.md#geographic-coordinates) for the portable and native column formats.

## Bulk Staging Load

Every merge first loads the data into a staging table (see [The Staging Table](DOCUMENTATION.md#the-staging-table)). By default this is SQLAlchemy's `INSERT` with many parameter sets, which most drivers send row by row. Where the database and its driver offer a faster way, `exec()` uses it, and stores exactly the same values as the row by row `INSERT` would — with one exception, values that do not fit their column on CockroachDB (see [CockroachDB](#cockroachdb)). `exec(bulk_load=False)` turns it off.

The last column of the [compatibility matrix](#databases-and-drivers) reports sample staging-load timings, not whole-merge timings. Row counts differ by dataset. The ClickHouse comparison is native protocol → Arrow, not `bulk_load=False` → `True`. The CockroachDB figures reuse the corresponding PostgreSQL driver measurements. On Oracle both paths use array DML (`cursor.executemany`); the specialized path bypasses SQLAlchemy execution overhead, not Oracle's transaction model.

**pyarrow** is optional everywhere, including ClickHouse. Without it:

- ClickHouse loads through the native protocol of clickhouse-connect, a few times slower than Arrow.
- DuckDB loads row by row.
- PostgreSQL and CockroachDB write the CSV with Python's `csv` module on Python 3.12+, and load row by row on older Pythons (the `csv` module tells `NULL` from an empty string only since 3.12).

In these cases DBMerge logs a warning once per process: install pyarrow to load faster. mssql-python without pyarrow sends the bulk copy as tuples, with no warning.

**ClickHouse always loads in bulk**; see [clickhouse-connect](#clickhouse-connect) for the choice of loader.

### Special characters in identifiers

Pass table, schema and column names as raw names, not as SQL-quoted strings. Pass the schema separately instead of prepending it to the table name. Special characters in valid identifiers do not by themselves switch off the bulk loader. PostgreSQL/CockroachDB `COPY` quotes its SQL identifiers separately from the CSV values and preserves literal `%` characters. ClickHouse quotes the staging table name before passing it to either the Arrow or native loader, so a dot in the name is not treated as a database separator.

The database still decides which names are valid. For example, PostgreSQL normally limits names to 63 bytes and disallows NUL; Oracle disallows a literal double quote inside a name. A name accepted by one database is not necessarily portable to another. The shared merge CI tests names with spaces, Unicode, reserved words, quotes and punctuation accepted by each backend, and checks that the applicable bulk loader is used rather than an ordinary insert.

### Loader fallbacks

Some data goes row by row even with `bulk_load=True`, so that what is stored does not change:

- PostgreSQL and CockroachDB: a staging table with an `ARRAY` or `Interval` column; a chunk the CSV can not carry as the driver would send it (a column of mixed types, an integer beyond 64 bits); a timestamp column without time zone when the session `TimeZone` is unknown to Python.
- See the driver notes for [MS SQL Server](#ms-sql-server), [DuckDB](#duckdb) and [Oracle](#oracle) for the fallbacks on those databases.

**Chunk size.** `chunk_size` is the number of rows per insert. It defaults to 10,000; to 100,000 for the bulk copy of mssql-python, where every chunk opens a connection of its own (a million rows load in 5.4s in chunks of 10,000, in 1.5s in chunks of 100,000); and to 1,000,000 on ClickHouse, where every insert creates a new part of the table.
