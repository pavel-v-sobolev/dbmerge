<p align="left">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/pavel-v-sobolev/dbmerge/main/assets/logo_dark.png">
    <source media="(prefers-color-scheme: light)" srcset="https://raw.githubusercontent.com/pavel-v-sobolev/dbmerge/main/assets/logo_light.png">
    <img alt="dbmerge logo" src="https://raw.githubusercontent.com/pavel-v-sobolev/dbmerge/main/assets/logo_light.png" width="500">
  </picture>
</p>

**DBMerge** is a Python library for bulk **UPSERT** across SQL databases: it inserts new rows and updates existing rows only when their values change. It can also delete or mark rows missing from a snapshot, or delete rows explicitly flagged in an incremental batch. The same Python API works across supported databases without dialect-specific merge statements in your code.

[![PyPI version](https://img.shields.io/pypi/v/dbmerge.svg)](https://pypi.org/project/dbmerge/)
[![Python versions](https://img.shields.io/pypi/pyversions/dbmerge.svg)](https://pypi.org/project/dbmerge/)
[![PyPI downloads per month](https://static.pepy.tech/badge/dbmerge/month)](https://pepy.tech/projects/dbmerge)

[![PostgreSQL](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_postgresql.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_postgresql.yml) [![MariaDB](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mariadb.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mariadb.yml) [![SQLite](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_sqlite.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_sqlite.yml) [![MS SQL](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mssql.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mssql.yml) [![CockroachDB](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_cockroach.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_cockroach.yml) [![MySQL](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mysql.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_mysql.yml) [![DuckDB](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_duckdb.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_duckdb.yml) [![ClickHouse](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_clickhouse.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_clickhouse.yml) [![Oracle](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_oracle.yml/badge.svg)](https://github.com/pavel-v-sobolev/dbmerge/actions/workflows/test_oracle.yml)


## Overview
**Common problems solved**

- **Efficient bulk upsert with conflict resolution** - Insert or update records in bulk without writing complex SQL. DBMerge automatically handles primary key conflicts: existing rows are updated, new rows are inserted.
- **Update rows only when values change** - Automatically compares source data against the target table and skips writes for unchanged rows, reducing database load and I/O.
- **Materialize complex views** - Persist results of heavy computations to a physical table for fast querying, supporting also partial data updates.

**DBMerge accepts multiple data sources as input:**
- Pandas/Polars DataFrame
- Lists of dictionaries / Dictionary of Lists
- Database table, view, or SQL query

DBMerge automates data update process by comparing your source data against the target table and automatically performing the required operations.

- **Insert** new records that do not exist in the target table.
- **Update** existing records only if their values have changed.
- **Delete or mark** target rows missing from a snapshot, or **physically delete** only rows explicitly flagged in the source.

To ensure optimal performance, the library loads your data into a temporary table first, and then executes bulk synchronization queries.


## Supported Databases
Tested and verified with:
- PostgreSQL
- MariaDB / MySQL
- SQLite
- MS SQL Server
- CockroachDB
- DuckDB
- ClickHouse
- Oracle

[COMPATIBILITY.md](https://github.com/pavel-v-sobolev/dbmerge/blob/main/COMPATIBILITY.md) explains database-specific behavior and lists the tested drivers and versions.

## Installation

```bash
pip install dbmerge
```


## Quick Start Example

The library uses a context manager to handle database connections and ensure resources are safely released.


```python
from sqlalchemy import create_engine
from datetime import date
from dbmerge import DBMerge

# 1. Initialize DB engine
engine = create_engine("sqlite://")

# 2. Prepare your source data
data = [
    {'Shop': '123', 'Product': 'A1', 'Date': date(2025, 1, 1), 'Qty': 2, 'Price': 50.10},
    {'Shop': '124', 'Product': 'A1', 'Date': date(2025, 1, 1), 'Qty': 1, 'Price': 100.50}
]

# 3. Execute the merge operation
# The table will be created automatically if it doesn't exist.
with DBMerge(engine=engine, data=data, table_name="Facts",
             key=['Shop', 'Product', 'Date']) as merge:
    result = merge.exec()

```

This example uses only SQLite and SQLAlchemy: no database server, pandas or
polars is required. The first merge creates `Facts`;
repeating the same data against a persistent database makes no row changes.
The default `delete_mode='no'` keeps target rows absent from the input. Do not
enable deletion or marking by absence for a partial snapshot without a `delete_condition`.

### Choose the guide for your task

| Task | Start here |
|---|---|
| Load new and changed rows without deleting anything | Quick start above |
| Make a target table match a full snapshot | [Full snapshot](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md#full-snapshot) |
| Reconcile one month, shop, or tenant from a complete snapshot | [Scoped snapshot](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md#scoped-snapshot) |
| Load new and changed rows and delete flagged rows in the same batch | [Incremental batch with delete signals](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md#incremental-batch-with-delete-signals) |
| Refresh a table from a SQL table, view, or query | [SQL sources](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md#sql-sources) |
| Load PostgreSQL data directly into ClickHouse | [PostgreSQL to ClickHouse](https://github.com/pavel-v-sobolev/dbmerge/blob/main/POSTGRESQL_TO_CLICKHOUSE.md) |
| Track writes, refresh derived tables, or coordinate workers (**beta**) | [Tracking, marts and leases](https://github.com/pavel-v-sobolev/dbmerge/blob/main/TRACKING_AND_MARTS.md) |


## Key Features

- **Portable API:** The same merge workflow runs across supported backends. Column types, transaction guarantees and native loaders vary by database.
- **Set-based writes:** Loads a staging table and reconciles rows in bulk; the loader and staging lifetime depend on the backend.
- **Deletion options:** Reconcile a full or scoped snapshot, or delete explicitly flagged rows from an incremental batch.
- **Auto-Schema Management:** Automatically creates missing tables or columns in the database.
- **Audit:** Optional parameters to automatically add `merged_on` and `inserted_on` timestamps to track when rows were created or modified.
- **Statistics:** Measures number of updated/inserted/deleted rows, total time and time for each operation step.


## Benchmark

DBMerge handles the entire reconciliation process (staging, comparing, updating, inserting) with solid performance, scaling well even for larger datasets.

Here is a rough performance comparison for synchronizing data of different sizes using DBMerge (measured on a developer laptop with an Intel Core i5-1235U, the driver in parentheses):

| Database | DBMerge (100k rows) | DBMerge (1mil rows) |
|----------|---------------------|---------------------|
| **DuckDB** (duckdb_engine) | ~0.3s | ~1.7s |
| **ClickHouse** (clickhouse-connect) | ~0.4s | ~4.1s |
| **SQLite** (sqlite3) | ~0.7s | ~7.7s |
| **Oracle** (python-oracledb) | ~0.8s | ~9.5s |
| **PostgreSQL** (psycopg2) | ~1.2s | ~7.5s |
| **MS SQL Server** (mssql-python) | ~1.1s | ~6.2s |
| **MariaDB** (mariadb) | ~1.0s | ~12.1s |
| **MySQL** (PyMySQL) | ~2.2s | ~25.4s |
| **CockroachDB** (psycopg2) | ~2.7s | ~47s |

The staging table is loaded in bulk where the driver allows it: `COPY FROM STDIN` on PostgreSQL and CockroachDB, bulk copy on MS SQL Server, Arrow on DuckDB and ClickHouse, array DML (`executemany`) on Oracle. See [COMPATIBILITY.md](https://github.com/pavel-v-sobolev/dbmerge/blob/main/COMPATIBILITY.md#bulk-staging-load) for every driver.


## Before You Run a Merge

- **Preview and returned rows:** `dry_run=True` reports planned target DDL and row counts without changing the target. Use `returning="keys"` or `"rows"` to inspect candidates in a dry run or collect actual DML results on supported databases. See [feature compatibility](https://github.com/pavel-v-sobolev/dbmerge/blob/main/COMPATIBILITY.md#preview-and-returning).
- **Deletion scope:** By default, DBMerge keeps target rows missing from the source. With `delete_mode='delete'` or `'mark'` and no `delete_condition`, the source is treated as a complete snapshot. If an empty source is accepted, every target row is deleted or marked.
- **Explicit deletes (since 2.11.0):** For incremental batches, use `delete_mode='signal'` with `delete_signal_field` to delete only existing keys explicitly flagged in the source. See the [incremental batch recipe](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md#incremental-batch-with-delete-signals).
- **Column types:** DBMerge uses source types where available and can infer types from sampled values. Since 2.12.0, `data_types` can create target columns even when they are absent from the source. Remove unused declarations before upgrading to avoid unwanted schema changes.
- **Commits (changed in 2.12.0):** DBMerge commits transactional data changes together by default (`commit_all_steps=False`). DDL commits separately. Set `commit_all_steps=True` in the constructor to keep the previous per-phase commits. In an external transaction, leave it at `False` and commit or roll back yourself.
- **Retries (since 2.12.0):** `retry_count=None` uses backend defaults: five CockroachDB retries on `40001`, three full ClickHouse merge retries on transport failures, otherwise none. ClickHouse writes may be replayed; use `retry_count=0` when the source or writes are not safe to repeat.

See [Before You Run a Merge](https://github.com/pavel-v-sobolev/dbmerge/blob/main/DOCUMENTATION.md#before-you-run-a-merge) for examples and a pre-merge checklist.

## Documentation

- [Full Module Documentation](https://github.com/pavel-v-sobolev/dbmerge/blob/main/DOCUMENTATION.md)
- [Merge recipes](https://github.com/pavel-v-sobolev/dbmerge/blob/main/GUIDES.md)
- [Advanced Examples (Python)](https://github.com/pavel-v-sobolev/dbmerge/blob/main/user_guide.py)
- [Database and driver compatibility](https://github.com/pavel-v-sobolev/dbmerge/blob/main/COMPATIBILITY.md)
- [Oracle support](https://github.com/pavel-v-sobolev/dbmerge/blob/main/ORACLE.md)
- [ClickHouse guide](https://github.com/pavel-v-sobolev/dbmerge/blob/main/CLICKHOUSE.md) ([RU](https://github.com/pavel-v-sobolev/dbmerge/blob/main/CLICKHOUSE_RU.md))
- [Development, tests and release checks](https://github.com/pavel-v-sobolev/dbmerge/blob/main/CONTRIBUTING.md)
