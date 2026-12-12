"""Schema plans, affected rows, and read-only candidate queries for dry runs."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import false, func, select
from sqlalchemy.sql import visitors
from sqlalchemy.sql.dml import UpdateBase
from sqlalchemy.sql.selectable import Alias
from sqlalchemy.types import TypeEngine


DRY_RUN_DIALECTS = frozenset({'postgresql', 'sqlite', 'duckdb', 'mysql', 'mariadb',
                              'mssql', 'cockroachdb', 'oracle'})
RETURNING_DIALECTS = frozenset({'postgresql', 'sqlite', 'cockroachdb', 'duckdb', 'mssql'})


def reject_embedded_dml(expression):
    # SELECT can carry a writable CTE, even one the outer query never refers to.
    if expression is not None and any(isinstance(node, UpdateBase) for node in visitors.iterate(expression)):
        from .dbmerge import IncorrectParameter
        raise IncorrectParameter('dry_run does not support DML inside source queries or conditions')


@dataclass
class MergeSchemaPlan:
    """Target DDL a dry run would need, not DDL it executed."""

    create_schema: str | None = None
    create_table: bool = False
    columns: dict[str, TypeEngine] = field(default_factory=dict)
    skipped_columns: tuple[str, ...] = ()
    blocked_reason: str | None = None


@dataclass
class MergeChanges:
    """Keys or rows grouped by the operation that selected or wrote them."""

    inserted: list[dict[str, Any]] = field(default_factory=list)
    updated: list[dict[str, Any]] = field(default_factory=list)
    deleted: list[dict[str, Any]] = field(default_factory=list)


def _rewrite_query_for_planned_target(merge, statement):
    """Make a candidate SELECT work against the current database, without target DDL.

    Replace references to the planned target (including its aliases) with a
    subquery that has the planned columns. A missing table reads as empty;
    missing columns on an existing table read as typed NULLs. If the target
    already has the planned schema, leave the query alone.
    """
    planned_target, physical = merge.table, merge._physical_target
    if planned_target is physical:
        return statement
    staging = merge.temp_table
    if physical is None:
        readable_target = select(*staging.c).where(false()).subquery('dbmerge_preview_target')
    else:
        # A scalar query with no rows is a SQL NULL of the column's native
        # type, including types that the backend cannot CAST to (e.g. LOBs).
        cols = [physical.c[c.name] if c.name in physical.c else
                select(staging.c[c.name]).where(false()).correlate(None).scalar_subquery().label(c.name)
                for c in planned_target.c]
        readable_target = select(*cols).subquery('dbmerge_preview_target')
    replacements = {planned_target: readable_target}

    def replace(node):
        if node is planned_target:
            return readable_target
        if isinstance(node, Alias) and node.element is planned_target:
            if node not in replacements:
                replacements[node] = readable_target.alias(node.name)
            return replacements[node]
        relation = getattr(node, 'table', None)
        if relation is planned_target or isinstance(relation, Alias) and relation.element is planned_target:
            return replace(relation).c[node.name]
        return None

    return visitors.replacement_traverse(statement, {}, replace)


def count_and_record_candidates(merge, phase, candidates, values=None):
    """Return the phase's candidate count and record keys or rows if requested.

    With no returning mode, count in SQL without fetching candidate rows.
    Otherwise, append the selected keys or row images to the phase's changes.
    """
    mode = merge.returning
    if mode is None:
        statement = select(func.count()).select_from(candidates.subquery())
    elif mode == 'keys':
        cols = merge.temp_table.c if phase == 'inserted' else merge.table.c
        projection = {name: cols[name] for name in merge.key}
    else:
        # Explicit assignments win. A None *expression* means the value will
        # only be known at write time, unlike an SQL literal NULL.
        projection = {}
        for col in merge.table.c:
            if values is not None and col.name in values:
                value = values[col.name]
            elif phase == 'inserted' and col.nullable and not any(
                    (col.default is not None, col.server_default is not None,
                     col.identity is not None, col.computed is not None)):
                value = col  # NULL from the unmatched side of the insert join
            elif phase != 'inserted' and (values is None or col.computed is None):
                value = col
            else:
                value = None
            if value is not None:
                projection[col.name] = value
    if mode is not None:
        statement = candidates.with_only_columns(*projection.values(), maintain_column_froms=True)
    statement = _rewrite_query_for_planned_target(merge, statement)
    if mode is None:
        return merge.conn.scalar(statement)
    with merge.conn.execute(statement) as result:
        rows = getattr(merge._changes, phase)
        rows.extend(dict(zip(projection, row)) for row in result)
        return len(rows)