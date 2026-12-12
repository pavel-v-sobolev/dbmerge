"""SQL Server restrictions on returning affected rows via OUTPUT."""

from sqlalchemy import text

from .dbmerge import IncorrectParameter


def validate_returning_target(merge):
    # OUTPUT without INTO is forbidden for an action with an enabled trigger.
    # Reject such targets up front, even if a particular input would not use
    # the action, so a later phase cannot fail after earlier phases committed.
    target = merge.conn.dialect.identifier_preparer.format_table(merge.table)
    has_trigger = merge.conn.scalar(text(
        'SELECT TOP (1) 1 FROM sys.triggers '
        'WHERE parent_class = 1 AND parent_id = OBJECT_ID(:target) AND is_disabled = 0'
    ), {'target': target})
    if has_trigger:
        raise IncorrectParameter(f'SQL Server returning does not support enabled DML triggers on {target}')