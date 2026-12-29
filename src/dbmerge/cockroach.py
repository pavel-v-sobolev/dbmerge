"""CockroachDB-specific transaction retry support."""

from sqlalchemy.exc import DBAPIError

from ._retry import wait_for_retry

MAX_RETRIES = 5
INITIAL_BACKOFF_SECONDS = 0.05
MAX_BACKOFF_SECONDS = 1.0


def _is_retryable(error: BaseException) -> bool:
    """CockroachDB reports transaction restarts as SQLSTATE 40001."""
    current = error
    seen = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if getattr(current, 'sqlstate', None) == '40001' or getattr(current, 'pgcode', None) == '40001':
            return True
        current = current.__cause__ or current.__context__ or getattr(current, 'orig', None)
    return False


def execute_merge(merge, run_steps):
    """Retry the whole merge after a CockroachDB serialization failure.

    On retry, use a fresh session and staging table. With step commits enabled,
    earlier writes remain committed; retry re-runs the phases rather than undoing them.
    """
    for attempt in range(merge.retry_count + 1):
        try:
            return run_steps()
        except DBAPIError as error:
            if not _is_retryable(error):
                raise
            if attempt < merge.retry_count:
                try:
                    merge.conn.rollback()
                except Exception:
                    pass
                # Release the session before sleeping. Final failure cleanup belongs to _exec.
                staging = merge.temp_table
                merge._drop_temp_table()
                merge._close_connection()
            reason = f'{type(error.orig).__name__} (SQLSTATE 40001)'
            if not wait_for_retry(merge, 'CockroachDB', attempt, reason,
                                  INITIAL_BACKOFF_SECONDS, MAX_BACKOFF_SECONDS):
                raise
            merge.conn = merge.engine.connect()
            merge._reset_statistics()
            # Conditions passed to exec() reference this exact Table. Replacing
            # it can add a stale FROM even when the generated name is identical.
            staging.create(merge.conn, checkfirst=False)
            merge.conn.commit()
            merge.temp_table = staging