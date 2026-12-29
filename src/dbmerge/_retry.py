"""Backoff and diagnostics shared by dialect-specific merge retries."""

from random import uniform
from time import sleep

from .dbmerge import logger


def wait_for_retry(merge, backend, attempt, reason, initial, maximum):
    # Log exception types only: driver messages can include SQL and parameters.
    if attempt >= merge.retry_count:
        logger.error('%s merge failed for "%s" after %d attempts (%d retries exhausted): %s during %s',
                     backend, merge.table_full_name, attempt + 1, merge.retry_count, reason, merge._retry_phase)
        return False
    # Bound the exponent even for unusually large user-supplied retry budgets.
    base = min(initial * 2 ** min(attempt, 32), maximum)
    delay = base * uniform(0.8, 1.2)
    logger.warning('%s merge retry %d/%d for "%s" after %s during %s; waiting %.2fs',
                   backend, attempt + 1, merge.retry_count, merge.table_full_name, reason, merge._retry_phase, delay)
    sleep(delay)
    return True