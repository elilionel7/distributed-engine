import psycopg
from psycopg import errors
from psycopg_pool import PoolClosed, PoolTimeout

# Retry failures classified as potentially transient.
# Unknown failures are conservatively treated as non-retryable.
RETRYABLE_DATABASE_ERRORS = (
    PoolTimeout,  # no free connection within acquire_timeout
    errors.LockNotAvailable,  # lock_timeout
    errors.QueryCanceled,  # statement_timeout
    errors.SerializationFailure,
    errors.DeadlockDetected,
)


def is_retryable_database_error(exc: Exception) -> bool:
    """
    Return True if retrying the same operation could plausibly succeed.

    An explicit allowlist: unknown errors are treated as permanent.

    Retryable does not mean the failed transaction rolled back: a
    write that raised may still have committed.
    """
    # PoolClosed is an OperationalError with no SQLSTATE, so it must
    # be excluded before the client-side rule below. A closed pool
    # will not reopen by itself.
    if isinstance(exc, PoolClosed):
        return False

    if isinstance(exc, RETRYABLE_DATABASE_ERRORS):
        return True

    if not isinstance(exc, psycopg.OperationalError):
        return False

    # No SQLSTATE: raised client-side, e.g. the server closed the
    # connection or the network dropped. The pool replaces the
    # broken connection, so a retry gets a fresh one.
    if exc.sqlstate is None:
        return True

    # SQLSTATE class 08, connection exceptions. Checked by prefix
    # because psycopg's 08xxx classes (ConnectionFailure, etc.) are
    # not subclasses of errors.ConnectionException.
    return exc.sqlstate.startswith("08")
