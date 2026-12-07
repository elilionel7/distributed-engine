"""Unit tests for is_retryable_database_error()."""

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolClosed, PoolTimeout

from engine.persistence.errors import is_retryable_database_error


@pytest.mark.parametrize(
    "exc, expected",
    [
        (PoolTimeout(), True),
        (errors.ConnectionException(), True),
        (errors.ConnectionFailure(), True),
        (errors.LockNotAvailable(), True),
        (errors.QueryCanceled(), True),
        (errors.SerializationFailure(), True),
        (errors.DeadlockDetected(), True),
        (psycopg.OperationalError(), True),
        (PoolClosed(), False),
        (errors.SyntaxError(), False),
        (errors.UndefinedTable(), False),
        (errors.InsufficientPrivilege(), False),
        # An OperationalError with a SQLSTATE outside the allowlist:
        # proves we don't retry every OperationalError subclass.
        (errors.AdminShutdown(), False),
        (TypeError(), False),
        (RuntimeError(), False),
    ],
    ids=lambda value: (
        type(value).__name__
        if isinstance(value, Exception)
        else ("retryable" if value else "permanent")
    ),
)
def test_is_retryable_database_error(exc: Exception, expected: bool) -> None:
    assert is_retryable_database_error(exc) is expected
