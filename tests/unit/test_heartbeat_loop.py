"""
Unit tests for heartbeat_loop().

AttemptState, the pool, renew_lease() and the clock are mocked: the
real synchronization behaviour of AttemptState is covered by its own
tests. WorkerConfig is real (interval 10.0, retry delay 2.0, lease 30.0).
Each test runs heartbeat_loop() synchronously, with no threads.
"""

import logging
import uuid
from typing import Optional
from unittest.mock import MagicMock, call, patch

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolClosed, PoolTimeout

from engine.config import WorkerConfig
from engine.workers.heartbeat_loop import _is_retryable_error, heartbeat_loop

CLOCK = "engine.workers.heartbeat_loop.time.monotonic"
RENEW_LEASE = "engine.workers.heartbeat_loop.renew_lease"

JOB_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")
WORKER_ID = "worker-1"
ATTEMPT = 1

CONFIG = WorkerConfig()
INTERVAL = call(CONFIG.heartbeat_interval)
RETRY = call(CONFIG.heartbeat_retry_delay)


# --- Group A: exception classification --------------------------------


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
def test_is_retryable_error(exc: Exception, expected: bool) -> None:
    assert _is_retryable_error(exc) is expected


# --- Group B: heartbeat behaviour -------------------------------------


def _make_state(
    wait_results: list,
    *,
    cancelled: bool = False,
) -> MagicMock:
    """
    Mock AttemptState. wait_results drives wait_until_renewal(), in
    call order, covering both the interval and the retry waits.
    """
    state = MagicMock()
    state.wait_until_renewal.side_effect = wait_results
    state.is_safe.return_value = True
    state.confirm_renewal.return_value = True
    state.ownership_lost.is_set.return_value = cancelled
    return state


def _make_pool() -> tuple[MagicMock, MagicMock]:
    """Mock pool whose connection() context manager yields conn."""
    pool = MagicMock()
    conn = pool.connection.return_value.__enter__.return_value
    return pool, conn


def _run(
    pool: MagicMock,
    state: MagicMock,
    *,
    renew: Optional[list] = None,
    clock: Optional[list] = None,
) -> MagicMock:
    """Run heartbeat_loop() synchronously; return the renew_lease mock."""
    with patch(RENEW_LEASE, side_effect=renew or [True]) as renew_lease, \
            patch(CLOCK, side_effect=clock or [110.0] * 10):
        heartbeat_loop(pool, JOB_ID, WORKER_ID, ATTEMPT, state, CONFIG)

    return renew_lease


def test_successful_renewal_resumes_normal_interval() -> None:
    state = _make_state([True, False])
    pool, conn = _make_pool()

    renew_lease = _run(pool, state, renew=[True], clock=[110.0])

    renew_lease.assert_called_once_with(
        conn,
        JOB_ID,
        WORKER_ID,
        ATTEMPT,
        lease_seconds=CONFIG.lease_seconds,
    )
    # Anchored to the time captured before acquiring the connection.
    state.confirm_renewal.assert_called_once_with(110.0)
    # Back to the normal interval after the renewal.
    assert state.wait_until_renewal.call_args_list == [INTERVAL, INTERVAL]
    state.cancel.assert_not_called()


def test_stopped_before_first_renewal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    state = _make_state([False])
    pool, _ = _make_pool()

    renew_lease = _run(pool, state)

    pool.connection.assert_not_called()
    renew_lease.assert_not_called()
    state.cancel.assert_not_called()
    assert "attempt cancelled" not in caplog.text


def test_cancelled_before_first_renewal(
    caplog: pytest.LogCaptureFixture,
) -> None:
    state = _make_state([False], cancelled=True)
    pool, _ = _make_pool()

    with caplog.at_level(logging.WARNING):
        renew_lease = _run(pool, state)

    pool.connection.assert_not_called()
    renew_lease.assert_not_called()
    # Already cancelled elsewhere: the heartbeat does not cancel again.
    state.cancel.assert_not_called()
    assert "attempt cancelled" in caplog.text


def test_unsafe_after_pool_acquisition() -> None:
    state = _make_state([True, True])
    state.is_safe.return_value = False
    pool, _ = _make_pool()

    renew_lease = _run(pool, state)

    renew_lease.assert_not_called()
    # The connection was still returned to the pool.
    pool.connection.return_value.__exit__.assert_called_once()
    state.confirm_renewal.assert_not_called()
    # Exited without waiting for another interval.
    assert state.wait_until_renewal.call_args_list == [INTERVAL]


def test_database_rejects_renewal() -> None:
    state = _make_state([True, True])
    pool, _ = _make_pool()

    renew_lease = _run(pool, state, renew=[False])

    renew_lease.assert_called_once()
    state.cancel.assert_called_once_with()
    state.confirm_renewal.assert_not_called()
    # No retry wait: a rejection is definitive.
    assert state.wait_until_renewal.call_args_list == [INTERVAL]


def test_transient_renewal_failure_is_retried() -> None:
    state = _make_state([True, True, False])
    pool, _ = _make_pool()

    renew_lease = _run(
        pool,
        state,
        renew=[errors.QueryCanceled(), True],
        clock=[110.0, 112.0],
    )

    assert renew_lease.call_count == 2
    # Waited the retry delay, not the normal interval, after failing.
    assert state.wait_until_renewal.call_args_list == [INTERVAL, RETRY, INTERVAL]
    # Anchored to the successful attempt's start, not the failed one.
    state.confirm_renewal.assert_called_once_with(112.0)
    state.cancel.assert_not_called()


def test_transient_pool_failure_is_retried() -> None:
    state = _make_state([True, True, False])
    pool, _ = _make_pool()
    context = pool.connection.return_value
    pool.connection.side_effect = [PoolTimeout(), context]

    renew_lease = _run(pool, state, renew=[True])

    assert pool.connection.call_count == 2
    renew_lease.assert_called_once()
    assert state.wait_until_renewal.call_args_list == [INTERVAL, RETRY, INTERVAL]
    state.confirm_renewal.assert_called_once()
    state.cancel.assert_not_called()


def test_repeated_transient_failures_exit_at_deadline() -> None:
    # The third retry wait returns False: AttemptState reached the
    # safety deadline and cancelled the attempt itself.
    state = _make_state([True, True, True, False], cancelled=True)
    pool, _ = _make_pool()

    renew_lease = _run(pool, state, renew=[errors.QueryCanceled()] * 3)

    assert renew_lease.call_count == 3
    assert state.wait_until_renewal.call_args_list == [
        INTERVAL,
        RETRY,
        RETRY,
        RETRY,
    ]
    state.confirm_renewal.assert_not_called()
    # Cancellation came from AttemptState, not the heartbeat.
    state.cancel.assert_not_called()


def test_nonretryable_failure_cancels(
    caplog: pytest.LogCaptureFixture,
) -> None:
    state = _make_state([True, True])
    pool, _ = _make_pool()

    with caplog.at_level(logging.ERROR):
        renew_lease = _run(pool, state, renew=[errors.SyntaxError()])

    renew_lease.assert_called_once()
    state.cancel.assert_called_once_with()
    assert state.wait_until_renewal.call_args_list == [INTERVAL]
    # Logged with a traceback, not swallowed.
    assert any(
        record.levelno == logging.ERROR
        and isinstance(record.exc_info[1], errors.SyntaxError)
        for record in caplog.records
    )


def test_stop_during_retry_wait() -> None:
    # The retry wait returns False because stop() was called.
    state = _make_state([True, False])
    pool, _ = _make_pool()

    renew_lease = _run(pool, state, renew=[errors.QueryCanceled(), True])

    renew_lease.assert_called_once()
    assert state.wait_until_renewal.call_args_list == [INTERVAL, RETRY]
    state.confirm_renewal.assert_not_called()
    state.cancel.assert_not_called()


def test_late_successful_renewal_exits() -> None:
    # PostgreSQL renewed, but confirm_renewal() rejects it locally.
    state = _make_state([True, True])
    state.confirm_renewal.return_value = False
    pool, _ = _make_pool()

    renew_lease = _run(pool, state, renew=[True])

    renew_lease.assert_called_once()
    state.confirm_renewal.assert_called_once()
    assert state.wait_until_renewal.call_args_list == [INTERVAL]
    state.cancel.assert_not_called()


def test_connection_released_before_retry_wait() -> None:
    pool, _ = _make_pool()
    context = pool.connection.return_value
    held_during_retry: list[bool] = []

    def wait_until_renewal(delay: float) -> bool:
        if delay == CONFIG.heartbeat_retry_delay:
            held = context.__enter__.call_count > context.__exit__.call_count
            held_during_retry.append(held)
            return False
        return True

    state = _make_state([])
    state.wait_until_renewal.side_effect = wait_until_renewal

    _run(pool, state, renew=[errors.QueryCanceled()])

    # The retry wait happened, with no connection checked out.
    assert held_during_retry == [False]
