"""
Integration tests for recovery_loop() against PostgreSQL.

Real DatabasePools, threads and threading.Event; the recovery SQL
itself is covered by test_recover_expired_jobs.py. Every update
commits, so these use clean_jobs rather than rollback_conn.

Persisted state is observed through conn_a with bounded polling
instead of fixed sleeps. This reduces timing-related failures on
slow machines rather than eliminating them: POLL_TIMEOUT is still a
bound. The recovery thread is always stopped and joined before the
pools close.
"""

import threading
import time
from contextlib import contextmanager
from typing import (
    Any, Callable, Dict, Iterator, List, Optional, Tuple,
)
from unittest.mock import patch
from uuid import UUID

from psycopg import Connection

from engine.config import WorkerConfig
from engine.persistence.pools import DatabasePools
from engine.workers.recover_expired_job import recover_expired_jobs
from engine.workers.recovery_loop import recovery_loop
from tests.helpers import expire_lease, get_job_state, insert_job

RECOVER = "engine.workers.recovery_loop.recover_expired_jobs"

# Long enough that a second pass cannot happen during a test, so
# anything observed was done by the first pass.
SINGLE_PASS = WorkerConfig(recovery_interval=60.0)
FAST_PASSES = WorkerConfig(recovery_interval=0.2)

POLL_TIMEOUT = 5.0
POLL_INTERVAL = 0.02
JOIN_TIMEOUT = 2.0


@contextmanager
def _recovery_thread(
    pools: DatabasePools,
    config: WorkerConfig,
    stop_event: Optional[threading.Event] = None,
) -> Iterator[Tuple[threading.Thread, threading.Event]]:
    """
    Run recovery_loop() in a real thread; always stop and join it.

    Pass stop_event to instrument it before the thread starts.
    """
    if stop_event is None:
        stop_event = threading.Event()

    thread = threading.Thread(
        target=recovery_loop,
        args=(pools, stop_event, config),
        name="recovery-test",
        daemon=True,  # never block interpreter exit if join fails
    )
    thread.start()

    try:
        yield thread, stop_event
    finally:
        stop_event.set()
        thread.join(JOIN_TIMEOUT)
        # Checked even when the body failed: fixture teardown closes
        # the pools next, under a thread that may still be using them.
        assert not thread.is_alive(), "Recovery thread failed to exit"


def _wait_until(condition: Callable[[], bool]) -> bool:
    """Poll condition until true or POLL_TIMEOUT elapses."""
    deadline = time.monotonic() + POLL_TIMEOUT
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(POLL_INTERVAL)
    return condition()


def _status(conn: Connection[Any], job_id: UUID) -> str:
    return get_job_state(conn, job_id)[0]


def _insert_expired(
    conn: Connection[Any],
    *,
    attempt: int,
    max_attempts: int = 3,
) -> UUID:
    job_id = insert_job(
        conn,
        status="RUNNING",
        worker_id="worker-stalled",
        attempt=attempt,
        max_attempts=max_attempts,
        lease_interval="30 seconds",
    )
    expire_lease(conn, job_id)
    return job_id


def test_recovers_expired_jobs_on_startup(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    retryable = _insert_expired(conn_a, attempt=1)
    exhausted = _insert_expired(conn_a, attempt=3)

    with _recovery_thread(database_pools, SINGLE_PASS):
        assert _wait_until(
            lambda: _status(conn_a, retryable) != "RUNNING"
            and _status(conn_a, exhausted) != "RUNNING"
        )

    # (status, worker_id, lease_expires_at, attempt)
    assert get_job_state(conn_a, retryable) == ("PENDING", None, None, 1)
    assert get_job_state(conn_a, exhausted) == ("FAILED", None, None, 3)


def test_recovers_jobs_on_subsequent_pass(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(
        conn_a,
        status="RUNNING",
        worker_id="worker-stalled",
        attempt=1,
        lease_interval="30 seconds",
    )

    results: List[Dict[str, int]] = []
    first_pass_done = threading.Event()

    def tracking_recover(conn: Connection[Any]) -> Dict[str, int]:
        result = recover_expired_jobs(conn)
        results.append(result)
        first_pass_done.set()
        return result

    with patch(RECOVER, side_effect=tracking_recover), \
            _recovery_thread(database_pools, FAST_PASSES):
        # Expire the lease only after the first pass has committed,
        # so only a later pass can recover the job.
        assert first_pass_done.wait(POLL_TIMEOUT)
        expire_lease(conn_a, job_id)

        assert _wait_until(lambda: _status(conn_a, job_id) == "PENDING")

    assert results[0] == {"retried": 0, "failed": 0}
    assert {"retried": 1, "failed": 0} in results[1:]
    assert get_job_state(conn_a, job_id) == ("PENDING", None, None, 1)


def test_preserves_live_leases(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    live = insert_job(
        conn_a,
        status="RUNNING",
        worker_id="worker-live",
        attempt=1,
        lease_interval="30 seconds",
    )
    # Recovered in the same UPDATE as any live-lease mistake would
    # be, so its recovery proves a pass has completed.
    witness = _insert_expired(conn_a, attempt=1)
    before = get_job_state(conn_a, live)

    with _recovery_thread(database_pools, SINGLE_PASS):
        assert _wait_until(lambda: _status(conn_a, witness) == "PENDING")

    assert get_job_state(conn_a, live) == before


def test_shutdown_interrupts_recovery_wait(
    clean_jobs: None,
    database_pools: DatabasePools,
) -> None:
    # A committed recovery does not prove the thread has reached its
    # wait, so observe the wait itself while keeping its real
    # behaviour.
    stop_event = threading.Event()
    waiting = threading.Event()
    real_wait = stop_event.wait

    def observed_wait(timeout: Optional[float] = None) -> bool:
        waiting.set()
        return real_wait(timeout)

    with patch.object(
        stop_event, "wait", side_effect=observed_wait
    ) as wait_spy, _recovery_thread(
        database_pools, SINGLE_PASS, stop_event
    ) as (thread, _):
        # The first pass is done and the thread has entered its 60s
        # wait (bar a tiny window before the real wait begins, which
        # the real event handles either way).
        assert waiting.wait(POLL_TIMEOUT)
        # Still running normally, not stopped by a recovery error.
        assert thread.is_alive()
        assert not stop_event.is_set()

        started = time.monotonic()
        stop_event.set()
        thread.join(JOIN_TIMEOUT)
        elapsed = time.monotonic() - started

        # Checked here, so the context manager's second join cannot
        # hide a thread that missed the first one.
        assert not thread.is_alive()
        # Far below the 60s interval: the wait was interrupted.
        assert elapsed < JOIN_TIMEOUT

    # One pass, one wait, and no second pass after shutdown.
    wait_spy.assert_called_once_with(SINGLE_PASS.recovery_interval)
