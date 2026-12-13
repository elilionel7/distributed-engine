"""
Process-crash tests: a real worker in a separate process, killed.

The worker runs in a spawned child process so the test can end it
with SIGKILL: no finally blocks, no finalization, no cooperation.
Recovery must then come from the database state alone.

Only serializable data and multiprocessing primitives cross the
process boundary. Pools, connections and threads are constructed
inside the child, never inherited from the parent.
"""

import multiprocessing
import signal
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from typing import Any, Callable, Iterator, Tuple
from unittest.mock import patch
from uuid import UUID

import pytest
from psycopg import Connection

from engine.config import DatabaseConfig, WorkerConfig
from engine.persistence.db import get_test_database_url
from engine.persistence.get_job_state import (
    get_job_state as read_job_state,
)
from engine.persistence.pools import DatabasePools
from engine.workers.recover_expired_job import recover_expired_jobs
from engine.workers.run_worker import run_worker
from tests.helpers import get_job_state, insert_job

EXECUTE_JOB = "engine.workers.process_job.execute_job"

WORKER_ID = "crash-worker-A"
OTHER_WORKER_ID = "crash-worker-B"

# Defined here rather than imported from another test module: a
# lease short enough to expire within the test, renewed several
# times a second while the worker lives.
CRASH_CONFIG = WorkerConfig(
    lease_seconds=3.0,
    heartbeat_interval=0.25,
    lease_safety_margin=1.0,
    heartbeat_retry_delay=0.25,
    poll_initial_delay=0.02,
    poll_max_delay=0.1,
    recovery_interval=0.2,
)

# How long the child's execution waits to be released before failing
# itself. A secondary safeguard only: a child stuck elsewhere, for
# example in database I/O, is not covered, so the parent remains
# responsible for terminating and joining it.
CHILD_RELEASE_TIMEOUT = 30.0

# spawn: the child starts from a fresh interpreter and inherits no
# pools, connections or threads from the parent.
MP_CONTEXT = multiprocessing.get_context("spawn")

# Initial testing budgets, not measured requirements.
PROCESS_START_TIMEOUT = 15.0
PROCESS_JOIN_TIMEOUT = 5.0
PROCESS_POLL_INTERVAL = 0.02
# Budget for a killed worker's lease to expire naturally: the full
# lease plus room for scheduling delays.
LEASE_EXPIRY_TIMEOUT = CRASH_CONFIG.lease_seconds + 7.0


def _worker_process_target(
    database_url: str,
    worker_id: str,
    config: WorkerConfig,
    entered: Any,
    release_execution: Any,
    target_job_id: UUID,
) -> None:
    """
    Run a real worker inside the child process.

    Only target_job_id blocks for the parent; any other job (a
    witness) completes at once and the worker keeps polling.

    Module level, so spawn can import and resolve it in the new
    interpreter. The patch is applied here: a patch in the parent
    does not exist in a spawned child.

    The finally block covers normal exits and ordinary exceptions.
    It does not run under SIGKILL, which is intended: recovery must
    not depend on the crashed worker cleaning up.
    """
    pools = DatabasePools(database_url, DatabaseConfig())
    # Local to the child: this test is about abrupt termination, so
    # the parent never requests a graceful shutdown.
    stop_event = threading.Event()

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        if job["id"] != target_job_id:
            # A witness job: finish immediately, keep polling.
            return
        entered.set()
        if not release_execution.wait(CHILD_RELEASE_TIMEOUT):
            # BaseException: not swallowed by the production
            # job-failure handler, so the child exits with an error.
            pytest.fail("Execution was never released")
        # Released normally: finish this job, then stop rather than
        # keep polling for more. Never reached under SIGKILL.
        stop_event.set()

    try:
        pools.open()
        with patch(EXECUTE_JOB, side_effect=execute):
            run_worker(pools, worker_id, config, stop_event)
    finally:
        pools.close()


@contextmanager
def _running_worker_process(
    database_url: str,
    worker_id: str,
    config: WorkerConfig,
    target_job_id: UUID,
) -> Iterator[Tuple[Any, Any, Any]]:
    """
    Run _worker_process_target in a spawned child; always kill it.

    Yields (process, entered, release_execution). Cleanup uses
    SIGKILL, never a release or a graceful terminate: it must not
    depend on the worker's cooperation, nor let an unexpected job
    finalization happen. The multiprocessing events are not touched
    after the kill, since the child may have died holding one of
    their internal locks.

    After a failing body, a child that fails to exit, or a cleanup
    operation that raises, is reported to stderr rather than
    replacing the original failure. After a passing body, both fail
    the test.
    """
    entered = MP_CONTEXT.Event()
    release_execution = MP_CONTEXT.Event()
    process = MP_CONTEXT.Process(
        target=_worker_process_target,
        args=(
            database_url,
            worker_id,
            config,
            entered,
            release_execution,
            target_job_id,
        ),
        name=f"test-process-{worker_id}",
        daemon=True,  # Secondary safeguard during normal parent shutdown.
    )
    process.start()

    body_failed = True
    try:
        yield process, entered, release_execution
        body_failed = False
    finally:
        stuck = False
        try:
            if process.is_alive():
                process.kill()
            process.join(PROCESS_JOIN_TIMEOUT)
            stuck = process.is_alive()
            if not stuck:
                # Only once terminated: close() raises on a live
                # process.
                process.close()
        except Exception:
            if not body_failed:
                raise
            # Report, never replace, the original failure.
            print("Worker process cleanup also failed:", file=sys.stderr)
            traceback.print_exc()

        # Outside the try, so this failure is not itself caught as a
        # cleanup exception.
        if stuck:
            message = (
                f"Worker process {process.pid} failed to exit "
                f"within {PROCESS_JOIN_TIMEOUT} seconds"
            )
            if body_failed:
                print(f"Also: {message}", file=sys.stderr)
            else:
                raise AssertionError(message)


def _wait_until_process(
    predicate: Callable[[], bool],
    process: Any,
    *,
    timeout: float = PROCESS_START_TIMEOUT,
) -> None:
    """
    Poll predicate until true, failing at once if the child exited.

    For a child expected to stay alive. Once a worker has been
    killed on purpose, poll the database instead.
    """
    deadline = time.monotonic() + timeout
    while True:
        # Exit code first: a child that sets entered and then dies
        # must not be reported ready. This narrows that window; it
        # cannot guarantee the child is still alive afterwards.
        exitcode = process.exitcode
        if exitcode is not None:
            raise AssertionError(
                f"Worker process {process.name} (pid {process.pid}) "
                f"exited unexpectedly with exit code {exitcode}"
            )
        if predicate():
            return
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"Condition not met within {timeout} seconds"
            )
        time.sleep(PROCESS_POLL_INTERVAL)


def test_killed_worker_leaves_recoverable_job(
    clean_jobs: None,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a, max_attempts=3)

    with _running_worker_process(
        get_test_database_url(), WORKER_ID, CRASH_CONFIG, job_id
    ) as (process, entered, _):
        # A committed claim, with execution under way, before the kill.
        _wait_until_process(entered.is_set, process)
        state = read_job_state(conn_a, job_id)
        assert state is not None
        assert (
            state.status,
            state.worker_id,
            state.attempt,
            state.lease_is_live,
        ) == ("RUNNING", WORKER_ID, 1, True)

        assert process.is_alive()
        process.kill()
        process.join(PROCESS_JOIN_TIMEOUT)
        assert not process.is_alive()
        # A forced termination, not a normal exit or a Python error.
        # Inside the context: the handle is closed on exit. Neither
        # event is touched from here on.
        assert process.exitcode == -signal.SIGKILL

    # Read only after the process is gone, so no heartbeat can renew
    # it between this read and the kill.
    status, worker_id, crashed_lease, attempt = get_job_state(
        conn_a, job_id
    )
    assert (status, worker_id, attempt) == ("RUNNING", WORKER_ID, 1)
    assert crashed_lease is not None

    # Natural expiration: no expire_lease(), only time passing with
    # no heartbeat. Liveness by PostgreSQL's clock, which also
    # covers a renewal still committing when the process died; the
    # test's own budget by the monotonic clock.
    deadline = time.monotonic() + LEASE_EXPIRY_TIMEOUT
    while True:
        state = read_job_state(conn_a, job_id)
        assert state is not None
        # Nothing may change the job while it waits for recovery.
        assert (state.status, state.worker_id, state.attempt) == (
            "RUNNING",
            WORKER_ID,
            1,
        )
        if not state.lease_is_live:
            break
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"Lease still live after {LEASE_EXPIRY_TIMEOUT} seconds"
            )
        time.sleep(PROCESS_POLL_INTERVAL)

    # Real recovery, invoked directly: the crashed worker plays no
    # part. Reclaiming by another worker belongs to 9.7.2.
    counts = recover_expired_jobs(conn_a)
    assert counts == {"retried": 1, "failed": 0}

    # Attempt preserved until the next successful claim.
    assert get_job_state(conn_a, job_id) == ("PENDING", None, None, 1)


def test_healthy_worker_recovers_crashed_workers_job(
    clean_jobs: None,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a, max_attempts=3)
    database_url = get_test_database_url()

    with _running_worker_process(
        database_url, WORKER_ID, CRASH_CONFIG, job_id
    ) as (process_a, entered_a, _):
        _wait_until_process(entered_a.is_set, process_a)
        state = read_job_state(conn_a, job_id)
        assert state is not None
        assert (
            state.status,
            state.worker_id,
            state.attempt,
            state.lease_is_live,
        ) == ("RUNNING", WORKER_ID, 1, True)

        with _running_worker_process(
            database_url, OTHER_WORKER_ID, CRASH_CONFIG, job_id
        ) as (process_b, entered_b, release_b):
            # A is blocked in the original job, so only B can claim
            # the witness: proof B is operational before the crash.
            witness_job_id = insert_job(conn_a)
            _wait_until_process(
                lambda: get_job_state(conn_a, witness_job_id)[0]
                == "COMPLETED",
                process_b,
            )
            assert get_job_state(conn_a, witness_job_id) == (
                "COMPLETED",
                OTHER_WORKER_ID,
                None,
                1,
            )

            # B has not reclaimed the original job prematurely.
            assert process_a.is_alive()
            assert process_b.is_alive()
            assert not entered_b.is_set()
            state = read_job_state(conn_a, job_id)
            assert state is not None
            assert (
                state.status,
                state.worker_id,
                state.attempt,
                state.lease_is_live,
            ) == ("RUNNING", WORKER_ID, 1, True)

            process_a.kill()
            process_a.join(PROCESS_JOIN_TIMEOUT)
            assert not process_a.is_alive()
            assert process_a.exitcode == -signal.SIGKILL
            # A's events are not touched from here on.

            # No recover_expired_jobs() or expire_lease(): B's own
            # recovery and claim loops must take the job over once
            # A's lease expires naturally.
            _wait_until_process(
                entered_b.is_set,
                process_b,
                timeout=LEASE_EXPIRY_TIMEOUT,
            )
            state = read_job_state(conn_a, job_id)
            assert state is not None
            assert (
                state.status,
                state.worker_id,
                state.attempt,
                state.lease_is_live,
            ) == ("RUNNING", OTHER_WORKER_ID, 2, True)

            # A normal exit this time. Not _wait_until_process(),
            # which treats any exit as a failure.
            release_b.set()
            process_b.join(PROCESS_JOIN_TIMEOUT)
            assert not process_b.is_alive()
            assert process_b.exitcode == 0

    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        OTHER_WORKER_ID,
        None,
        2,
    )
    assert get_job_state(conn_a, witness_job_id) == (
        "COMPLETED",
        OTHER_WORKER_ID,
        None,
        1,
    )


def test_crashed_worker_job_fails_when_attempts_exhausted(
    clean_jobs: None,
    conn_a: Connection[Any],
) -> None:
    # One attempt: A's claim uses the whole retry budget.
    job_id = insert_job(conn_a, max_attempts=1)
    database_url = get_test_database_url()

    with _running_worker_process(
        database_url, WORKER_ID, CRASH_CONFIG, job_id
    ) as (process_a, entered_a, _):
        _wait_until_process(entered_a.is_set, process_a)
        state = read_job_state(conn_a, job_id)
        assert state is not None
        assert (
            state.status,
            state.worker_id,
            state.attempt,
            state.lease_is_live,
        ) == ("RUNNING", WORKER_ID, 1, True)

        with _running_worker_process(
            database_url, OTHER_WORKER_ID, CRASH_CONFIG, job_id
        ) as (process_b, entered_b, _):
            # Witness 1, before the crash: B is operational.
            witness_before = insert_job(conn_a)
            _wait_until_process(
                lambda: get_job_state(conn_a, witness_before)[0]
                == "COMPLETED",
                process_b,
            )
            assert get_job_state(conn_a, witness_before) == (
                "COMPLETED",
                OTHER_WORKER_ID,
                None,
                1,
            )

            assert process_a.is_alive()
            assert process_b.is_alive()
            assert not entered_b.is_set()
            state = read_job_state(conn_a, job_id)
            assert state is not None
            assert (
                state.status,
                state.worker_id,
                state.attempt,
                state.lease_is_live,
            ) == ("RUNNING", WORKER_ID, 1, True)

            process_a.kill()
            process_a.join(PROCESS_JOIN_TIMEOUT)
            assert not process_a.is_alive()
            assert process_a.exitcode == -signal.SIGKILL
            # A's events are not touched from here on.

            # B must recover the job but never execute it, so wait on
            # the persisted status rather than entered_b. No manual
            # recovery or lease expiry.
            _wait_until_process(
                lambda: get_job_state(conn_a, job_id)[0] == "FAILED",
                process_b,
                timeout=LEASE_EXPIRY_TIMEOUT,
            )
            assert not entered_b.is_set()

            # Witness 2, after recovery: B keeps processing healthy
            # jobs after meeting the exhausted one.
            witness_after = insert_job(conn_a)
            _wait_until_process(
                lambda: get_job_state(conn_a, witness_after)[0]
                == "COMPLETED",
                process_b,
            )

            assert process_b.is_alive()
            assert not entered_b.is_set()
            assert get_job_state(conn_a, job_id) == (
                "FAILED",
                None,
                None,
                1,
            )
            # No release_b: B never entered the target job. The
            # context manager's kill ends it; graceful shutdown is
            # not what this test is about.

    assert get_job_state(conn_a, job_id) == ("FAILED", None, None, 1)
    assert get_job_state(conn_a, witness_before) == (
        "COMPLETED",
        OTHER_WORKER_ID,
        None,
        1,
    )
    assert get_job_state(conn_a, witness_after) == (
        "COMPLETED",
        OTHER_WORKER_ID,
        None,
        1,
    )
