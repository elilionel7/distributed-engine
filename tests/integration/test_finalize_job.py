"""
Integration tests for finalize_job() against PostgreSQL.

Real DatabasePools, AttemptState, WorkerConfig and persistence
functions; no heartbeat or watchdog threads. Every write commits for
real, so these use clean_jobs instead of rollback_conn: inside an
outer transaction, complete_job()'s transaction would only be a
savepoint.

Jobs are set up and checked through conn_a, a separate session from
the pools, so each assertion sees what other workers would see.
"""

import time
from typing import Any
from uuid import UUID

from psycopg import Connection

from engine.config import WorkerConfig
from engine.persistence.get_job_state import JobState, get_job_state
from engine.persistence.pools import DatabasePools
from engine.workers.attempt_state import AttemptState
from engine.workers.finalize_job import finalize_job
from tests.helpers import get_job_state as get_persisted_state
from tests.helpers import insert_job

CONFIG = WorkerConfig()
WORKER_ID = "worker-A"
OTHER_WORKER_ID = "worker-B"


def _finalize(
    pools: DatabasePools,
    job_id: UUID,
    attempt: int,
    *,
    failed: bool,
) -> bool:
    """
    Finalize as worker A with an initially safe local AttemptState.

    Local safety is independent of persisted ownership and lease
    validity: no claim happens here.
    """
    state = AttemptState(time.monotonic(), CONFIG)

    return finalize_job(
        pools, job_id, WORKER_ID, attempt, state, CONFIG, failed
    )


def _insert_running(
    conn: Connection[Any],
    *,
    worker_id: str = WORKER_ID,
    attempt: int = 1,
    max_attempts: int = 3,
    lease_interval: str = "30 seconds",
) -> UUID:
    return insert_job(
        conn,
        status="RUNNING",
        worker_id=worker_id,
        attempt=attempt,
        max_attempts=max_attempts,
        lease_interval=lease_interval,
    )


def test_successful_completion_persists_completed(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)

    assert _finalize(database_pools, job_id, 1, failed=False) is True

    assert get_job_state(conn_a, job_id) == JobState(
        status="COMPLETED",
        worker_id=WORKER_ID,
        attempt=1,
        lease_is_live=False,
    )
    # Cleared, not merely expired.
    assert get_persisted_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )


def test_failed_execution_requeues_when_attempts_remain(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a, attempt=1, max_attempts=3)

    # False: the failure was recorded, but nothing was completed.
    assert _finalize(database_pools, job_id, 1, failed=True) is False

    assert get_job_state(conn_a, job_id) == JobState(
        status="PENDING",
        worker_id=None,
        attempt=1,
        lease_is_live=False,
    )
    assert get_persisted_state(conn_a, job_id) == ("PENDING", None, None, 1)


def test_failed_execution_persists_failed_when_attempts_exhausted(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a, attempt=3, max_attempts=3)

    assert _finalize(database_pools, job_id, 3, failed=True) is False

    assert get_job_state(conn_a, job_id) == JobState(
        status="FAILED",
        worker_id=None,
        attempt=3,
        lease_is_live=False,
    )
    assert get_persisted_state(conn_a, job_id) == ("FAILED", None, None, 3)


def test_stale_attempt_cannot_finalize_another_workers_job(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    # Worker B holds attempt 2; worker A still thinks it has attempt 1.
    job_id = _insert_running(conn_a, worker_id=OTHER_WORKER_ID, attempt=2)
    before = get_persisted_state(conn_a, job_id)

    assert _finalize(database_pools, job_id, 1, failed=False) is False

    # Unchanged, down to the lease timestamp: a renewal or reset by
    # worker A would still leave lease_is_live True.
    assert get_persisted_state(conn_a, job_id) == before
    assert get_job_state(conn_a, job_id) == JobState(
        status="RUNNING",
        worker_id=OTHER_WORKER_ID,
        attempt=2,
        lease_is_live=True,
    )


def test_expired_lease_prevents_finalization(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    # Locally the attempt looks safe; PostgreSQL says the lease has
    # expired. The database decides.
    job_id = _insert_running(conn_a, lease_interval="-1 second")
    before = get_persisted_state(conn_a, job_id)

    assert _finalize(database_pools, job_id, 1, failed=False) is False

    assert get_persisted_state(conn_a, job_id) == before
    # Not completed, and left for recovery to requeue.
    assert get_job_state(conn_a, job_id) == JobState(
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_is_live=False,
    )
