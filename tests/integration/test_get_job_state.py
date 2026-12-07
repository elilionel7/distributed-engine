"""
Integration tests for get_job_state().

The production get_job_state() is imported from engine.persistence;
tests/helpers.py has an unrelated tuple-returning helper of the same
name, which is deliberately not imported here.

All tests use rollback_conn, so nothing is left in the database.
Inside its outer transaction NOW() is frozen at the transaction's
start, while get_job_state() compares against clock_timestamp().
"""

import uuid
from typing import Any

from psycopg import Connection

from engine.persistence.get_job_state import JobState, get_job_state
from engine.workers.complete_job import complete_job
from engine.workers.fail_job import fail_job
from tests.helpers import expire_lease, insert_job

WORKER_ID = "worker-A"


def test_running_job_with_live_lease(rollback_conn: Connection[Any]) -> None:
    job_id = insert_job(
        rollback_conn,
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_interval="30 seconds",
    )

    assert get_job_state(rollback_conn, job_id) == JobState(
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_is_live=True,
    )


def test_running_job_with_expired_lease(rollback_conn: Connection[Any]) -> None:
    job_id = insert_job(
        rollback_conn,
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_interval="30 seconds",
    )
    expire_lease(rollback_conn, job_id)

    # Still RUNNING and still ours on paper: only the lease says
    # ownership has lapsed.
    assert get_job_state(rollback_conn, job_id) == JobState(
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_is_live=False,
    )


def test_pending_job_has_no_live_lease(rollback_conn: Connection[Any]) -> None:
    # insert_job defaults: PENDING, no owner, NULL lease, attempt 0.
    job_id = insert_job(rollback_conn)

    # NULL lease must come back as False, not None.
    assert get_job_state(rollback_conn, job_id) == JobState(
        status="PENDING",
        worker_id=None,
        attempt=0,
        lease_is_live=False,
    )


def test_completed_job_preserves_attempt_identity(
    rollback_conn: Connection[Any],
) -> None:
    job_id = insert_job(
        rollback_conn,
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=1,
        lease_interval="30 seconds",
    )

    # Through the real completion, not a direct INSERT: reconciliation
    # relies on complete_job() keeping worker_id and attempt.
    assert complete_job(rollback_conn, job_id, WORKER_ID, 1) is True

    assert get_job_state(rollback_conn, job_id) == JobState(
        status="COMPLETED",
        worker_id=WORKER_ID,
        attempt=1,
        lease_is_live=False,
    )


def test_failed_job_has_no_live_lease(rollback_conn: Connection[Any]) -> None:
    # Last attempt, so fail_job() moves it to FAILED, not PENDING.
    job_id = insert_job(
        rollback_conn,
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=3,
        max_attempts=3,
        lease_interval="30 seconds",
    )

    assert fail_job(rollback_conn, job_id, WORKER_ID, 3) is True

    # fail_job() clears the owner, so a FAILED row cannot be
    # attributed to a worker.
    assert get_job_state(rollback_conn, job_id) == JobState(
        status="FAILED",
        worker_id=None,
        attempt=3,
        lease_is_live=False,
    )


def test_nonexistent_job_returns_none(rollback_conn: Connection[Any]) -> None:
    assert get_job_state(rollback_conn, uuid.uuid4()) is None