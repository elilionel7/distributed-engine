"""
Fault injection for finalize_job() against PostgreSQL.

Uses real connection pools and committed test data. Persistence
operations execute real SQL where applicable, with controlled
exceptions injected before or after transaction outcomes, by
patching the names finalize_job looks up.

These tests simulate uncertain database outcomes rather than actual
network disconnections.

Uses clean_jobs, database_pools and conn_a: an outer rollback
transaction would turn the writes under test into savepoints. conn_a
is a separate session, so every check sees committed state only.
"""

import time
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import psycopg
from psycopg import Connection, OperationalError

from engine.config import WorkerConfig
from engine.persistence.get_job_state import JobState
from engine.persistence.get_job_state import (
    get_job_state as real_get_job_state,
)
from engine.persistence.pools import DatabasePools
from engine.workers.attempt_state import AttemptState
from engine.workers.claim_job import claim_job
from engine.workers.complete_job import complete_job as real_complete_job
from engine.workers.fail_job import fail_job as real_fail_job
from engine.workers.finalize_job import finalize_job
from engine.workers.recover_expired_job import recover_expired_jobs
from tests.helpers import expire_lease
from tests.helpers import get_job_state as get_persisted_state
from tests.helpers import insert_job

MODULE = "engine.workers.finalize_job"

# Short retry delay, so retries don't slow the suite down.
CONFIG = WorkerConfig(finalization_retry_delay=0.01)
MAX_ATTEMPTS = CONFIG.finalization_max_retries + 1

WORKER_ID = "worker-A"
OTHER_WORKER_ID = "worker-B"
ATTEMPT = 1


def _insert_running(conn: Connection[Any]) -> UUID:
    """A job worker A holds as attempt 1, with a live lease."""
    return insert_job(
        conn,
        status="RUNNING",
        worker_id=WORKER_ID,
        attempt=ATTEMPT,
        max_attempts=3,
        lease_interval="30 seconds",
    )


def _finalize(pools: DatabasePools, job_id: UUID, *, failed: bool) -> bool:
    """Finalize as worker A with an initially safe local AttemptState."""
    state = AttemptState(time.monotonic(), CONFIG)

    return finalize_job(
        pools, job_id, WORKER_ID, ATTEMPT, state, CONFIG, failed
    )


def test_completion_commits_but_acknowledgment_is_lost(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)

    def complete_then_raise(
        conn: Connection[Any], job_id: UUID, worker_id: str, attempt: int
    ) -> bool:
        # The completion really commits; only its result is lost.
        recorded = real_complete_job(conn, job_id, worker_id, attempt)
        assert recorded is True
        raise OperationalError("Simulated lost acknowledgment")

    with patch(
        f"{MODULE}.complete_job", side_effect=complete_then_raise
    ) as complete, patch(
        f"{MODULE}.fail_job", wraps=real_fail_job
    ) as fail, patch(
        f"{MODULE}.get_job_state", wraps=real_get_job_state
    ) as read:
        assert _finalize(database_pools, job_id, failed=False) is True

    # Confirmed by reading, not by writing again.
    assert complete.call_count == 1
    assert read.call_count == 1
    fail.assert_not_called()

    assert get_persisted_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        ATTEMPT,
    )


def test_completion_rolled_back_is_retried(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)
    before = get_persisted_state(conn_a, job_id)
    write_attempts: list[int] = []

    def roll_back_first_attempt(
        conn: Connection[Any], job_id: UUID, worker_id: str, attempt: int
    ) -> bool:
        write_attempts.append(1)

        if len(write_attempts) > 1:
            return real_complete_job(conn, job_id, worker_id, attempt)

        # An outer transaction turns complete_job()'s own transaction
        # into a savepoint. Rollback undoes both: the UPDATE really
        # ran, and really never committed.
        with conn.transaction():
            assert real_complete_job(conn, job_id, worker_id, attempt)
            raise psycopg.Rollback()

        # Seen from another session: nothing changed, lease included.
        assert get_persisted_state(conn_a, job_id) == before

        # Same exception as the lost acknowledgment, opposite outcome.
        raise OperationalError("Simulated failure before commit")

    with patch(
        f"{MODULE}.complete_job", side_effect=roll_back_first_attempt
    ) as complete, patch(
        f"{MODULE}.fail_job", wraps=real_fail_job
    ) as fail, patch(
        f"{MODULE}.get_job_state", wraps=real_get_job_state
    ) as read:
        manager = MagicMock()
        manager.attach_mock(complete, "complete")
        manager.attach_mock(read, "read")

        assert _finalize(database_pools, job_id, failed=False) is True

    # Reconciliation saw RUNNING, and only then was the write retried.
    assert [name for name, _, _ in manager.mock_calls] == [
        "complete",
        "read",
        "complete",
    ]
    fail.assert_not_called()

    assert get_persisted_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        ATTEMPT,
    )


def test_failure_recording_commits_but_acknowledgment_is_lost(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)

    def fail_then_raise(
        conn: Connection[Any], job_id: UUID, worker_id: str, attempt: int
    ) -> bool:
        recorded = real_fail_job(conn, job_id, worker_id, attempt)
        assert recorded is True
        raise OperationalError("Simulated lost acknowledgment")

    with patch(
        f"{MODULE}.fail_job", side_effect=fail_then_raise
    ) as fail, patch(
        f"{MODULE}.complete_job", wraps=real_complete_job
    ) as complete, patch(
        f"{MODULE}.get_job_state", wraps=real_get_job_state
    ) as read:
        assert _finalize(database_pools, job_id, failed=True) is False

    # Reconciliation sees the attempt released: no second write.
    assert fail.call_count == 1
    assert read.call_count == 1
    complete.assert_not_called()

    # Requeued once, attempt unchanged.
    assert get_persisted_state(conn_a, job_id) == (
        "PENDING",
        None,
        None,
        ATTEMPT,
    )


def test_another_worker_claims_before_reconciliation(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)
    reclaimed: list[tuple[Any, ...]] = []

    def fail_while_job_is_reclaimed(
        conn: Connection[Any], job_id: UUID, worker_id: str, attempt: int
    ) -> bool:
        # Worker A's write never reaches PostgreSQL. Meanwhile its
        # lease expires, recovery requeues the job and B claims it.
        expire_lease(conn_a, job_id)
        recover_expired_jobs(conn_a)
        claimed = claim_job(conn_a, OTHER_WORKER_ID)
        assert claimed is not None and claimed["attempt"] == ATTEMPT + 1

        reclaimed.append(get_persisted_state(conn_a, job_id))
        raise OperationalError("Simulated connection failure")

    with patch(
        f"{MODULE}.complete_job", side_effect=fail_while_job_is_reclaimed
    ) as complete, patch(
        f"{MODULE}.fail_job", wraps=real_fail_job
    ) as fail, patch(
        f"{MODULE}.get_job_state", wraps=real_get_job_state
    ) as read:
        assert _finalize(database_pools, job_id, failed=False) is False

    assert complete.call_count == 1
    assert read.call_count == 1
    fail.assert_not_called()

    # Worker B's ownership is untouched, lease timestamp included.
    assert get_persisted_state(conn_a, job_id) == reclaimed[0]
    assert real_get_job_state(conn_a, job_id) == JobState(
        status="RUNNING",
        worker_id=OTHER_WORKER_ID,
        attempt=ATTEMPT + 1,
        lease_is_live=True,
    )


def test_unresolved_reconciliation_leaves_row_unchanged(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = _insert_running(conn_a)
    before = get_persisted_state(conn_a, job_id)

    with patch(
        f"{MODULE}.complete_job",
        side_effect=OperationalError("Simulated connection failure"),
    ) as complete, patch(
        f"{MODULE}.fail_job", wraps=real_fail_job
    ) as fail, patch(
        f"{MODULE}.get_job_state",
        side_effect=OperationalError("Simulated read failure"),
    ) as read:
        assert _finalize(database_pools, job_id, failed=False) is False

    # The read budget was spent on reads; no write was retried.
    assert read.call_count == MAX_ATTEMPTS
    assert complete.call_count == 1
    fail.assert_not_called()

    # Left exactly as it was, for lease expiry and recovery to handle.
    assert get_persisted_state(conn_a, job_id) == before
