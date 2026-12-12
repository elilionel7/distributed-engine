import uuid
from datetime import datetime, timedelta
from typing import Any, Optional

import pytest
from psycopg import Connection
from psycopg.pq import TransactionStatus

from engine.workers.claim_job import claim_job


def insert_pending_job(conn, created_at=None):
    """Insert a PENDING job. created_at defaults to NOW()."""
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO jobs (idempotency_key, payload, created_at)
            VALUES (%s, '{}', COALESCE(%s, NOW()))
            RETURNING id
            """,
            (str(uuid.uuid4()), created_at),
        )
        return cur.fetchone()[0]


def get_job_state(conn, job_id):
    """Return (status, worker_id, attempt) for one job."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT status, worker_id, attempt FROM jobs WHERE id = %s",
            (job_id,),
        )
        return cur.fetchone()


def test_only_one_worker_claims_a_single_job(clean_jobs, conn_a, conn_b):
    job_id = insert_pending_job(conn_a)

    # Hold A's transaction open so its row lock is still held
    # while B tries to claim.
    with conn_a.transaction():
        job_a = claim_job(conn_a, "worker-A")
        job_b = claim_job(conn_b, "worker-B")

        assert job_a is not None
        assert job_a["id"] == job_id
        assert job_b is None

    # A's transaction has committed; the job belongs to A.
    assert get_job_state(conn_b, job_id) == ("RUNNING", "worker-A", 1)


def test_workers_claim_different_jobs(clean_jobs, conn_a, conn_b):
    job_1 = insert_pending_job(conn_a)
    job_2 = insert_pending_job(conn_a)

    with conn_a.transaction():
        claimed_a = claim_job(conn_a, "worker-A")

        # Worker A's transaction is still open.
        # Worker B should skip the locked job.
        claimed_b = claim_job(conn_b, "worker-B")

        assert claimed_a is not None
        # B got a job while A still held its lock: it skipped
        # the locked row instead of waiting for it.
        assert claimed_b is not None

        # Together the workers claimed exactly the two jobs,
        # with no job claimed twice.
        assert {claimed_a["id"], claimed_b["id"]} == {job_1, job_2}

    # Both claims are committed, each owned by the worker that claimed it.
    assert get_job_state(conn_b, claimed_a["id"]) == ("RUNNING", "worker-A", 1)
    assert get_job_state(conn_b, claimed_b["id"]) == ("RUNNING", "worker-B", 1)


def test_claim_job_takes_oldest_pending_job_first(clean_jobs, conn_a):
    # Insert the NEWER job first, so the test can't pass just
    # because of insertion order.
    newer_job = insert_pending_job(conn_a, created_at="2026-01-01 12:00:00+00")
    older_job = insert_pending_job(conn_a, created_at="2026-01-01 11:00:00+00")

    first = claim_job(conn_a, "worker-A")
    second = claim_job(conn_a, "worker-A")

    assert first["id"] == older_job
    assert second["id"] == newer_job


def _database_now(conn: Connection[Any]) -> datetime:
    """PostgreSQL's real current time, not the transaction start."""
    with conn.cursor() as cur:
        cur.execute("SELECT clock_timestamp()")
        return cur.fetchone()[0]


def _persisted_lease(conn: Connection[Any], job_id: uuid.UUID) -> datetime:
    with conn.cursor() as cur:
        cur.execute(
            "SELECT lease_expires_at FROM jobs WHERE id = %s",
            (job_id,),
        )
        return cur.fetchone()[0]


@pytest.mark.parametrize(
    ("lease_seconds", "expected_seconds"),
    [(None, 30.0), (45.0, 45.0), (12.5, 12.5)],
    ids=["default-30s", "configured-45s", "fractional-12.5s"],
)
def test_claim_assigns_requested_lease_duration(
    clean_jobs: None,
    conn_a: Connection[Any],
    conn_b: Connection[Any],
    lease_seconds: Optional[float],
    expected_seconds: float,
) -> None:
    job_id = insert_pending_job(conn_a)
    lease = timedelta(seconds=expected_seconds)

    # Autocommit with no open transaction: the claim runs in a fresh
    # transaction, so its NOW() falls between the two timestamps.
    # Idle alone is not enough: without autocommit, _database_now()
    # would open a transaction that the claim then runs inside.
    assert conn_a.autocommit is True
    assert conn_a.info.transaction_status == TransactionStatus.IDLE

    # Both bounds come from PostgreSQL's clock, never Python's.
    before = _database_now(conn_a)
    if lease_seconds is None:
        # Omit the argument, so the default itself is under test.
        job = claim_job(conn_a, "worker-A")
    else:
        job = claim_job(conn_a, "worker-A", lease_seconds=lease_seconds)
    after = _database_now(conn_a)

    assert job is not None
    assert job["id"] == job_id
    assert before + lease <= job["lease_expires_at"] <= after + lease
    # What the worker was told is what other sessions will see:
    # checked from an independent session, so it is committed.
    assert _persisted_lease(conn_b, job_id) == job["lease_expires_at"]
    assert get_job_state(conn_b, job_id) == ("RUNNING", "worker-A", 1)
