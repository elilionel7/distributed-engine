"""
Unit tests for reconcile_finalization().

A pure function, so no mocks, database, threads or pools. The caller
is always worker A, attempt 1.
"""

from typing import Optional

import pytest

from engine.persistence.get_job_state import JobState
from engine.workers.reconcile_finalization import (
    ReconciliationOutcome,
    reconcile_finalization,
)

WORKER_ID = "worker-A"
OTHER_WORKER_ID = "worker-B"
ATTEMPT = 1
LATER_ATTEMPT = 2

CONFIRMED = ReconciliationOutcome.COMPLETION_CONFIRMED
RETRY = ReconciliationOutcome.RETRY_ELIGIBLE
RELEASED = ReconciliationOutcome.ATTEMPT_RELEASED
LOST = ReconciliationOutcome.OWNERSHIP_LOST


def _reconcile(
    job_state: Optional[JobState],
    failed: bool = False,
) -> ReconciliationOutcome:
    """Reconcile as worker A, attempt 1."""
    return reconcile_finalization(job_state, WORKER_ID, ATTEMPT, failed)


@pytest.mark.parametrize(
    "worker_id, attempt, failed, expected",
    [
        pytest.param(WORKER_ID, ATTEMPT, False, CONFIRMED, id="ours"),
        pytest.param(OTHER_WORKER_ID, ATTEMPT, False, LOST, id="other-worker"),
        pytest.param(WORKER_ID, LATER_ATTEMPT, False, LOST, id="other-attempt"),
        pytest.param(
            OTHER_WORKER_ID,
            LATER_ATTEMPT,
            False,
            LOST,
            id="other-worker-and-attempt",
        ),
        # Unreachable in normal flow: a failing attempt never calls
        # complete_job(), so it must not be credited with completion.
        pytest.param(WORKER_ID, ATTEMPT, True, LOST, id="ours-but-failed"),
    ],
)
def test_reconcile_completed_job(
    worker_id: str,
    attempt: int,
    failed: bool,
    expected: ReconciliationOutcome,
) -> None:
    # complete_job() clears the lease, so a completed job never has a
    # live one: confirmation must not depend on it.
    job_state = JobState(
        status="COMPLETED",
        worker_id=worker_id,
        attempt=attempt,
        lease_is_live=False,
    )

    assert _reconcile(job_state, failed) is expected


@pytest.mark.parametrize(
    "worker_id, attempt, lease_is_live, failed, expected",
    [
        pytest.param(WORKER_ID, ATTEMPT, True, False, RETRY, id="ours-completing"),
        pytest.param(WORKER_ID, ATTEMPT, True, True, RETRY, id="ours-failing"),
        pytest.param(WORKER_ID, ATTEMPT, False, False, LOST, id="expired-lease"),
        pytest.param(
            OTHER_WORKER_ID, ATTEMPT, True, False, LOST, id="other-worker"
        ),
        pytest.param(
            WORKER_ID, LATER_ATTEMPT, True, False, LOST, id="other-attempt"
        ),
    ],
)
def test_reconcile_running_job(
    worker_id: str,
    attempt: int,
    lease_is_live: bool,
    failed: bool,
    expected: ReconciliationOutcome,
) -> None:
    job_state = JobState(
        status="RUNNING",
        worker_id=worker_id,
        attempt=attempt,
        lease_is_live=lease_is_live,
    )

    assert _reconcile(job_state, failed) is expected


@pytest.mark.parametrize(
    "status, attempt, failed, expected",
    [
        pytest.param("PENDING", ATTEMPT, False, RELEASED, id="pending-completing"),
        pytest.param("PENDING", ATTEMPT, True, RELEASED, id="pending-failing"),
        pytest.param("FAILED", ATTEMPT, False, RELEASED, id="failed-completing"),
        pytest.param("FAILED", ATTEMPT, True, RELEASED, id="failed-failing"),
        pytest.param("PENDING", LATER_ATTEMPT, False, LOST, id="pending-later"),
        pytest.param("FAILED", LATER_ATTEMPT, False, LOST, id="failed-later"),
    ],
)
def test_reconcile_released_attempt(
    status: str,
    attempt: int,
    failed: bool,
    expected: ReconciliationOutcome,
) -> None:
    # fail_job() and recovery both clear the owner and the lease.
    job_state = JobState(
        status=status,
        worker_id=None,
        attempt=attempt,
        lease_is_live=False,
    )

    assert _reconcile(job_state, failed) is expected


def test_reconcile_missing_job() -> None:
    assert _reconcile(None) is ReconciliationOutcome.UNKNOWN


def test_reconcile_unexpected_status() -> None:
    job_state = JobState(
        status="CANCELLED",
        worker_id=WORKER_ID,
        attempt=ATTEMPT,
        lease_is_live=False,
    )

    with pytest.raises(ValueError, match="'CANCELLED'"):
        _reconcile(job_state)