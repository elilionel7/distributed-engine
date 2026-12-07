from enum import Enum, auto
from typing import Optional

from engine.persistence.get_job_state import JobState


class ReconciliationOutcome(Enum):
    """
    What the persisted job state says about one finalization attempt.

    A decision about the database row only. RETRY_ELIGIBLE does not
    authorize a retry: the caller must still check local safety and
    its retry budget.
    """

    # Our attempt completed the job.
    COMPLETION_CONFIRMED = auto()

    # Still RUNNING under our attempt with a live lease: the state
    # permits another finalization attempt.
    RETRY_ELIGIBLE = auto()

    # No longer RUNNING, and no later attempt has claimed it. Does not
    # mean fail_job() succeeded: the schema cannot tell a recorded
    # failure from lease-expiry recovery.
    ATTEMPT_RELEASED = auto()

    # Another worker or a later attempt owns or finished the job, or
    # our lease has expired.
    OWNERSHIP_LOST = auto()

    # The job row is missing. Not a read failure: database errors
    # are the caller's to handle.
    UNKNOWN = auto()


def reconcile_finalization(
    job_state: Optional[JobState],
    worker_id: str,
    attempt: int,
    failed: bool,
) -> ReconciliationOutcome:
    """
    Classify the persisted state after an uncertain finalization.

    Pure: no I/O, no waiting, no AttemptState. failed is the outcome
    this attempt tried to record (True for fail_job(), False for
    complete_job()).

    Raises ValueError for a status the schema does not allow.
    """
    if job_state is None:
        return ReconciliationOutcome.UNKNOWN

    if job_state.status == "COMPLETED":
        # complete_job() keeps worker_id, so a match means our own
        # completion committed. Only if we were completing: a failing
        # attempt never calls complete_job(), so a match there cannot
        # be ours and the row is not ours to touch.
        if (
            not failed
            and job_state.worker_id == worker_id
            and job_state.attempt == attempt
        ):
            return ReconciliationOutcome.COMPLETION_CONFIRMED

        return ReconciliationOutcome.OWNERSHIP_LOST

    if job_state.status == "RUNNING":
        if (
            job_state.worker_id == worker_id
            and job_state.attempt == attempt
            and job_state.lease_is_live
        ):
            return ReconciliationOutcome.RETRY_ELIGIBLE

        return ReconciliationOutcome.OWNERSHIP_LOST

    if job_state.status in ("PENDING", "FAILED"):
        # fail_job() and recovery both clear worker_id but keep
        # attempt, and only a new claim increments it. A matching
        # attempt means nobody has claimed the job since ours.
        if job_state.attempt == attempt:
            return ReconciliationOutcome.ATTEMPT_RELEASED

        return ReconciliationOutcome.OWNERSHIP_LOST

    # The schema's CHECK constraint makes this unreachable. Fail loudly
    # rather than guess what an unknown status means.
    raise ValueError(f"Unexpected job status: {job_state.status!r}")