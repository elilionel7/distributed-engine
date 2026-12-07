import logging
import time
from enum import Enum, auto
from typing import Any, Optional
from uuid import UUID

from psycopg import Connection

from engine.config import WorkerConfig
from engine.persistence.errors import is_retryable_database_error
from engine.persistence.get_job_state import JobState, get_job_state
from engine.persistence.pools import DatabasePools
from engine.workers.attempt_state import AttemptState
from engine.workers.complete_job import complete_job
from engine.workers.fail_job import fail_job
from engine.workers.reconcile_finalization import (
    ReconciliationOutcome,
    reconcile_finalization,
)

logger = logging.getLogger(__name__)


class FinalizationPhase(Enum):
    """The database operation the coordinator may perform next."""

    # Record the outcome with complete_job() or fail_job().
    WRITE = auto()

    # Read the persisted state to learn what an uncertain write did.
    RECONCILE = auto()


def finalize_job(
    pools: DatabasePools,
    job_id: UUID,
    worker_id: str,
    attempt: int,
    state: AttemptState,
    config: WorkerConfig,
    failed: bool,
) -> bool:
    """
    Record this attempt's outcome, retrying and reconciling uncertain
    results within one shared time budget.

    failed selects fail_job() over complete_job(), and never changes.

    Returns True only if PostgreSQL confirmed our completion, directly
    or through reconciliation. False means completion was not
    confirmed for this attempt, not that the job failed.

    Writes require local safety. Reconciliation reads do not, so a
    completion that committed before cancellation is still confirmed.

    Non-retryable errors propagate. The deadline limits starting new
    operations; it cannot interrupt one already blocked.
    """
    # Computed once: renewals and phase changes never extend it.
    deadline = time.monotonic() + config.finalization_timeout
    max_attempts = config.finalization_max_retries + 1

    phase = FinalizationPhase.WRITE
    write_attempts = 0
    read_attempts = 0

    while True:
        if phase is FinalizationPhase.WRITE:
            if not _write_permitted(
                job_id, state, write_attempts, max_attempts, deadline
            ):
                return False

            write_attempts += 1

            # Set only once _record_outcome() returns: from then on the
            # outcome is known, even if connection cleanup fails.
            recorded = False

            try:
                with pools.general.connection() as conn:
                    # Acquiring can block up to acquire_timeout.
                    if not state.is_safe() or time.monotonic() >= deadline:
                        logger.warning(
                            "Finalization write for job %s skipped: "
                            "unsafe or out of time after acquiring "
                            "a connection",
                            job_id,
                        )
                        return False

                    recorded = _record_outcome(
                        conn, job_id, worker_id, attempt, failed
                    )
            except Exception as exc:
                if not is_retryable_database_error(exc):
                    raise

                if recorded:
                    # complete_job() and fail_job() return True only
                    # after their transaction committed. A cleanup
                    # failure afterwards cannot undo that.
                    logger.warning(
                        "Connection cleanup failed after confirmed "
                        "finalization of job %s",
                        job_id,
                        exc_info=True,
                    )
                    return not failed

                # The write may or may not have committed.
                logger.warning(
                    "Finalization write failed for job %s; reconciling",
                    job_id,
                    exc_info=True,
                )
            else:
                if recorded:
                    return not failed

                # Rejected, but an earlier uncertain write of ours may
                # be the reason. Only the persisted state can tell.
                logger.warning(
                    "Finalization write rejected for job %s; reconciling",
                    job_id,
                )

            phase = FinalizationPhase.RECONCILE
            read_attempts = 0
            continue

        # RECONCILE. No safety check: reading cannot harm the job, and
        # an earlier completion must be confirmable after cancellation.
        # Not limited by write_attempts: the last allowed write may be
        # the one that committed.
        if read_attempts >= max_attempts or time.monotonic() >= deadline:
            logger.warning(
                "Finalization of job %s unresolved: reconciliation "
                "budget exhausted after %d write(s) and %d read(s)",
                job_id,
                write_attempts,
                read_attempts,
            )
            return False

        read_attempts += 1

        # A separate flag, because None is itself a valid read result
        # (the row is missing).
        job_state: Optional[JobState] = None
        read_succeeded = False

        try:
            # A new borrow, so the read gets a fresh snapshot.
            with pools.general.connection() as conn:
                # Acquiring can block up to acquire_timeout. Only the
                # deadline is rechecked, not safety: reading after
                # cancellation is allowed.
                if time.monotonic() >= deadline:
                    logger.warning(
                        "Reconciliation read for job %s skipped: "
                        "deadline expired after acquiring a connection",
                        job_id,
                    )
                    return False

                job_state = get_job_state(conn, job_id)
                read_succeeded = True
        except Exception as exc:
            if not is_retryable_database_error(exc):
                raise

            if not read_succeeded:
                logger.warning(
                    "Reconciliation read failed for job %s",
                    job_id,
                    exc_info=True,
                )

                # Last permitted read: go straight to the exhaustion
                # handler above instead of waiting for nothing.
                if read_attempts >= max_attempts:
                    continue

                # Plain sleep, not wait_until_renewal(): a cancelled
                # attempt may still read. Not interruptible by shutdown.
                delay = _capped_delay(
                    config.finalization_retry_delay, deadline
                )
                if delay > 0:
                    time.sleep(delay)

                continue

            # The snapshot was read before cleanup failed: keep it.
            logger.warning(
                "Connection cleanup failed after reconciliation read "
                "for job %s",
                job_id,
                exc_info=True,
            )

        outcome = reconcile_finalization(job_state, worker_id, attempt, failed)

        if outcome is ReconciliationOutcome.COMPLETION_CONFIRMED:
            logger.info(
                "Completion of job %s confirmed by reconciliation", job_id
            )
            return True

        if outcome is ReconciliationOutcome.RETRY_ELIGIBLE:
            # Checked before waiting, so we never wait for a write
            # that would not be allowed anyway.
            if not _write_permitted(
                job_id, state, write_attempts, max_attempts, deadline
            ):
                return False

            # Interruptible, and returns False once the attempt is
            # cancelled, stopped or past its safety deadline.
            delay = _capped_delay(config.finalization_retry_delay, deadline)
            if not state.wait_until_renewal(delay):
                logger.warning(
                    "Finalization of job %s abandoned: attempt became "
                    "unsafe while waiting to retry",
                    job_id,
                )
                return False

            phase = FinalizationPhase.WRITE
            continue

        if outcome is ReconciliationOutcome.UNKNOWN:
            # A missing row does not authorize another write.
            # Treat it as unresolved rather than retrying.
            logger.error("Job %s not found during reconciliation", job_id)
            return False

        # ATTEMPT_RELEASED or OWNERSHIP_LOST: nothing more for us to do.
        logger.warning(
            "Finalization of job %s ended: %s",
            job_id,
            outcome.name,
        )
        return False


def _write_permitted(
    job_id: UUID,
    state: AttemptState,
    write_attempts: int,
    max_attempts: int,
    deadline: float,
) -> bool:
    """Return True if another finalization write may start."""
    if not state.is_safe():
        logger.warning(
            "Finalization write for job %s not attempted: attempt unsafe",
            job_id,
        )
        return False

    if write_attempts >= max_attempts or time.monotonic() >= deadline:
        logger.warning(
            "Finalization of job %s unresolved: write budget exhausted "
            "after %d write(s)",
            job_id,
            write_attempts,
        )
        return False

    return True


def _record_outcome(
    conn: Connection[Any],
    job_id: UUID,
    worker_id: str,
    attempt: int,
    failed: bool,
) -> bool:
    """Run the conditional update for this attempt's outcome."""
    if failed:
        return fail_job(conn, job_id, worker_id, attempt)

    return complete_job(conn, job_id, worker_id, attempt)


def _capped_delay(delay: float, deadline: float) -> float:
    """Cap the requested delay at the remaining deadline budget."""
    return max(0.0, min(delay, deadline - time.monotonic()))
