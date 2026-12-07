import logging
import time
from uuid import UUID

from psycopg_pool import ConnectionPool

from engine.config import WorkerConfig
from engine.persistence.errors import is_retryable_database_error
from engine.workers.attempt_state import AttemptState
from engine.workers.renew_lease import renew_lease

logger = logging.getLogger(__name__)


def heartbeat_loop(
    heartbeat_pool: ConnectionPool,
    job_id: UUID,
    worker_id: str,
    attempt: int,
    state: AttemptState,
    config: WorkerConfig,
) -> None:
    """
    Renew the job's lease every heartbeat_interval until stopped
    or until ownership is lost.

    Runs in its own thread for one attempt. Uses only the heartbeat
    pool, so renewals do not compete with general pool queries.

    Exits when:
      - state.stop() is called (normal termination),
      - the attempt is cancelled (by the watchdog, the executor,
        or this loop when PostgreSQL rejects a renewal),
      - the local safety deadline passes before a renewal is
        confirmed (cancelled by AttemptState).
    """
    # Waiting is interruptible on stop or cancellation.
    # In-flight database operations remain subject to
    # database and connection timeouts.
    while state.wait_until_renewal(config.heartbeat_interval):
        if not _renew(heartbeat_pool, job_id, worker_id, attempt, state, config):
            break

    # Cancelled by the deadline, the watchdog, the executor, a
    # rejected renewal or a non-retryable error: the specific cause
    # is logged where it happened. Cancelled means ownership can no
    # longer be assumed, not that PostgreSQL confirmed its loss.
    if state.ownership_lost.is_set():
        logger.warning("Heartbeat stopping for job %s: attempt cancelled", job_id)


def _renew(
    heartbeat_pool: ConnectionPool,
    job_id: UUID,
    worker_id: str,
    attempt: int,
    state: AttemptState,
    config: WorkerConfig,
) -> bool:
    """
    Renew the lease once, retrying uncertain failures while safe.

    Called only after wait_until_renewal() returned True, so the
    attempt was safe when the first try began.

    Returns True if the heartbeat should keep running, False if it
    should exit (stopped, cancelled, or ownership lost).
    """
    while True:
        # Read before acquiring a connection, so the deadline is
        # anchored no later than the database transaction start.
        renewal_started_at = time.monotonic()

        try:
            with heartbeat_pool.connection() as conn:
                # Acquiring a connection can block for up to
                # acquire_timeout; the attempt may have been cancelled
                # meanwhile. Returning here still gives the connection
                # back to the pool. This narrows, but does not close,
                # the gap between checking safety and running the SQL.
                if not state.is_safe():
                    return False

                renewed = renew_lease(
                    conn,
                    job_id,
                    worker_id,
                    attempt,
                    # Must match the lease the safety window is
                    # computed from, not renew_lease's default.
                    lease_seconds=config.lease_seconds,
                )
        except Exception as exc:
            if not is_retryable_database_error(exc):
                # Retrying cannot fix this. Cancel rather than let the
                # thread die silently while the executor keeps running.
                logger.exception(
                    "Heartbeat renewal failed permanently for job %s",
                    job_id,
                )
                state.cancel()
                return False

            # Outcome uncertain: the lease may or may not have been
            # renewed. Retry; the safety deadline decides when to give
            # up, not a retry count.
            logger.warning(
                "Heartbeat renewal failed for job %s; retrying",
                job_id,
                exc_info=True,
            )

            # Wakes on stop() or cancel(), and returns False once the
            # safety deadline is reached (cancelling the attempt).
            if not state.wait_until_renewal(config.heartbeat_retry_delay):
                return False

            continue

        if not renewed:
            # Definitive: PostgreSQL says we no longer own the lease.
            # Retrying cannot change that.
            logger.warning("Lease no longer owned for job %s", job_id)
            state.cancel()
            return False

        # False if stopped, cancelled, or confirmed too late.
        return state.confirm_renewal(renewal_started_at)
