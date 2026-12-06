import logging
import time
from uuid import UUID

import psycopg
from psycopg import errors
from psycopg_pool import ConnectionPool, PoolClosed, PoolTimeout

from engine.config import WorkerConfig
from engine.workers.attempt_state import AttemptState
from engine.workers.renew_lease import renew_lease

logger = logging.getLogger(__name__)

# Retry failures classified as potentially transient.
# Unknown failures are conservatively treated as non-retryable.
RETRYABLE_HEARTBEAT_ERRORS = (
    PoolTimeout,  # no free connection within acquire_timeout
    errors.LockNotAvailable,  # lock_timeout on the job row
    errors.QueryCanceled,  # statement_timeout
    errors.SerializationFailure,
    errors.DeadlockDetected,
)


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
            if not _is_retryable_error(exc):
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


def _is_retryable_error(exc: Exception) -> bool:
    """
    Return True if retrying the same renewal could plausibly succeed.

    An explicit allowlist: unknown errors are treated as permanent.
    """
    # PoolClosed is an OperationalError with no SQLSTATE, so it must
    # be excluded before the client-side rule below. A closed pool
    # will not reopen by itself.
    if isinstance(exc, PoolClosed):
        return False

    if isinstance(exc, RETRYABLE_HEARTBEAT_ERRORS):
        return True

    if not isinstance(exc, psycopg.OperationalError):
        return False

    # No SQLSTATE: raised client-side, e.g. the server closed the
    # connection or the network dropped. The pool replaces the
    # broken connection, so a retry gets a fresh one.
    if exc.sqlstate is None:
        return True

    # SQLSTATE class 08, connection exceptions. Checked by prefix
    # because psycopg's 08xxx classes (ConnectionFailure, etc.) are
    # not subclasses of errors.ConnectionException.
    return exc.sqlstate.startswith("08")
