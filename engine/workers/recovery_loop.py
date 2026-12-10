import logging
import threading

from engine.config import WorkerConfig
from engine.persistence.errors import is_retryable_database_error
from engine.persistence.pools import DatabasePools
from engine.workers.recover_expired_job import recover_expired_jobs

logger = logging.getLogger(__name__)


def recovery_loop(
    pools: DatabasePools,
    stop_event: threading.Event,
    config: WorkerConfig,
) -> None:
    """
    Periodically return expired RUNNING jobs to PENDING or FAILED.

    Runs one pass immediately, then waits recovery_interval seconds
    between passes until stop_event is set. Retryable database errors
    skip to the next interval. A non-retryable error sets stop_event
    so the worker stops claiming jobs, then returns.

    Shutdown and pool closure belong to the worker runtime, not here.
    """
    while not stop_event.is_set():
        try:
            with pools.general.connection() as conn:
                # Shutdown may have been requested while waiting for
                # a connection. Returning releases it to the pool.
                if stop_event.is_set():
                    return

                counts = recover_expired_jobs(conn)

            # The connection has already been released. Processing
            # stays inside the try so unexpected result errors follow
            # the same shutdown policy as database errors.
            # Most passes find nothing; log only actual state changes.
            if counts["retried"] or counts["failed"]:
                logger.info(
                    "Recovered expired jobs: %d retried, %d failed",
                    counts["retried"],
                    counts["failed"],
                )
        except Exception as exc:
            if not is_retryable_database_error(exc):
                # This error is outside our retry policy.
                # Request worker shutdown rather than silently
                # losing the recovery service.
                logger.exception(
                    "Non-retryable recovery error; requesting worker shutdown"
                )
                stop_event.set()
                return

            logger.warning(
                "Recovery pass failed; retrying in %s seconds",
                config.recovery_interval,
                exc_info=True,
            )

        # The connection is already released. Returns early on
        # stop_event.set(); the loop condition then exits.
        stop_event.wait(config.recovery_interval)
