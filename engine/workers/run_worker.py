import logging
import random
import threading
import time
from queue import Empty, Queue
from typing import Any, Dict, Optional

from engine.config import WorkerConfig
from engine.persistence.errors import is_retryable_database_error
from engine.persistence.pools import DatabasePools
from engine.workers.claim_job import claim_job
from engine.workers.process_job import WorkerLifecycleError, process_job
from engine.workers.recovery_loop import recovery_loop

logger = logging.getLogger(__name__)


def run_worker(
    pools: DatabasePools,
    worker_id: str,
    config: WorkerConfig,
    stop_event: threading.Event,
) -> None:
    """
    Run the worker until shutdown is requested or something fails.

    Starts the recovery service in a background thread and claims
    and processes jobs on the calling thread. Setting stop_event
    stops claiming new jobs; an attempt already running finishes.

    Returns normally only after a graceful shutdown. Otherwise raises:
    - the claim loop's own exception, unchanged;
    - else, the exception that stopped the recovery service;
    - WorkerLifecycleError if the recovery thread cannot be started,
      or does not exit within thread_cleanup_timeout. This takes
      precedence over other failures. An active main-thread
      exception is retained as its exception context.

    The caller owns the pools (open and close) and signal handling.
    """
    if stop_event.is_set():
        return

    fatal_errors: Queue[BaseException] = Queue()
    recovery_thread = threading.Thread(
        target=_run_recovery,
        args=(pools, stop_event, config, fatal_errors),
        name=f"recovery-{worker_id}",
        daemon=True,
    )
    # Outside the try/finally below: a thread that never started
    # has nothing to join.
    try:
        recovery_thread.start()
    except Exception as exc:
        stop_event.set()
        raise WorkerLifecycleError(
            f"Could not start recovery thread for worker {worker_id}"
        ) from exc

    try:
        _claim_loop(pools, worker_id, config, stop_event)
    finally:
        # Runs on every path, including KeyboardInterrupt: stop the
        # recovery service before the caller closes the pools.
        stop_event.set()
        recovery_thread.join(config.thread_cleanup_timeout)

        if recovery_thread.is_alive():
            raise WorkerLifecycleError(
                f"Recovery thread {recovery_thread.name} did not exit "
                f"within {config.thread_cleanup_timeout} seconds"
            )

    # Reached only if the claim loop returned normally: either a
    # graceful shutdown, or the recovery service failed and set
    # stop_event. Joined above, so any failure is already queued.
    try:
        error = fatal_errors.get_nowait()
    except Empty:
        return

    raise error


def _claim_loop(
    pools: DatabasePools,
    worker_id: str,
    config: WorkerConfig,
    stop_event: threading.Event,
) -> None:
    """
    Claim and process jobs one at a time until stop_event is set.

    Empty polls and retryable claim errors back off exponentially
    with equal jitter, from poll_initial_delay up to poll_max_delay.
    A successful claim resets the backoff, and the next claim is
    attempted immediately after processing.

    A retryable error while releasing the connection after a
    confirmed claim does not abandon the job: it is processed.
    A non-retryable claim error sets stop_event and propagates.
    Errors from process_job() propagate unchanged: they are worker
    failures, never retryable claim failures.
    """
    delay = config.poll_initial_delay

    while not stop_event.is_set():
        # Set only once claim_job() returns, so the except below can
        # tell a failed claim from a confirmed one.
        job: Optional[Dict[str, Any]] = None

        # The except covers only acquiring and claiming. process_job()
        # runs outside it, so a WorkerLifecycleError can never be
        # mistaken for a temporary claim failure.
        try:
            with pools.general.connection() as conn:
                # Shutdown may have been requested while waiting for
                # a connection. Returning releases it to the pool.
                if stop_event.is_set():
                    return

                # Taken before the claim, so the local safety window
                # starts no later than the lease PostgreSQL grants.
                claim_started_at = time.monotonic()
                job = claim_job(
                    conn, worker_id, lease_seconds=config.lease_seconds
                )
        except Exception as exc:
            if not is_retryable_database_error(exc):
                logger.exception(
                    "Non-retryable claim error; requesting worker shutdown"
                )
                stop_event.set()
                raise

            if job is None:
                logger.warning(
                    "Claim failed; retrying with backoff", exc_info=True
                )
                delay = _wait_with_backoff(stop_event, delay, config)
                continue

            # The claim committed and we know which job we own; only
            # releasing the connection failed. Process it rather than
            # abandon it: AttemptState decides whether it is still
            # safe to execute.
            logger.warning(
                "Connection cleanup failed after claiming job %s; "
                "processing it",
                job["id"],
                exc_info=True,
            )

        if job is None:
            delay = _wait_with_backoff(stop_event, delay, config)
            continue

        # Work is available: stay work-conserving. The connection is
        # already released; process_job() acquires its own.
        delay = config.poll_initial_delay
        process_job(pools, worker_id, job, claim_started_at, config)


def _wait_with_backoff(
    stop_event: threading.Event,
    delay: float,
    config: WorkerConfig,
) -> float:
    """
    Wait with equal jitter, then return the next base delay.

    The wait is uniform(delay / 2, delay): a guaranteed minimum
    keeps polling pressure down during outages, while the random
    part spreads workers apart. Returns early on stop_event.set().
    """
    stop_event.wait(random.uniform(delay / 2, delay))
    return min(delay * 2, config.poll_max_delay)


def _run_recovery(
    pools: DatabasePools,
    stop_event: threading.Event,
    config: WorkerConfig,
    fatal_errors: Queue[BaseException],
) -> None:
    """
    Run recovery_loop(), handing any escaping exception to run_worker().

    Exceptions do not cross thread boundaries on their own, so the
    original is queued for the main thread to raise.
    """
    try:
        recovery_loop(pools, stop_event, config)
    except BaseException as exc:
        # Publish before signalling, so anything that sees this
        # thread's stop_event.set() can already find the reason.
        # Both come before logging: shutdown notification must not
        # depend on logging, which can block on a stream or lock.
        fatal_errors.put(exc)
        stop_event.set()
        logger.exception(
            "Recovery service failed; requesting worker shutdown"
        )
