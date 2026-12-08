import logging
import threading
import time
from typing import Any
from uuid import UUID

from engine.config import WorkerConfig
from engine.persistence.pools import DatabasePools
from engine.workers.attempt_state import AttemptState
from engine.workers.execute_job import OwnershipLost, execute_job
from engine.workers.finalize_job import finalize_job
from engine.workers.heartbeat_loop import heartbeat_loop

logger = logging.getLogger(__name__)


class WorkerLifecycleError(RuntimeError):
    """
    The worker cannot safely continue processing jobs.

    Worker-scoped, unlike OwnershipLost, which only ends one attempt.
    The runtime must stop claiming jobs and initiate process
    shutdown. This exception does not determine the persisted
    outcome of the current job: PostgreSQL is the source of truth.
    """


def process_job(
    pools: DatabasePools,
    worker_id: str,
    job: dict[str, Any],
    claim_started_at: float,
    config: WorkerConfig,
) -> bool:
    """
    Run one claimed attempt of a job and record its outcome.

    claim_started_at is the monotonic time the claim request began,
    taken by the caller before claiming, so the safety deadline
    accounts for time already spent claiming.

    The watchdog and heartbeat run for the whole attempt, including
    finalization, and are stopped and joined before returning.

    Returns True only if PostgreSQL confirmed completion.
    Raises WorkerLifecycleError if a background thread cannot be
    started or does not exit within thread_cleanup_timeout.
    """
    state = AttemptState(claim_started_at, config)

    if not state.is_safe():
        logger.warning(
            "Safety window expired before job %s started",
            job["id"],
        )
        return False

    started_threads: list[threading.Thread] = []
    completed = False

    try:
        _start_background_threads(
            started_threads, pools, worker_id, job, state, config
        )
        completed = _execute_and_finalize(
            pools, worker_id, job, state, config
        )
    finally:
        # Runs on every path: normal return, startup failure, a
        # finalization error, or Ctrl+C. stop() wakes both threads.
        state.stop()
        still_alive = _join_threads(
            started_threads, config.thread_cleanup_timeout
        )

        if still_alive:
            names = ", ".join(thread.name for thread in still_alive)
            logger.error(
                "Background threads did not exit for job %s: %s "
                "(completion_confirmed: %s)",
                job["id"],
                names,
                completed,
            )
            # Raised from finally on purpose: a thread we cannot stop
            # outranks whatever else happened in this attempt.
            raise WorkerLifecycleError(
                f"Background threads did not exit for job {job['id']}: {names}"
            )

    return completed


def _start_background_threads(
    started_threads: list[threading.Thread],
    pools: DatabasePools,
    worker_id: str,
    job: dict[str, Any],
    state: AttemptState,
    config: WorkerConfig,
) -> None:
    """
    Start the watchdog, then the heartbeat, appending each to
    started_threads only once it has actually started.

    The caller joins started_threads, so a partial startup is
    cleaned up: join() on a never-started thread would raise.
    """
    job_id: UUID = job["id"]
    attempt: int = job["attempt"]

    # Construction and startup share one handler, so any failure
    # before execution begins is a lifecycle error, with the
    # original exception chained.
    #
    # Known gap: an asynchronous interruption (e.g. Ctrl+C) between
    # thread.start() and started_threads.append(thread) would leave
    # a started thread untracked. Its daemon flag still lets the
    # process exit; shutdown escalation is a later milestone.
    try:
        # daemon=True: if a thread is stuck and the worker escalates
        # to process exit, a non-daemon thread would block exit.
        threads = [
            # Watchdog first: no I/O, so it enforces the safety
            # deadline even if the heartbeat is blocked in a database
            # call.
            threading.Thread(
                target=state.wait_for_deadline,
                name=f"watchdog-{job_id}-{attempt}",
                daemon=True,
            ),
            threading.Thread(
                target=heartbeat_loop,
                args=(pools.heartbeat, job_id, worker_id, attempt, state, config),
                name=f"heartbeat-{job_id}-{attempt}",
                daemon=True,
            ),
        ]

        for thread in threads:
            thread.start()
            started_threads.append(thread)

    except Exception as exc:
        # Execution must not begin without both threads.
        raise WorkerLifecycleError(
            f"Could not start background threads for job {job_id}"
        ) from exc


def _execute_and_finalize(
    pools: DatabasePools,
    worker_id: str,
    job: dict[str, Any],
    state: AttemptState,
    config: WorkerConfig,
) -> bool:
    """Execute the job, then hand its outcome to finalize_job()."""
    if not state.is_safe():
        _log_abandoned(job)
        return False

    failed = False

    # Only execute_job() is inside this try: startup and
    # finalization errors must not be mistaken for job failures.
    try:
        execute_job(job, state.ownership_lost)
    except OwnershipLost:
        # cancel(), not just setting the event: it also wakes the
        # heartbeat and watchdog.
        state.cancel()
    except Exception:
        logger.exception("Execution failed for job %s", job["id"])
        failed = True

    # The heartbeat and watchdog are still running: finalization
    # retries depend on the lease being renewed and on cancellation
    # still being detected.
    return finalize_job(
        pools,
        job["id"],
        worker_id,
        job["attempt"],
        state,
        config,
        failed,
    )


def _join_threads(
    threads: list[threading.Thread],
    timeout: float,
) -> list[threading.Thread]:
    """
    Join threads against one shared deadline; return those still alive.

    Shared, so total joining time is bounded by timeout, not
    timeout per thread.
    """
    deadline = time.monotonic() + timeout

    for thread in threads:
        remaining = max(0.0, deadline - time.monotonic())
        thread.join(timeout=remaining)

    return [thread for thread in threads if thread.is_alive()]


def _log_abandoned(job: dict[str, Any]) -> None:
    # Ownership can no longer be assumed: do not touch the job row.
    logger.warning("Lease lost or uncertain for job %s", job["id"])