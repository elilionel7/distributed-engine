"""
Process entry point: python -m engine.workers

Owns everything run_worker() deliberately does not: configuration,
worker identity, signal handling, pool lifetime and the exit status.

Requires DATABASE_URL. POSIX only: shutdown signals are received
with signal.sigwait(), which Windows does not provide.

The hard shutdown deadline is enforced by the process supervisor,
not here: after SIGTERM, the active attempt finishes, and if the
supervisor kills the process first, lease expiry and recovery
handle the abandoned job.
"""

import logging
import os
import signal
import socket
import sys
import threading
import uuid

from engine.config import DatabaseConfig, WorkerConfig
from engine.persistence.pools import DatabasePools
from engine.workers.run_worker import run_worker

logger = logging.getLogger("engine.workers")

SHUTDOWN_SIGNALS = frozenset({signal.SIGINT, signal.SIGTERM})


def generate_worker_id() -> str:
    """
    Return a worker id distinct across hosts and restarts.

    The hostname tells operators where a worker runs. The random
    UUID makes a collision between two processes, on one host or
    across restarts, negligibly unlikely. Protection against stale
    workers comes from attempt fencing, not from the id.
    """
    return f"{socket.gethostname()}-{uuid.uuid4()}"


def install_signal_handlers(stop_event: threading.Event) -> threading.Thread:
    """
    Route SIGINT and SIGTERM to a dedicated thread that sets stop_event.

    Call on the main thread before any other thread exists, pool
    threads included. The signals are blocked here, and new threads
    inherit the mask, so no thread is ever interrupted by them: the
    signal thread receives them synchronously through sigwait().
    There is no Python signal handler, so nothing can run on the
    main thread while it holds stop_event's internal lock.

    Lifetime: the thread exits after the first shutdown signal.
    Signals arriving later stay blocked and pending; a hard deadline
    is the supervisor's job. If no signal arrives, the thread stays
    in sigwait() until the process exits. It is a daemon and holds
    no resources, so it needs no join or cleanup.

    Known limitation: if sigwait() itself raises, the thread dies
    without setting stop_event, and SIGINT/SIGTERM stay blocked, so
    the worker no longer responds to shutdown signals. Only the
    supervisor's hard kill stops it then.
    """
    signal.pthread_sigmask(signal.SIG_BLOCK, SHUTDOWN_SIGNALS)

    # An ignored signal is discarded even while blocked, so sigwait()
    # would never see it. Ignoring can be inherited: a shell starts
    # background jobs with SIGINT ignored, and a supervisor may do
    # the same. Reset to the default disposition; that is safe here
    # because the signals are already blocked, so the default action
    # (terminate) never runs.
    for signum in SHUTDOWN_SIGNALS:
        signal.signal(signum, signal.SIG_DFL)

    thread = threading.Thread(
        target=_wait_for_shutdown_signal,
        args=(stop_event,),
        name="signal-waiter",
        daemon=True,
    )
    thread.start()
    return thread


def _wait_for_shutdown_signal(stop_event: threading.Event) -> None:
    # An ordinary thread, not a signal handler: logging is safe here.
    signum = signal.sigwait(SHUTDOWN_SIGNALS)
    # Signal first: shutdown must not depend on logging completing,
    # which can block on a stream or handler lock.
    stop_event.set()
    logger.info(
        "Received %s; requesting graceful shutdown",
        signal.Signals(signum).name,
    )


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(threadName)s] "
        "%(name)s: %(message)s",
    )

    database_url = os.environ.get("DATABASE_URL")
    if not database_url:
        logger.error("DATABASE_URL is not set")
        sys.exit(2)

    # Validated on construction: an invalid config fails here,
    # before any connection is opened.
    worker_config = WorkerConfig()
    database_config = DatabaseConfig()
    worker_id = generate_worker_id()

    # Before DatabasePools exists: its threads must inherit the
    # blocked signal mask.
    stop_event = threading.Event()
    install_signal_handlers(stop_event)

    pools = DatabasePools(database_url, database_config)
    exit_code = 1

    try:
        # All or nothing: on failure open() has already closed both.
        pools.open()
        logger.info("Worker %s started", worker_id)

        run_worker(pools, worker_id, worker_config, stop_event)
        exit_code = 0
    except Exception:
        logger.exception("Worker %s failed", worker_id)
    finally:
        # Safe on pools that never opened. After a normal return,
        # every thread using the pools has been joined. If
        # run_worker() raised because a thread would not exit,
        # closing is best-effort cleanup before the process ends:
        # it does not interrupt that thread or its connection.
        pools.close()

    logger.info("Worker %s stopped (exit code %d)", worker_id, exit_code)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
