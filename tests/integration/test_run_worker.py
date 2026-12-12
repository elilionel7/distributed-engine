"""
End-to-end integration tests for run_worker() against PostgreSQL.

Everything is real except execute_job(), which is replaced at its
lookup location in process_job with a controlled test function: the
pools, claim loop, recovery thread, AttemptState, heartbeat,
watchdog and finalization all run for real. Every write commits, so
these use clean_jobs rather than rollback_conn.

run_worker() blocks, so it runs on a background thread. Exceptions
escaping it are published to a queue, which the polling helper
checks on every iteration: a crashed worker fails the test at once
instead of after the polling timeout. Persisted state is observed
through conn_a, an independent session.
"""

import sys
import threading
from collections import Counter
import time
import traceback
from contextlib import contextmanager
from datetime import datetime
from queue import Empty, Queue
from typing import Any, Callable, Dict, Iterator, List, Optional, Tuple
from unittest.mock import patch
from uuid import UUID

import pytest
from psycopg import Connection

from engine.config import WorkerConfig
from engine.persistence.get_job_state import (
    get_job_state as read_job_state,
)
from engine.persistence.pools import DatabasePools
from engine.workers.run_worker import run_worker
from tests.helpers import get_job_state, insert_job

EXECUTE_JOB = "engine.workers.process_job.execute_job"

WORKER_ID = "integration-worker-A"
OTHER_WORKER_ID = "integration-worker-B"

# Short polling and recovery intervals keep the tests fast; lease
# and heartbeat timing stay at their real defaults.
CONFIG = WorkerConfig(
    poll_initial_delay=0.02,
    poll_max_delay=0.1,
    recovery_interval=0.2,
)

# Real heartbeat and renewal, on a scale a test can observe: several
# renewals per second, with a lease long enough that recovery cannot
# reclaim the job between them.
HEARTBEAT_CONFIG = WorkerConfig(
    lease_seconds=3.0,
    heartbeat_interval=0.25,
    lease_safety_margin=1.0,
    heartbeat_retry_delay=0.25,
    poll_initial_delay=0.02,
    poll_max_delay=0.1,
    recovery_interval=0.2,
)

POLL_TIMEOUT = 5.0
POLL_INTERVAL = 0.02
JOIN_TIMEOUT = 10.0
# How long a blocked execution waits to be released before failing
# itself, so a broken test cannot hold a worker forever.
RELEASE_TIMEOUT = 10.0
# The lease-expiration test holds one execution across several
# polling phases (original deadline, witness completion), so its
# release budget must cover their combined timeouts.
HEARTBEAT_RELEASE_TIMEOUT = 20.0

# Idle waits far longer than the shutdown bound: a worker that exits
# within IDLE_SHUTDOWN_TIMEOUT was woken by stop_event, not by its
# poll or recovery interval ending.
IDLE_SHUTDOWN_CONFIG = WorkerConfig(
    poll_initial_delay=60.0,
    poll_max_delay=60.0,
    recovery_interval=60.0,
)
IDLE_SHUTDOWN_TIMEOUT = 2.0


def _run_worker_target(
    pools: DatabasePools,
    worker_id: str,
    config: WorkerConfig,
    stop_event: threading.Event,
    errors: "Queue[BaseException]",
) -> None:
    """Run the real worker; publish anything that escapes it."""
    try:
        run_worker(pools, worker_id, config, stop_event)
    except BaseException as exc:
        # BaseException: even a SystemExit ending the thread must be
        # visible to the test. Published before signalling, so the
        # test never sees the event without the reason.
        errors.put(exc)
        stop_event.set()


@contextmanager
def _running_worker(
    pools: DatabasePools,
    worker_id: str,
    config: WorkerConfig,
    *,
    stop_event: Optional[threading.Event] = None,
) -> Iterator[
    Tuple[threading.Event, threading.Thread, "Queue[BaseException]"]
]:
    """
    Run run_worker() on a daemon thread; always stop and join it.

    The pools belong to the database_pools fixture and are not
    closed here. After a passing body, a captured worker exception
    fails the test. After a failing body, captured exceptions are
    printed instead, so the original failure is not replaced.

    A caller may supply stop_event, for example one instrumented
    before the worker starts; otherwise a new one is created.
    """
    if stop_event is None:
        stop_event = threading.Event()
    errors: Queue[BaseException] = Queue()
    thread = threading.Thread(
        target=_run_worker_target,
        args=(pools, worker_id, config, stop_event, errors),
        name=f"test-{worker_id}",
        daemon=True,  # never block interpreter exit if join fails
    )
    thread.start()

    body_failed = True
    try:
        yield stop_event, thread, errors
        body_failed = False
    finally:
        stop_event.set()
        thread.join(JOIN_TIMEOUT)
        stuck = thread.is_alive()
        worker_errors = _drain(errors)

        if body_failed:
            # Report, never replace, the original failure. The pools
            # fixture closes next even under a stuck worker; the
            # test has failed either way.
            _report(worker_errors)
            if stuck:
                print("Worker thread also failed to exit", file=sys.stderr)
        elif stuck:
            # Checked after a passing body too: fixture teardown
            # closes the pools next, under a worker still using them.
            raise AssertionError("Worker thread failed to exit") from (
                worker_errors[0] if worker_errors else None
            )

    if worker_errors:
        raise AssertionError("Worker thread raised") from worker_errors[0]


def _wait_until(
    predicate: Callable[[], bool],
    *error_queues: "Queue[BaseException]",
    timeout: float = POLL_TIMEOUT,
) -> None:
    """
    Poll predicate until true, failing at once if any worker crashed.

    Pass every running worker's error queue. Bounded polling reduces
    timing-related failures on slow machines rather than eliminating
    them: timeout is still a bound.
    """
    deadline = time.monotonic() + timeout
    while True:
        # Worker errors first: a crashed worker will never make the
        # predicate true, so waiting out the timeout only hides why.
        for errors in error_queues:
            _raise_worker_error(errors)
        if predicate():
            return
        if time.monotonic() >= deadline:
            raise AssertionError(
                f"Condition not met within {timeout} seconds"
            )
        time.sleep(POLL_INTERVAL)


def _raise_worker_error(errors: "Queue[BaseException]") -> None:
    try:
        error = errors.get_nowait()
    except Empty:
        return
    # Put back, so _running_worker's cleanup still reports it.
    errors.put(error)
    raise AssertionError("Worker thread raised") from error


def _drain(errors: "Queue[BaseException]") -> List[BaseException]:
    drained: List[BaseException] = []
    while True:
        try:
            drained.append(errors.get_nowait())
        except Empty:
            return drained


def _report(worker_errors: List[BaseException]) -> None:
    """Print captured worker exceptions without raising them."""
    for error in worker_errors:
        print("Worker thread also raised:", file=sys.stderr)
        traceback.print_exception(type(error), error, error.__traceback__)


def _status(conn: Connection[Any], job_id: UUID) -> str:
    return get_job_state(conn, job_id)[0]


def test_worker_completes_pending_job(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a)
    executed: List[UUID] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        executed.append(job["id"])

    # The patch encloses the worker, so it stays active until the
    # worker thread has been joined.
    with patch(EXECUTE_JOB, side_effect=execute), \
            _running_worker(database_pools, WORKER_ID, CONFIG) as (
                _,
                thread,
                errors,
            ):
        _wait_until(
            lambda: _status(conn_a, job_id) == "COMPLETED", errors
        )

    # (status, worker_id, lease_expires_at, attempt)
    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    assert executed == [job_id]
    assert not thread.is_alive()
    assert errors.empty()


def test_worker_processes_multiple_jobs(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_ids = [insert_job(conn_a) for _ in range(3)]
    executed: List[UUID] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        executed.append(job["id"])

    with patch(EXECUTE_JOB, side_effect=execute), \
            _running_worker(database_pools, WORKER_ID, CONFIG) as (
                _,
                thread,
                errors,
            ):
        _wait_until(
            lambda: all(
                _status(conn_a, job_id) == "COMPLETED" for job_id in job_ids
            ),
            errors,
        )

    for job_id in job_ids:
        assert get_job_state(conn_a, job_id) == (
            "COMPLETED",
            WORKER_ID,
            None,
            1,
        )
    # Each job exactly once, in whatever order: claim ordering is
    # covered by test_claim_job.py.
    assert Counter(executed) == Counter(job_ids)
    assert not thread.is_alive()


def test_worker_retries_failed_job(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a, max_attempts=3)
    executed: List[Tuple[UUID, int]] = []

    def fail_first_attempt(
        job: Any, ownership_lost: threading.Event
    ) -> None:
        # The attempt PostgreSQL assigned, not a local count.
        executed.append((job["id"], job["attempt"]))
        if job["attempt"] == 1:
            raise RuntimeError("transient execution failure")

    # The intermediate PENDING state is not polled for: the worker
    # may reclaim the job before the test could observe it.
    with patch(EXECUTE_JOB, side_effect=fail_first_attempt), \
            _running_worker(database_pools, WORKER_ID, CONFIG) as (
                _,
                thread,
                errors,
            ):
        _wait_until(
            lambda: _status(conn_a, job_id) == "COMPLETED", errors
        )

    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        2,
    )
    assert executed == [(job_id, 1), (job_id, 2)]
    assert not thread.is_alive()


def test_worker_marks_job_failed_after_max_attempts(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    failing_id = insert_job(conn_a, max_attempts=3)
    executed: List[Tuple[UUID, int]] = []

    def always_fail_original(
        job: Any, ownership_lost: threading.Event
    ) -> None:
        executed.append((job["id"], job["attempt"]))
        if job["id"] == failing_id:
            raise RuntimeError("permanent execution failure")

    with patch(EXECUTE_JOB, side_effect=always_fail_original), \
            _running_worker(database_pools, WORKER_ID, CONFIG) as (
                _,
                thread,
                errors,
            ):
        _wait_until(lambda: _status(conn_a, failing_id) == "FAILED", errors)

        # Same worker, still running: a job that exhausted its retry
        # budget must not stop it from processing the next one.
        healthy_id = insert_job(conn_a)
        _wait_until(
            lambda: _status(conn_a, healthy_id) == "COMPLETED", errors
        )

    # Failed finalization clears worker_id; completion keeps it. The
    # failed job stayed FAILED while the healthy one was processed.
    assert get_job_state(conn_a, failing_id) == ("FAILED", None, None, 3)
    assert get_job_state(conn_a, healthy_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    assert executed == [
        (failing_id, 1),
        (failing_id, 2),
        (failing_id, 3),
        (healthy_id, 1),
    ]
    assert not thread.is_alive()


def test_workers_execute_jobs_concurrently(
    clean_jobs: None,
    two_worker_pools: Tuple[DatabasePools, DatabasePools],
    conn_a: Connection[Any],
) -> None:
    pools_a, pools_b = two_worker_pools
    job_ids = [insert_job(conn_a) for _ in range(2)]

    # execute_job() is not given the worker id, but it runs on the
    # worker's own thread, which _running_worker names test-<id>.
    entered: Dict[str, threading.Event] = {
        f"test-{WORKER_ID}": threading.Event(),
        f"test-{OTHER_WORKER_ID}": threading.Event(),
    }
    release_execution = threading.Event()
    history_lock = threading.Lock()
    executed: List[Tuple[str, UUID, int]] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        worker = threading.current_thread().name
        with history_lock:
            executed.append((worker, job["id"], job["attempt"]))
        entered[worker].set()
        # pytest.fail raises a BaseException, which the production
        # job-failure handler (except Exception) does not catch: a
        # synchronisation timeout is a broken test, not a failed job.
        if not release_execution.wait(RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    def history() -> List[Tuple[str, UUID, int]]:
        with history_lock:
            return list(executed)

    with patch(EXECUTE_JOB, side_effect=execute):
        with _running_worker(pools_a, WORKER_ID, CONFIG) as (
            _,
            thread_a,
            errors_a,
        ):
            try:
                with _running_worker(pools_b, OTHER_WORKER_ID, CONFIG) as (
                    _,
                    thread_b,
                    errors_b,
                ):
                    try:
                        # Both workers are inside execute_job() at once,
                        # each holding a different job.
                        _wait_until(
                            lambda: all(e.is_set() for e in entered.values()),
                            errors_a,
                            errors_b,
                        )

                        running = {}
                        for job_id in job_ids:
                            state = read_job_state(conn_a, job_id)
                            assert state is not None
                            # Lease liveness by PostgreSQL's clock.
                            assert (
                                state.status,
                                state.attempt,
                                state.lease_is_live,
                            ) == ("RUNNING", 1, True)
                            running[job_id] = state

                        # One job each; which worker took which is not
                        # assumed.
                        assert {s.worker_id for s in running.values()} == {
                            WORKER_ID,
                            OTHER_WORKER_ID,
                        }

                        during = history()
                        assert len(during) == 2
                        assert {job_id for _, job_id, _ in during} == set(
                            job_ids
                        )
                        # The thread that executed each job is the worker
                        # PostgreSQL says owns it.
                        for worker, job_id, attempt in during:
                            persisted = running[job_id].worker_id
                            assert worker == f"test-{persisted}"
                            assert attempt == 1

                        release_execution.set()
                        _wait_until(
                            lambda: all(
                                _status(conn_a, job_id) == "COMPLETED"
                                for job_id in job_ids
                            ),
                            errors_a,
                            errors_b,
                        )
                    finally:
                        # Before either context manager joins its thread:
                        # a worker blocked in execute_job() cannot exit.
                        release_execution.set()
            finally:
                # Also covers worker B failing to start, when the
                # inner finally never runs and worker A is blocked.
                release_execution.set()

    assert not thread_a.is_alive()
    assert not thread_b.is_alive()

    final = history()
    assert len(final) == 2
    for worker, job_id, _ in final:
        owner = worker[len("test-"):]
        assert get_job_state(conn_a, job_id) == ("COMPLETED", owner, None, 1)


def test_workers_process_shared_job_queue(
    clean_jobs: None,
    two_worker_pools: Tuple[DatabasePools, DatabasePools],
    conn_a: Connection[Any],
) -> None:
    pools_a, pools_b = two_worker_pools
    job_ids = [insert_job(conn_a) for _ in range(10)]

    entered: Dict[str, threading.Event] = {
        f"test-{WORKER_ID}": threading.Event(),
        f"test-{OTHER_WORKER_ID}": threading.Event(),
    }
    release_execution = threading.Event()
    history_lock = threading.Lock()
    executed: List[Tuple[str, UUID, int]] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        worker = threading.current_thread().name
        with history_lock:
            executed.append((worker, job["id"], job["attempt"]))
        # Only each worker's first execution blocks, which guarantees
        # both take part; the rest of the queue is drained by natural
        # competition. Only this worker's thread sets its own event.
        if entered[worker].is_set():
            return
        entered[worker].set()
        if not release_execution.wait(RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    def history() -> List[Tuple[str, UUID, int]]:
        with history_lock:
            return list(executed)

    with patch(EXECUTE_JOB, side_effect=execute):
        with _running_worker(pools_a, WORKER_ID, CONFIG) as (
            _,
            thread_a,
            errors_a,
        ):
            try:
                with _running_worker(pools_b, OTHER_WORKER_ID, CONFIG) as (
                    _,
                    thread_b,
                    errors_b,
                ):
                    try:
                        _wait_until(
                            lambda: all(e.is_set() for e in entered.values()),
                            errors_a,
                            errors_b,
                        )
                        release_execution.set()
                        _wait_until(
                            lambda: all(
                                _status(conn_a, job_id) == "COMPLETED"
                                for job_id in job_ids
                            ),
                            errors_a,
                            errors_b,
                        )
                    finally:
                        release_execution.set()
            finally:
                # Also covers worker B failing to start.
                release_execution.set()

    assert not thread_a.is_alive()
    assert not thread_b.is_alive()

    final = history()
    # Every job executed exactly once: none lost, none duplicated, no
    # retry attempt consumed.
    assert len(final) == 10
    assert Counter(job_id for _, job_id, _ in final) == Counter(job_ids)
    assert all(attempt == 1 for _, _, attempt in final)
    # Both took part; no particular distribution is required.
    assert {worker for worker, _, _ in final} == {
        f"test-{WORKER_ID}",
        f"test-{OTHER_WORKER_ID}",
    }
    for worker, job_id, _ in final:
        owner = worker[len("test-"):]
        # Persisted owner matches the executing worker; lease cleared.
        assert get_job_state(conn_a, job_id) == ("COMPLETED", owner, None, 1)


def test_stopping_one_worker_preserves_other_worker(
    clean_jobs: None,
    two_worker_pools: Tuple[DatabasePools, DatabasePools],
    conn_a: Connection[Any],
) -> None:
    pools_a, pools_b = two_worker_pools
    initial_ids = [insert_job(conn_a) for _ in range(2)]

    entered: Dict[str, threading.Event] = {
        f"test-{WORKER_ID}": threading.Event(),
        f"test-{OTHER_WORKER_ID}": threading.Event(),
    }
    release_execution = threading.Event()
    history_lock = threading.Lock()
    executed: List[Tuple[str, UUID, int]] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        worker = threading.current_thread().name
        with history_lock:
            executed.append((worker, job["id"], job["attempt"]))
        # Only each worker's first execution blocks.
        if entered[worker].is_set():
            return
        entered[worker].set()
        if not release_execution.wait(RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    def history() -> List[Tuple[str, UUID, int]]:
        with history_lock:
            return list(executed)

    def all_completed(job_ids: List[UUID]) -> bool:
        return all(
            _status(conn_a, job_id) == "COMPLETED" for job_id in job_ids
        )

    later_ids: List[UUID] = []
    with patch(EXECUTE_JOB, side_effect=execute):
        with _running_worker(pools_a, WORKER_ID, CONFIG) as (
            stop_a,
            thread_a,
            errors_a,
        ):
            try:
                with _running_worker(pools_b, OTHER_WORKER_ID, CONFIG) as (
                    stop_b,
                    thread_b,
                    errors_b,
                ):
                    try:
                        # Both workers genuinely operational: each
                        # holds one initial job at the same time.
                        _wait_until(
                            lambda: all(e.is_set() for e in entered.values()),
                            errors_a,
                            errors_b,
                        )
                        release_execution.set()
                        _wait_until(
                            lambda: all_completed(initial_ids),
                            errors_a,
                            errors_b,
                        )

                        # Stop worker A only. Its pools stay open: the
                        # fixture owns them.
                        stop_a.set()
                        thread_a.join(JOIN_TIMEOUT)
                        assert not thread_a.is_alive()
                        _raise_worker_error(errors_a)
                        assert thread_b.is_alive()
                        assert not stop_b.is_set()

                        # Submitted only after A has terminated, so
                        # only B can claim them.
                        later_ids.extend(insert_job(conn_a) for _ in range(3))
                        _wait_until(
                            lambda: all_completed(later_ids),
                            errors_b,
                        )
                    finally:
                        release_execution.set()
            finally:
                # Also covers worker B failing to start.
                release_execution.set()

    assert not thread_b.is_alive()

    final = history()
    assert len(final) == 5
    assert Counter(job_id for _, job_id, _ in final) == Counter(
        initial_ids + later_ids
    )
    assert all(attempt == 1 for _, _, attempt in final)

    by_job = {job_id: worker for worker, job_id, _ in final}
    # One initial job each.
    assert {by_job[job_id] for job_id in initial_ids} == {
        f"test-{WORKER_ID}",
        f"test-{OTHER_WORKER_ID}",
    }
    for job_id in initial_ids:
        owner = by_job[job_id][len("test-"):]
        assert get_job_state(conn_a, job_id) == ("COMPLETED", owner, None, 1)
    for job_id in later_ids:
        assert by_job[job_id] == f"test-{OTHER_WORKER_ID}"
        assert get_job_state(conn_a, job_id) == (
            "COMPLETED",
            OTHER_WORKER_ID,
            None,
            1,
        )


def test_worker_renews_lease_during_execution(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a)

    entered = threading.Event()
    release_execution = threading.Event()
    initial_lease: Optional[datetime] = None
    ownership_event: Optional[threading.Event] = None
    # Read only after the worker has joined, so no lock is needed.
    executed: List[Tuple[UUID, int]] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        nonlocal initial_lease, ownership_event
        executed.append((job["id"], job["attempt"]))
        # The lease claim_job() wrote, not whatever the heartbeat has
        # renewed it to by the time the test thread could query.
        initial_lease = job["lease_expires_at"]
        ownership_event = ownership_lost
        # Published last: entered means the captured values are ready.
        entered.set()
        if not release_execution.wait(RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    def wait_for_renewal(
        previous: datetime,
        errors: "Queue[BaseException]",
    ) -> datetime:
        """Return the first persisted lease strictly after previous."""
        observed: List[Tuple[str, Optional[str], datetime, int]] = []

        def renewed() -> bool:
            # One query: the row that satisfied the condition is the
            # row inspected, so a later heartbeat cannot slip in
            # between the check and the assertions.
            row = get_job_state(conn_a, job_id)
            if row[2] is not None and row[2] > previous:
                observed.append(row)
                return True
            return False

        _wait_until(renewed, errors)
        status, worker_id, lease, attempt = observed[0]
        assert (status, worker_id, attempt) == ("RUNNING", WORKER_ID, 1)

        # A separate query, judged by PostgreSQL's clock: not an
        # atomic snapshot with the row above, which is acceptable
        # while execution is held and ownership is expected stable.
        state = read_job_state(conn_a, job_id)
        assert state is not None
        # Ownership checked in both queries, since they are separate.
        assert (
            state.status,
            state.worker_id,
            state.attempt,
            state.lease_is_live,
        ) == ("RUNNING", WORKER_ID, 1, True)
        assert ownership_event is not None
        assert not ownership_event.is_set()
        return lease

    with patch(EXECUTE_JOB, side_effect=execute), \
            _running_worker(database_pools, WORKER_ID, HEARTBEAT_CONFIG) as (
                _,
                thread,
                errors,
            ):
        try:
            _wait_until(entered.is_set, errors)
            assert initial_lease is not None

            # L0 < L1 < L2: two successive real renewals.
            first_renewal = wait_for_renewal(initial_lease, errors)
            second_renewal = wait_for_renewal(first_renewal, errors)
            assert initial_lease < first_renewal < second_renewal

            release_execution.set()
            _wait_until(
                lambda: _status(conn_a, job_id) == "COMPLETED", errors
            )
        finally:
            # Before the context manager joins: a worker blocked in
            # execute_job() cannot exit.
            release_execution.set()

    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    assert executed == [(job_id, 1)]
    assert ownership_event is not None
    assert not ownership_event.is_set()
    assert not thread.is_alive()


def test_active_job_survives_original_lease_expiration(
    clean_jobs: None,
    two_worker_pools: Tuple[DatabasePools, DatabasePools],
    conn_a: Connection[Any],
) -> None:
    pools_a, pools_b = two_worker_pools
    job_id = insert_job(conn_a)

    entered = threading.Event()
    release_execution = threading.Event()
    initial_lease: Optional[datetime] = None
    ownership_event: Optional[threading.Event] = None
    history_lock = threading.Lock()
    executed: List[Tuple[str, UUID, int]] = []

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        nonlocal initial_lease, ownership_event
        worker = threading.current_thread().name
        with history_lock:
            executed.append((worker, job["id"], job["attempt"]))
        if job["id"] != job_id:
            # The witness job: finalize normally.
            return
        # Any second execution of the original job means ownership
        # moved. Fail at once, before it overwrites the captures.
        if (worker, job["attempt"]) != (f"test-{WORKER_ID}", 1):
            pytest.fail(
                f"Original job re-executed by {worker} "
                f"on attempt {job['attempt']}"
            )
        initial_lease = job["lease_expires_at"]
        ownership_event = ownership_lost
        # Published last: entered means the captured values are ready.
        entered.set()
        if not release_execution.wait(HEARTBEAT_RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    def original_lease_expired() -> bool:
        # The original deadline by PostgreSQL's clock, not the
        # current lease, which should still be live.
        assert initial_lease is not None
        with conn_a.cursor() as cur:
            cur.execute(
                "SELECT clock_timestamp() > %s",
                (initial_lease,),
            )
            row = cur.fetchone()
            assert row is not None
            return bool(row[0])

    def assert_original_job_protected() -> None:
        assert initial_lease is not None
        # One query for the raw row, so status, owner, attempt and
        # lease are a single observation.
        status, worker_id, lease, attempt = get_job_state(conn_a, job_id)
        assert (status, worker_id, attempt) == ("RUNNING", WORKER_ID, 1)
        assert lease is not None
        assert lease > initial_lease
        # Liveness by PostgreSQL's clock; a separate query, so
        # ownership is checked again.
        state = read_job_state(conn_a, job_id)
        assert state is not None
        assert (
            state.status,
            state.worker_id,
            state.attempt,
            state.lease_is_live,
        ) == ("RUNNING", WORKER_ID, 1, True)
        assert ownership_event is not None
        assert not ownership_event.is_set()

    witness_id: Optional[UUID] = None
    with patch(EXECUTE_JOB, side_effect=execute):
        with _running_worker(pools_a, WORKER_ID, HEARTBEAT_CONFIG) as (
            _,
            thread_a,
            errors_a,
        ):
            try:
                # A claims the original job before B exists, so which
                # worker holds it is not left to the race.
                _wait_until(entered.is_set, errors_a)

                with _running_worker(
                    pools_b, OTHER_WORKER_ID, HEARTBEAT_CONFIG
                ) as (
                    _,
                    thread_b,
                    errors_b,
                ):
                    try:
                        # B's recovery service runs throughout: the
                        # renewed lease must keep the job from it.
                        _wait_until(
                            original_lease_expired,
                            errors_a,
                            errors_b,
                        )
                        assert_original_job_protected()

                        # A is blocked in execution, so only B can
                        # claim the witness: proof B was operational
                        # after the original deadline passed.
                        witness = insert_job(conn_a)
                        witness_id = witness
                        _wait_until(
                            lambda: _status(conn_a, witness) == "COMPLETED",
                            errors_a,
                            errors_b,
                        )
                        assert_original_job_protected()

                        release_execution.set()
                        _wait_until(
                            lambda: _status(conn_a, job_id) == "COMPLETED",
                            errors_a,
                            errors_b,
                        )
                    finally:
                        release_execution.set()
            finally:
                # Also covers A never entering and B failing to start.
                release_execution.set()

    assert not thread_a.is_alive()
    assert not thread_b.is_alive()

    assert witness_id is not None
    # Execution counts, worker identity, job identity and attempts.
    assert Counter(executed) == Counter([
        (f"test-{WORKER_ID}", job_id, 1),
        (f"test-{OTHER_WORKER_ID}", witness_id, 1),
    ])
    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    assert get_job_state(conn_a, witness_id) == (
        "COMPLETED",
        OTHER_WORKER_ID,
        None,
        1,
    )
    assert ownership_event is not None
    assert not ownership_event.is_set()


def test_idle_worker_shuts_down_promptly(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    stop_event = threading.Event()
    claim_waiting = threading.Event()
    recovery_waiting = threading.Event()
    recovery_thread: Optional[threading.Thread] = None

    # Captured before patching: the real wait stays in charge.
    real_wait = stop_event.wait

    def observed_wait(timeout: Optional[float] = None) -> bool:
        nonlocal recovery_thread
        current = threading.current_thread()
        if current.name == f"test-{WORKER_ID}":
            claim_waiting.set()
        elif current.name == f"recovery-{WORKER_ID}":
            # The actual thread object, rather than a later search
            # by name.
            recovery_thread = current
            recovery_waiting.set()
        # Observe the waiting boundary; never replace it.
        return real_wait(timeout)

    # Only this event's wait is patched: a global Event.wait patch
    # would also catch the test's own events and pool internals.
    with patch(EXECUTE_JOB) as execute_job, \
            patch.object(stop_event, "wait", side_effect=observed_wait), \
            _running_worker(
                database_pools,
                WORKER_ID,
                IDLE_SHUTDOWN_CONFIG,
                stop_event=stop_event,
            ) as (_, thread, errors):
        _wait_until(
            lambda: claim_waiting.is_set() and recovery_waiting.is_set(),
            errors,
        )

        # Inside the context: its cleanup would otherwise give the
        # worker another JOIN_TIMEOUT and hide a slow shutdown.
        stop_event.set()
        thread.join(IDLE_SHUTDOWN_TIMEOUT)
        assert not thread.is_alive()
        _raise_worker_error(errors)

        # run_worker() joins the recovery thread before returning.
        assert recovery_thread is not None
        assert not recovery_thread.is_alive()

    execute_job.assert_not_called()
    with conn_a.cursor() as cur:
        cur.execute("SELECT count(*) FROM jobs")
        assert cur.fetchone() == (0,)


def test_worker_finishes_active_job_on_shutdown(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_a = insert_job(conn_a)

    stop_event = threading.Event()
    entered = threading.Event()
    release_execution = threading.Event()
    recovery_waiting = threading.Event()
    recovery_thread: Optional[threading.Thread] = None
    ownership_event: Optional[threading.Event] = None
    # Read only after the worker has joined, so no lock is needed.
    executed: List[Tuple[UUID, int]] = []

    real_wait = stop_event.wait

    def observed_wait(timeout: Optional[float] = None) -> bool:
        nonlocal recovery_thread
        current = threading.current_thread()
        if current.name == f"recovery-{WORKER_ID}":
            recovery_thread = current
            recovery_waiting.set()
        return real_wait(timeout)

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        nonlocal ownership_event
        executed.append((job["id"], job["attempt"]))
        if job["id"] != job_a:
            # Job B was submitted while Job A was executing.
            # It must not be claimed during graceful shutdown.
            pytest.fail(f"Unexpected job executed: {job['id']}")
        ownership_event = ownership_lost
        # Published last: entered means the capture is ready.
        entered.set()
        if not release_execution.wait(RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    with patch(EXECUTE_JOB, side_effect=execute), \
            patch.object(stop_event, "wait", side_effect=observed_wait), \
            _running_worker(
                database_pools,
                WORKER_ID,
                CONFIG,
                stop_event=stop_event,
            ) as (_, thread, errors):
        try:
            _wait_until(
                lambda: entered.is_set() and recovery_waiting.is_set(),
                errors,
            )

            # The claim loop is blocked inside Job A, so Job B cannot
            # be claimed before shutdown is requested.
            job_b = insert_job(conn_a)
            stop_event.set()

            assert recovery_thread is not None
            # A non-optional local: lambdas do not keep narrowing.
            recovery = recovery_thread
            _wait_until(lambda: not recovery.is_alive(), errors)

            # Recovery has stopped; the active execution has not.
            assert thread.is_alive()
            assert not recovery.is_alive()
            assert stop_event.is_set()

            state_a = read_job_state(conn_a, job_a)
            assert state_a is not None
            assert (
                state_a.status,
                state_a.worker_id,
                state_a.attempt,
                state_a.lease_is_live,
            ) == ("RUNNING", WORKER_ID, 1, True)
            assert ownership_event is not None
            assert not ownership_event.is_set()
            assert get_job_state(conn_a, job_b) == (
                "PENDING",
                None,
                None,
                0,
            )

            # Real finalization and attempt cleanup still run, so the
            # general join budget applies, not the idle bound.
            release_execution.set()
            thread.join(JOIN_TIMEOUT)
            assert not thread.is_alive()
            _raise_worker_error(errors)
        finally:
            # Before the context manager joins: a worker blocked in
            # execute_job() cannot exit.
            release_execution.set()

    assert get_job_state(conn_a, job_a) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    # Never claimed: shutdown was requested before it could be.
    assert get_job_state(conn_a, job_b) == ("PENDING", None, None, 0)
    assert executed == [(job_a, 1)]
    assert ownership_event is not None
    assert not ownership_event.is_set()
    assert not thread.is_alive()
    assert not recovery.is_alive()


def test_heartbeat_continues_during_graceful_shutdown(
    clean_jobs: None,
    database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    job_id = insert_job(conn_a)

    stop_event = threading.Event()
    entered = threading.Event()
    release_execution = threading.Event()
    recovery_waiting = threading.Event()
    recovery_thread: Optional[threading.Thread] = None
    ownership_event: Optional[threading.Event] = None
    # Read only after the worker has joined, so no lock is needed.
    executed: List[Tuple[UUID, int]] = []

    real_wait = stop_event.wait

    def observed_wait(timeout: Optional[float] = None) -> bool:
        nonlocal recovery_thread
        current = threading.current_thread()
        if current.name == f"recovery-{WORKER_ID}":
            recovery_thread = current
            recovery_waiting.set()
        return real_wait(timeout)

    def execute(job: Any, ownership_lost: threading.Event) -> None:
        nonlocal ownership_event
        executed.append((job["id"], job["attempt"]))
        if (job["id"], job["attempt"]) != (job_id, 1):
            pytest.fail(
                f"Unexpected execution: {job['id']} "
                f"attempt {job['attempt']}"
            )
        ownership_event = ownership_lost
        # Published last: entered means the capture is ready.
        entered.set()
        # Held across several polling phases, including a full lease
        # duration, so the heartbeat budget applies.
        if not release_execution.wait(HEARTBEAT_RELEASE_TIMEOUT):
            pytest.fail("Execution was never released")

    with patch(EXECUTE_JOB, side_effect=execute), \
            patch.object(stop_event, "wait", side_effect=observed_wait), \
            _running_worker(
                database_pools,
                WORKER_ID,
                HEARTBEAT_CONFIG,
                stop_event=stop_event,
            ) as (_, thread, errors):
        try:
            _wait_until(
                lambda: entered.is_set() and recovery_waiting.is_set(),
                errors,
            )
            assert not stop_event.is_set()
            stop_event.set()

            assert recovery_thread is not None
            # A non-optional local: lambdas do not keep narrowing.
            recovery = recovery_thread
            _wait_until(lambda: not recovery.is_alive(), errors)
            assert thread.is_alive()

            # The reference lease, read only after recovery has
            # terminated. One renewal begun before shutdown may still
            # commit after this read, so two advances are required
            # below.
            status, worker_id, lease_at_shutdown, attempt = (
                get_job_state(conn_a, job_id)
            )
            assert (status, worker_id, attempt) == ("RUNNING", WORKER_ID, 1)
            assert lease_at_shutdown is not None

            def wait_for_renewal(previous: datetime) -> datetime:
                """Return the first persisted lease after previous."""
                observed: List[datetime] = []

                def renewed() -> bool:
                    status, worker_id, lease, attempt = get_job_state(
                        conn_a, job_id
                    )
                    # Ownership must hold on every observation, not
                    # only the one that satisfies the condition.
                    assert (status, worker_id, attempt) == (
                        "RUNNING",
                        WORKER_ID,
                        1,
                    )
                    assert lease is not None
                    if lease > previous:
                        # The exact value that satisfied the
                        # condition, not a later re-read.
                        observed.append(lease)
                        return True
                    return False

                _wait_until(renewed, errors)
                return observed[0]

            # Renewals are sequential, so at most one was in flight
            # at the reference read: a second advance proves a
            # renewal was started after shutdown.
            lease_1 = wait_for_renewal(lease_at_shutdown)
            lease_2 = wait_for_renewal(lease_1)
            assert lease_at_shutdown < lease_1 < lease_2

            def reference_lease_expired() -> bool:
                # PostgreSQL's clock decides expiration, not Python's.
                with conn_a.cursor() as cur:
                    cur.execute(
                        "SELECT clock_timestamp() > %s",
                        (lease_at_shutdown,),
                    )
                    row = cur.fetchone()
                    assert row is not None
                    return bool(row[0])

            _wait_until(reference_lease_expired, errors)

            # Past the reference deadline, still held: the heartbeat
            # kept renewing after shutdown was requested.
            assert stop_event.is_set()
            assert not recovery.is_alive()
            assert thread.is_alive()
            assert reference_lease_expired()

            current_lease = get_job_state(conn_a, job_id)[2]
            assert current_lease is not None
            assert current_lease > lease_at_shutdown

            state = read_job_state(conn_a, job_id)
            assert state is not None
            assert (
                state.status,
                state.worker_id,
                state.attempt,
                state.lease_is_live,
            ) == ("RUNNING", WORKER_ID, 1, True)
            assert ownership_event is not None
            assert not ownership_event.is_set()

            release_execution.set()
            thread.join(JOIN_TIMEOUT)
            assert not thread.is_alive()
            _raise_worker_error(errors)
        finally:
            # Before the context manager joins: a worker blocked in
            # execute_job() cannot exit.
            release_execution.set()

    assert get_job_state(conn_a, job_id) == (
        "COMPLETED",
        WORKER_ID,
        None,
        1,
    )
    assert executed == [(job_id, 1)]
    assert ownership_event is not None
    assert not ownership_event.is_set()
    assert not thread.is_alive()
    assert not recovery.is_alive()
