"""
Unit tests for the worker runtime in run_worker.py.

Group A covers _claim_loop(), group B run_worker() and group C
_run_recovery(); each group describes its own doubles.

Group A: the pool, claim_job(), process_job(), time and random are
mocked, and the loop runs synchronously with no threads or real
waits. stop_event wraps a real flag so is_set() and set() behave
normally; wait() is scripted to request shutdown after a chosen
number of polls. A shared manager records acquire, the claim
timestamp, claim, release, jitter, wait and process in order.

random.uniform() returns its upper bound unless a test says
otherwise, so each wait equals the current base delay. Non-default
poll delays (1.5 up to 9.0) make the cap land on a value doubling
alone would never reach.
"""

import logging
import threading
from contextlib import contextmanager
from queue import Queue
from typing import Any, Callable, Dict, Iterator, List, Optional, Union
from unittest.mock import MagicMock, call, patch

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolTimeout

from engine.config import WorkerConfig
from engine.workers.process_job import WorkerLifecycleError
from engine.workers.run_worker import _claim_loop, _run_recovery, run_worker

MODULE = "engine.workers.run_worker"
LOGGER = MODULE

CONFIG = WorkerConfig(
    lease_seconds=45.0,
    poll_initial_delay=1.5,
    poll_max_delay=9.0,
)
WORKER_ID = "worker-test"
CLAIM_STARTED_AT = 1000.0

MAX_WAITS = 20

JOB_1: Dict[str, Any] = {"id": "job-1", "attempt": 1}
JOB_2: Dict[str, Any] = {"id": "job-2", "attempt": 1}

# Scripted steps. A callable runs for its side effect and its return
# value is used, so a step can request shutdown mid-operation.
ClaimStep = Union[None, Dict[str, Any], Exception, Callable[[], Any]]
AcquireStep = Union[None, Exception, Callable[[], None]]
ProcessStep = Union[None, BaseException, Callable[[], None]]


class Harness:
    def __init__(
        self,
        claims: List[ClaimStep],
        *,
        process: Optional[List[ProcessStep]] = None,
        waits_before_stop: Optional[int] = None,
        acquire: Optional[List[AcquireStep]] = None,
        release_errors: Optional[List[Optional[Exception]]] = None,
    ) -> None:
        self.manager = MagicMock()
        self.conn = MagicMock(name="conn")
        self.pools = MagicMock(name="pools")
        self.pools.general.connection.side_effect = self._connection

        self.claim_steps = list(claims)
        self.process_steps = list(process or [])
        self.acquire_steps = list(acquire or [])
        self.release_errors = list(release_errors or [])
        self.waits_before_stop = waits_before_stop

        self._stopped = threading.Event()
        self.stop_event = MagicMock(spec=threading.Event)
        self.stop_event.is_set.side_effect = self._stopped.is_set
        self.stop_event.set.side_effect = self._stopped.set
        self.stop_event.wait.side_effect = self._wait

        self.clock = MagicMock(name="time")
        self.clock.monotonic.return_value = CLAIM_STARTED_AT
        self.manager.attach_mock(self.clock.monotonic, "monotonic")

        self.rng = MagicMock(name="random")
        self.rng.uniform.side_effect = lambda low, high: high
        self.manager.attach_mock(self.rng.uniform, "uniform")

        self.claim = MagicMock(side_effect=self._claim)
        self.manager.attach_mock(self.claim, "claim")
        self.process = MagicMock(side_effect=self._process)
        self.manager.attach_mock(self.process, "process")

    def request_shutdown(self) -> None:
        """Set the flag directly, so stop_event.set() is not recorded."""
        self._stopped.set()

    def run(self) -> None:
        with patch(f"{MODULE}.claim_job", self.claim), \
                patch(f"{MODULE}.process_job", self.process), \
                patch(f"{MODULE}.time", self.clock), \
                patch(f"{MODULE}.random", self.rng):
            _claim_loop(self.pools, WORKER_ID, CONFIG, self.stop_event)

    @contextmanager
    def _connection(self) -> Iterator[MagicMock]:
        step = self.acquire_steps.pop(0) if self.acquire_steps else None
        if isinstance(step, Exception):
            raise step

        self.manager.acquire()
        release_error = (
            self.release_errors.pop(0) if self.release_errors else None
        )
        try:
            # Inside the try, so the connection is released even if
            # the acquisition callback raises.
            if step is not None:
                step()
            yield self.conn
        finally:
            self.manager.release()

        # Only reached when the body did not raise: a failure while
        # handing the connection back after a completed claim.
        if release_error is not None:
            raise release_error

    def _claim(self, *args: Any, **kwargs: Any) -> Any:
        # pytest.fail() raises a BaseException, which the loop's
        # `except Exception` cannot swallow and retry. An assert
        # would raise AssertionError, which a broken loop could retry
        # forever instead of failing the test.
        if not self.claim_steps:
            pytest.fail("unexpected extra claim")
        return _apply(self.claim_steps.pop(0))

    def _process(self, *args: Any, **kwargs: Any) -> None:
        if self.process_steps:
            _apply(self.process_steps.pop(0))

    def _wait(self, timeout: float) -> bool:
        self.manager.wait(timeout)
        # Bounds a loop that never stops, e.g. one that retries an
        # error it should propagate.
        if self.stop_event.wait.call_count > MAX_WAITS:
            pytest.fail(f"more than {MAX_WAITS} backoff waits")
        if (
            self.waits_before_stop is not None
            and self.stop_event.wait.call_count >= self.waits_before_stop
        ):
            self._stopped.set()
        return self._stopped.is_set()

    def jitter_bounds(self) -> List[Any]:
        """(low, high) passed to random.uniform(), in call order."""
        return [c.args for c in self.rng.uniform.call_args_list]


def _apply(step: Any) -> Any:
    if isinstance(step, BaseException):
        raise step
    if callable(step):
        return step()
    return step


def _records(
    caplog: pytest.LogCaptureFixture,
    level: int,
) -> List[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == LOGGER and record.levelno == level
    ]


# --- Startup and shutdown ---------------------------------------------


def test_shutdown_already_requested_acquires_nothing() -> None:
    harness = Harness([])
    harness.request_shutdown()

    harness.run()

    harness.pools.general.connection.assert_not_called()
    harness.claim.assert_not_called()
    harness.stop_event.wait.assert_not_called()


def test_shutdown_during_acquisition_releases_without_claiming() -> None:
    harness = Harness([])
    harness.acquire_steps = [harness.request_shutdown]

    harness.run()

    harness.claim.assert_not_called()
    harness.process.assert_not_called()
    assert harness.manager.mock_calls == [call.acquire(), call.release()]
    harness.stop_event.set.assert_not_called()


def test_shutdown_during_successful_claim_processes_job() -> None:
    harness = Harness([])

    def claim_then_shutdown() -> Dict[str, Any]:
        harness.request_shutdown()
        return JOB_1

    harness.claim_steps = [claim_then_shutdown]

    harness.run()

    # The claim committed, so the job is ours: process it, then stop.
    harness.process.assert_called_once()
    assert harness.process.call_args.args[2] is JOB_1
    harness.pools.general.connection.assert_called_once_with()
    harness.stop_event.wait.assert_not_called()


def test_shutdown_during_polling_wait_exits_without_another_claim() -> None:
    harness = Harness([None, JOB_1], waits_before_stop=1)

    harness.run()

    harness.claim.assert_called_once()
    harness.pools.general.connection.assert_called_once_with()
    harness.process.assert_not_called()


# --- Successful claims ------------------------------------------------


def test_successful_claim_is_processed_after_release() -> None:
    harness = Harness([JOB_1])
    harness.process_steps = [harness.request_shutdown]

    harness.run()

    # Covers connection lifecycle, claim timestamp and lease duration:
    # acquire, timestamp, claim, release, and only then process.
    assert harness.manager.mock_calls == [
        call.acquire(),
        call.monotonic(),
        call.claim(
            harness.conn, WORKER_ID, lease_seconds=CONFIG.lease_seconds
        ),
        call.release(),
        call.process(
            harness.pools, WORKER_ID, JOB_1, CLAIM_STARTED_AT, CONFIG
        ),
    ]


def test_claim_timestamp_is_passed_to_process_job() -> None:
    harness = Harness([JOB_1, JOB_2])
    harness.process_steps = [None, harness.request_shutdown]
    harness.clock.monotonic.side_effect = [1000.0, 2000.0]

    harness.run()

    # Each attempt gets the timestamp taken just before its own claim.
    assert [c.args[3] for c in harness.process.call_args_list] == [
        1000.0,
        2000.0,
    ]


def test_configured_lease_duration_is_passed_to_claim_job() -> None:
    harness = Harness([JOB_1])
    harness.process_steps = [harness.request_shutdown]

    harness.run()

    harness.claim.assert_called_once_with(
        harness.conn, WORKER_ID, lease_seconds=45.0
    )


def test_consecutive_claims_have_no_polling_delay() -> None:
    harness = Harness([JOB_1, JOB_2])
    harness.process_steps = [None, harness.request_shutdown]

    harness.run()

    assert [c.args[2] for c in harness.process.call_args_list] == [
        JOB_1,
        JOB_2,
    ]
    harness.rng.uniform.assert_not_called()
    harness.stop_event.wait.assert_not_called()


# --- Backoff and jitter -----------------------------------------------


def test_empty_queue_waits_with_equal_jitter() -> None:
    harness = Harness([None], waits_before_stop=1)
    harness.rng.uniform.side_effect = None
    harness.rng.uniform.return_value = 1.1

    harness.run()

    # Jitter is drawn from [delay / 2, delay] and used as the wait.
    assert harness.jitter_bounds() == [(0.75, 1.5)]
    harness.stop_event.wait.assert_called_once_with(1.1)


def test_repeated_empty_polls_back_off_up_to_the_cap() -> None:
    harness = Harness([None] * 6, waits_before_stop=6)

    harness.run()

    # 1.5 doubles to 3.0 and 6.0, then is capped at 9.0 (not 12.0)
    # and stays there.
    assert harness.jitter_bounds() == [
        (0.75, 1.5),
        (1.5, 3.0),
        (3.0, 6.0),
        (4.5, 9.0),
        (4.5, 9.0),
        (4.5, 9.0),
    ]
    # And the drawn jitter (the upper bound here) is what is waited.
    assert harness.stop_event.wait.call_args_list == [
        call(1.5),
        call(3.0),
        call(6.0),
        call(9.0),
        call(9.0),
        call(9.0),
    ]


def test_successful_claim_resets_backoff() -> None:
    harness = Harness([None, None, JOB_1, None], waits_before_stop=3)

    harness.run()

    assert harness.jitter_bounds() == [
        (0.75, 1.5),
        (1.5, 3.0),
        # Back to the initial delay after processing JOB_1.
        (0.75, 1.5),
    ]
    harness.process.assert_called_once()


# --- Retryable errors -------------------------------------------------


@pytest.mark.parametrize(
    "where",
    ["acquire", "claim"],
)
def test_retryable_error_backs_off_and_retries(
    caplog: pytest.LogCaptureFixture,
    where: str,
) -> None:
    if where == "acquire":
        error: Exception = PoolTimeout("no connection available")
        harness = Harness([JOB_1], acquire=[error])
    else:
        error = psycopg.OperationalError("server closed the connection")
        harness = Harness([error, error, JOB_1])
    harness.process_steps = [harness.request_shutdown]

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        harness.run()

    retries = 1 if where == "acquire" else 2
    # Backoff grows across consecutive errors, like empty polls.
    assert harness.jitter_bounds() == [
        (0.75, 1.5),
        (1.5, 3.0),
    ][:retries]
    harness.process.assert_called_once()
    harness.stop_event.set.assert_not_called()

    warnings = _records(caplog, logging.WARNING)
    assert len(warnings) == retries
    assert all(record.exc_info[1] is error for record in warnings)


def test_retryable_release_error_after_confirmed_claim_processes_job(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = psycopg.OperationalError("connection lost during release")
    harness = Harness([JOB_1], release_errors=[error])
    harness.process_steps = [harness.request_shutdown]

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        harness.run()

    # The claim is confirmed, so the job is processed, not abandoned,
    # and without a backoff wait first.
    harness.process.assert_called_once_with(
        harness.pools, WORKER_ID, JOB_1, CLAIM_STARTED_AT, CONFIG
    )
    harness.stop_event.wait.assert_not_called()

    [warning] = _records(caplog, logging.WARNING)
    assert "job-1" in warning.getMessage()
    assert warning.exc_info[1] is error


def test_retryable_release_error_after_empty_poll_backs_off() -> None:
    error = psycopg.OperationalError("connection lost during release")
    harness = Harness([None], release_errors=[error], waits_before_stop=1)

    harness.run()

    harness.process.assert_not_called()
    assert harness.jitter_bounds() == [(0.75, 1.5)]


# --- Non-retryable errors ---------------------------------------------


@pytest.mark.parametrize("stage", ["claim", "release"])
def test_non_retryable_error_sets_shutdown_and_propagates(
    caplog: pytest.LogCaptureFixture,
    stage: str,
) -> None:
    error = errors.UndefinedTable("relation \"jobs\" does not exist")
    if stage == "claim":
        harness = Harness([error])
    else:
        # The claim succeeded, but the error is outside the retry
        # policy, so the worker stops anyway.
        harness = Harness([JOB_1], release_errors=[error])

    with caplog.at_level(logging.WARNING, logger=LOGGER), \
            pytest.raises(errors.UndefinedTable) as raised:
        harness.run()

    assert raised.value is error
    harness.stop_event.set.assert_called_once_with()
    harness.process.assert_not_called()
    harness.stop_event.wait.assert_not_called()
    assert harness.manager.mock_calls[-1] == call.release()

    [record] = _records(caplog, logging.ERROR)
    assert record.exc_info[1] is error
    assert _records(caplog, logging.WARNING) == []


@pytest.mark.parametrize(
    "error",
    [
        WorkerLifecycleError("heartbeat thread did not exit"),
        # Retryable by the classifier, but raised by processing, not
        # claiming, so it must not be retried as a claim failure.
        psycopg.OperationalError("connection lost during finalization"),
    ],
    ids=["lifecycle", "retryable-database"],
)
def test_processing_error_propagates_without_claim_retry(
    caplog: pytest.LogCaptureFixture,
    error: Exception,
) -> None:
    harness = Harness([JOB_1, JOB_2], process=[error])

    with caplog.at_level(logging.WARNING, logger=LOGGER), \
            pytest.raises(type(error)) as raised:
        harness.run()

    assert raised.value is error
    harness.claim.assert_called_once()
    harness.stop_event.wait.assert_not_called()
    # Shutdown for processing failures belongs to run_worker().
    harness.stop_event.set.assert_not_called()
    assert _records(caplog, logging.WARNING) == []
    assert _records(caplog, logging.ERROR) == []


# === Group B: run_worker() ============================================
#
# threading.Thread is replaced, inside run_worker.py only, by
# FakeThread. Its target is the real _run_recovery(), run
# synchronously on start() so its effects are visible before the
# claim loop runs; recovery_loop() and _claim_loop() are mocked.
# join() records whether shutdown had been requested by then, and
# is_alive() is scripted to simulate a thread that will not exit.


class FakeThread:
    def __init__(
        self,
        runtime: "RuntimeHarness",
        target: Callable[..., None],
        args: Any,
        name: str,
        daemon: bool,
    ) -> None:
        self.runtime = runtime
        self.target = target
        self.args = args
        self.name = name
        self.daemon = daemon
        self.stop_set_at_join: Optional[bool] = None

    def start(self) -> None:
        self.runtime.manager.start()
        if self.runtime.start_error is not None:
            raise self.runtime.start_error
        self.target(*self.args)

    def join(self, timeout: Optional[float] = None) -> None:
        self.runtime.manager.join(timeout)
        self.stop_set_at_join = self.runtime.stop_event.is_set()

    def is_alive(self) -> bool:
        return self.runtime.survives_join


class RuntimeHarness:
    def __init__(
        self,
        *,
        claim_loop: Optional[BaseException] = None,
        recovery: Optional[BaseException] = None,
        start_error: Optional[Exception] = None,
        survives_join: bool = False,
    ) -> None:
        self.manager = MagicMock()
        self.pools = MagicMock(name="pools")
        self.stop_event = threading.Event()
        self.start_error = start_error
        self.survives_join = survives_join
        self.threads: List[FakeThread] = []

        self.claim_loop = MagicMock(side_effect=claim_loop)
        self.manager.attach_mock(self.claim_loop, "claim_loop")
        self.recovery_loop = MagicMock(side_effect=recovery)
        self.manager.attach_mock(self.recovery_loop, "recovery_loop")

        self.threading = MagicMock(name="threading")
        self.threading.Thread.side_effect = self._make_thread

    def _make_thread(self, **kwargs: Any) -> FakeThread:
        self.manager.Thread(**kwargs)
        thread = FakeThread(self, **kwargs)
        self.threads.append(thread)
        return thread

    def run(self) -> None:
        with patch(f"{MODULE}.threading", self.threading), \
                patch(f"{MODULE}._claim_loop", self.claim_loop), \
                patch(f"{MODULE}.recovery_loop", self.recovery_loop):
            run_worker(self.pools, WORKER_ID, CONFIG, self.stop_event)

    def calls(self) -> List[str]:
        """Names of recorded calls, in order."""
        return [name for name, _, _ in self.manager.mock_calls]


def test_runtime_shutdown_already_requested_starts_nothing() -> None:
    runtime = RuntimeHarness()
    runtime.stop_event.set()

    runtime.run()

    runtime.threading.Thread.assert_not_called()
    runtime.claim_loop.assert_not_called()


def test_runtime_starts_recovery_before_claim_loop() -> None:
    runtime = RuntimeHarness()

    runtime.run()

    [thread] = runtime.threads
    assert thread.target is _run_recovery
    pools, stop_event, config, fatal_errors = thread.args
    assert (pools, stop_event, config) == (
        runtime.pools,
        runtime.stop_event,
        CONFIG,
    )
    assert isinstance(fatal_errors, Queue)
    assert thread.name == f"recovery-{WORKER_ID}"
    assert thread.daemon is True

    assert runtime.calls() == [
        "Thread",
        "start",
        "recovery_loop",
        "claim_loop",
        "join",
    ]
    runtime.claim_loop.assert_called_once_with(
        runtime.pools, WORKER_ID, CONFIG, runtime.stop_event
    )


def test_runtime_graceful_shutdown_sets_event_then_joins() -> None:
    runtime = RuntimeHarness()

    runtime.run()

    [thread] = runtime.threads
    # Shutdown is requested before joining, or the join would wait
    # out the whole timeout for a thread that was never told to stop.
    assert thread.stop_set_at_join is True
    runtime.manager.join.assert_called_once_with(
        CONFIG.thread_cleanup_timeout
    )


def test_runtime_thread_start_failure_raises_lifecycle_error() -> None:
    cause = RuntimeError("can't start new thread")
    runtime = RuntimeHarness(start_error=cause)

    with pytest.raises(WorkerLifecycleError) as raised:
        runtime.run()

    assert raised.value.__cause__ is cause
    assert runtime.stop_event.is_set()
    runtime.claim_loop.assert_not_called()
    runtime.manager.join.assert_not_called()


def test_runtime_claim_loop_error_cleans_up_and_propagates() -> None:
    error = WorkerLifecycleError("heartbeat thread did not exit")
    runtime = RuntimeHarness(claim_loop=error)

    with pytest.raises(WorkerLifecycleError) as raised:
        runtime.run()

    assert raised.value is error
    [thread] = runtime.threads
    assert thread.stop_set_at_join is True
    runtime.manager.join.assert_called_once_with(
        CONFIG.thread_cleanup_timeout
    )


def test_runtime_fatal_recovery_error_propagates_to_main_thread() -> None:
    error = errors.UndefinedTable("relation \"jobs\" does not exist")
    runtime = RuntimeHarness(recovery=error)

    with pytest.raises(errors.UndefinedTable) as raised:
        runtime.run()

    # The same object, carried across the thread boundary by the
    # queue, raised only after the claim loop returned.
    assert raised.value is error
    runtime.claim_loop.assert_called_once()
    assert runtime.calls()[-1] == "join"


def test_runtime_main_thread_error_takes_precedence() -> None:
    recovery_error = errors.UndefinedTable("recovery failed")
    claim_error = WorkerLifecycleError("claim loop failed")
    runtime = RuntimeHarness(claim_loop=claim_error, recovery=recovery_error)

    with pytest.raises(WorkerLifecycleError) as raised:
        runtime.run()

    assert raised.value is claim_error


@pytest.mark.parametrize(
    "claim_error",
    [None, WorkerLifecycleError("claim loop failed")],
    ids=["graceful", "after-main-thread-error"],
)
def test_runtime_surviving_recovery_thread_raises_lifecycle_error(
    claim_error: Optional[BaseException],
) -> None:
    runtime = RuntimeHarness(claim_loop=claim_error, survives_join=True)

    with pytest.raises(WorkerLifecycleError) as raised:
        runtime.run()

    assert raised.value is not claim_error
    assert f"recovery-{WORKER_ID}" in str(raised.value)
    # A main-thread failure stays attached for diagnosis; after a
    # graceful shutdown there is nothing to attach.
    assert raised.value.__context__ is claim_error


def test_runtime_never_opens_or_closes_pools() -> None:
    runtime = RuntimeHarness()

    runtime.run()

    # The pools are passed through untouched: the caller owns them.
    assert runtime.pools.mock_calls == []


# === Group C: _run_recovery() =========================================
#
# Called directly on the test thread with a real Queue and Event;
# recovery_loop() is mocked.


def _call_run_recovery(
    outcome: Optional[BaseException],
    stop_event: threading.Event,
    fatal_errors: "Queue[BaseException]",
) -> MagicMock:
    pools = MagicMock(name="pools")
    with patch(f"{MODULE}.recovery_loop", side_effect=outcome) as loop:
        _run_recovery(pools, stop_event, CONFIG, fatal_errors)
    loop.assert_called_once_with(pools, stop_event, CONFIG)
    return loop


def test_recovery_wrapper_normal_return_publishes_nothing(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop_event = threading.Event()
    fatal_errors: Queue[BaseException] = Queue()

    with caplog.at_level(logging.ERROR, logger=LOGGER):
        _call_run_recovery(None, stop_event, fatal_errors)

    assert fatal_errors.empty()
    # A normal return means shutdown was already requested; the
    # wrapper does not request it again.
    assert not stop_event.is_set()
    assert _records(caplog, logging.ERROR) == []


@pytest.mark.parametrize(
    "error",
    [
        errors.UndefinedTable("relation \"jobs\" does not exist"),
        KeyError("retried"),
        SystemExit("recovery thread exiting"),
    ],
    ids=["database", "unexpected", "base-exception"],
)
def test_recovery_wrapper_publishes_original_exception(
    caplog: pytest.LogCaptureFixture,
    error: BaseException,
) -> None:
    stop_event = threading.Event()
    fatal_errors: Queue[BaseException] = Queue()

    with caplog.at_level(logging.ERROR, logger=LOGGER):
        # Returns normally: the exception is transported, not raised
        # on the recovery thread where nobody would see it.
        _call_run_recovery(error, stop_event, fatal_errors)

    assert fatal_errors.get_nowait() is error
    assert fatal_errors.empty()
    assert stop_event.is_set()

    [record] = _records(caplog, logging.ERROR)
    assert record.exc_info[1] is error


def test_recovery_wrapper_queues_exception_before_signalling() -> None:
    stop_event = threading.Event()
    fatal_errors: Queue[BaseException] = Queue()
    queued_when_set: List[int] = []
    real_set = stop_event.set

    def observed_set() -> None:
        queued_when_set.append(fatal_errors.qsize())
        real_set()

    with patch.object(stop_event, "set", side_effect=observed_set):
        _call_run_recovery(
            errors.UndefinedTable("x"), stop_event, fatal_errors
        )

    # Anyone woken by the event can already find the reason.
    assert queued_when_set == [1]
