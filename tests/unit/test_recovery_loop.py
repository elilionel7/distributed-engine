"""
Unit tests for recovery_loop().

The pool, recover_expired_jobs() and the stop event are mocked, and
each test runs recovery_loop() synchronously with no threads or real
waits. stop_event wraps a real flag so is_set() and set() behave
normally; wait() is scripted to request shutdown after a chosen
number of intervals. A shared manager records acquire, recover,
release and wait in call order.

WorkerConfig uses recovery_interval=7.5 so it cannot be confused
with any other default interval.
"""

import logging
import threading
from contextlib import contextmanager
from typing import Any, Callable, Dict, Iterator, List, Optional, Union
from unittest.mock import MagicMock, call, patch

import psycopg
import pytest
from psycopg import errors
from psycopg_pool import PoolTimeout

from engine.config import WorkerConfig
from engine.workers.recovery_loop import recovery_loop

RECOVER = "engine.workers.recovery_loop.recover_expired_jobs"
LOGGER = "engine.workers.recovery_loop"

CONFIG = WorkerConfig(recovery_interval=7.5)
NOTHING: Dict[str, int] = {"retried": 0, "failed": 0}

# One step per connection acquisition: None acquires normally, an
# exception is raised instead of yielding a connection, and a
# callable runs after acquiring, before the connection is yielded.
AcquireStep = Union[None, Exception, Callable[[], None]]


class Harness:
    def __init__(
        self,
        recover: List[Any],
        *,
        waits_before_stop: int = 1,
        acquire: Optional[List[AcquireStep]] = None,
    ) -> None:
        self.manager = MagicMock()
        self.conn = MagicMock(name="conn")
        self.recover_effects = recover
        self.acquire_steps: List[AcquireStep] = list(acquire or [])
        self.waits_before_stop = waits_before_stop

        self._stopped = threading.Event()
        self.stop_event = MagicMock(spec=threading.Event)
        self.stop_event.is_set.side_effect = self._stopped.is_set
        self.stop_event.set.side_effect = self._stopped.set
        self.stop_event.wait.side_effect = self._wait

        self.pools = MagicMock()
        self.pools.general.connection.side_effect = self._connection

    def request_shutdown(self) -> None:
        """Set the flag directly, so stop_event.set() is not recorded."""
        self._stopped.set()

    @contextmanager
    def _connection(self) -> Iterator[MagicMock]:
        step = self.acquire_steps.pop(0) if self.acquire_steps else None
        if isinstance(step, Exception):
            raise step

        self.manager.acquire()
        try:
            if step is not None:
                step()
            yield self.conn
        finally:
            self.manager.release()

    def _wait(self, timeout: float) -> bool:
        self.manager.wait(timeout)
        if self.stop_event.wait.call_count >= self.waits_before_stop:
            self._stopped.set()
        return self._stopped.is_set()

    def run(self) -> MagicMock:
        """Run recovery_loop(); return the recover_expired_jobs mock."""
        with patch(RECOVER, side_effect=self.recover_effects) as recover:
            self.manager.attach_mock(recover, "recover")
            recovery_loop(self.pools, self.stop_event, CONFIG)
        return recover

    def successful_pass(self) -> List[Any]:
        """Expected calls for one completed pass and its wait."""
        return [
            call.acquire(),
            call.recover(self.conn),
            call.release(),
            call.wait(CONFIG.recovery_interval),
        ]


def _records(
    caplog: pytest.LogCaptureFixture,
    level: int,
) -> List[logging.LogRecord]:
    return [
        record for record in caplog.records
        if record.name == LOGGER and record.levelno == level
    ]


# --- Startup and scheduling -------------------------------------------


def test_shutdown_already_requested_acquires_nothing() -> None:
    harness = Harness([])
    harness.request_shutdown()

    recover = harness.run()

    harness.pools.general.connection.assert_not_called()
    recover.assert_not_called()
    harness.stop_event.wait.assert_not_called()
    harness.stop_event.set.assert_not_called()


def test_recovery_runs_before_first_wait() -> None:
    harness = Harness([NOTHING])

    harness.run()

    assert harness.manager.mock_calls == harness.successful_pass()


def test_repeats_at_configured_interval() -> None:
    harness = Harness([NOTHING] * 3, waits_before_stop=3)

    recover = harness.run()

    assert recover.call_count == 3
    assert harness.stop_event.wait.call_args_list == [
        call(CONFIG.recovery_interval),
    ] * 3
    harness.stop_event.set.assert_not_called()


def test_shutdown_during_acquisition_skips_recovery() -> None:
    harness = Harness([])
    harness.acquire_steps = [harness.request_shutdown]

    recover = harness.run()

    recover.assert_not_called()
    # The connection is still released, and there is no wait.
    assert harness.manager.mock_calls == [call.acquire(), call.release()]
    harness.stop_event.set.assert_not_called()


# --- Logging recovered counts -----------------------------------------


def test_changed_jobs_are_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Each count alone must be enough to trigger the log line.
    harness = Harness(
        [{"retried": 2, "failed": 0}, {"retried": 0, "failed": 3}],
        waits_before_stop=2,
    )

    with caplog.at_level(logging.INFO, logger=LOGGER):
        harness.run()

    assert [r.getMessage() for r in _records(caplog, logging.INFO)] == [
        "Recovered expired jobs: 2 retried, 0 failed",
        "Recovered expired jobs: 0 retried, 3 failed",
    ]


def test_zero_changes_are_not_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    harness = Harness([NOTHING] * 2, waits_before_stop=2)

    with caplog.at_level(logging.INFO, logger=LOGGER):
        recover = harness.run()

    assert recover.call_count == 2
    assert _records(caplog, logging.INFO) == []


# --- Retryable errors -------------------------------------------------


def test_retryable_recovery_error_waits_and_retries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = psycopg.OperationalError("server closed the connection")
    harness = Harness([error, NOTHING], waits_before_stop=2)

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        recover = harness.run()

    assert recover.call_count == 2
    assert harness.stop_event.wait.call_args_list == [
        call(CONFIG.recovery_interval),
    ] * 2
    harness.stop_event.set.assert_not_called()

    [warning] = _records(caplog, logging.WARNING)
    assert warning.exc_info is not None
    assert warning.exc_info[1] is error


def test_retryable_acquisition_error_waits_and_retries(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = PoolTimeout("no connection available")
    harness = Harness([NOTHING], waits_before_stop=2, acquire=[error])

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        recover = harness.run()

    # Only the second acquisition succeeded.
    recover.assert_called_once_with(harness.conn)
    assert harness.manager.mock_calls == [
        call.wait(CONFIG.recovery_interval),
        *harness.successful_pass(),
    ]
    harness.stop_event.set.assert_not_called()

    [warning] = _records(caplog, logging.WARNING)
    assert warning.exc_info is not None
    assert warning.exc_info[1] is error


# --- Non-retryable errors ---------------------------------------------


def test_non_retryable_error_signals_shutdown(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = errors.UndefinedTable("relation \"jobs\" does not exist")
    harness = Harness([error])

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        recover = harness.run()

    recover.assert_called_once_with(harness.conn)
    harness.stop_event.set.assert_called_once_with()
    # Released, then exits without waiting for another interval.
    assert harness.manager.mock_calls == [
        call.acquire(),
        call.recover(harness.conn),
        call.release(),
    ]

    [record] = _records(caplog, logging.ERROR)
    assert record.exc_info is not None
    assert record.exc_info[1] is error
    assert _records(caplog, logging.WARNING) == []


def test_unexpected_result_error_signals_shutdown(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # A changed return shape: the KeyError happens after the
    # connection is released, outside any database call.
    harness = Harness([{"requeued": 5, "failed": 2}])

    with caplog.at_level(logging.WARNING, logger=LOGGER):
        harness.run()

    harness.stop_event.set.assert_called_once_with()
    harness.stop_event.wait.assert_not_called()
    assert harness.manager.mock_calls[-1] == call.release()

    [record] = _records(caplog, logging.ERROR)
    assert record.exc_info is not None
    assert isinstance(record.exc_info[1], KeyError)


# --- Shutdown and connection lifecycle --------------------------------


def test_shutdown_during_wait_exits_without_another_pass() -> None:
    harness = Harness([NOTHING, NOTHING], waits_before_stop=1)

    recover = harness.run()

    recover.assert_called_once()
    # No second acquisition, not even to recheck the event.
    harness.pools.general.connection.assert_called_once_with()
    harness.stop_event.wait.assert_called_once_with(
        CONFIG.recovery_interval
    )
    harness.stop_event.set.assert_not_called()


def test_connection_released_before_every_wait() -> None:
    harness = Harness(
        [psycopg.OperationalError("connection lost"), NOTHING],
        waits_before_stop=2,
    )

    harness.run()

    # Failure and success alike: release always precedes the wait.
    assert harness.manager.mock_calls == [
        call.acquire(),
        call.recover(harness.conn),
        call.release(),
        call.wait(CONFIG.recovery_interval),
        *harness.successful_pass(),
    ]