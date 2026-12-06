"""
Unit tests for process_job().

AttemptState, threading.Thread, execute_job(), complete_job(),
fail_job() and the pools are mocked: the real thread coordination is
covered by the AttemptState and heartbeat tests. WorkerConfig is real
(thread_cleanup_timeout 5.0).

The mock AttemptState is safe until cancel() is called, unless a test
scripts is_safe() itself. process_job() calls is_safe() at four points,
in order: before startup, before execution, before finalization, and
after acquiring the general connection.
"""

import logging
import threading
import uuid
from contextlib import ExitStack
from typing import Any
from unittest.mock import MagicMock, call, patch

import psycopg
import pytest

from engine.config import WorkerConfig
from engine.workers.execute_job import OwnershipLost
from engine.workers.heartbeat_loop import heartbeat_loop
from engine.workers.process_job import (
    WorkerLifecycleError,
    _join_threads,
    process_job,
)

MODULE = "engine.workers.process_job"
CLOCK = f"{MODULE}.time.monotonic"

JOB_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")
WORKER_ID = "worker-1"
ATTEMPT = 1
JOB: dict[str, Any] = {"id": JOB_ID, "attempt": ATTEMPT, "payload": {"items": []}}
CLAIM_STARTED_AT = 100.0

CONFIG = WorkerConfig()

WATCHDOG_NAME = f"watchdog-{JOB_ID}-{ATTEMPT}"
HEARTBEAT_NAME = f"heartbeat-{JOB_ID}-{ATTEMPT}"


class Harness:
    """
    Mocks for one process_job() call.

    manager records calls across the state, both threads and the
    job functions in a single timeline, for ordering assertions.
    """

    def __init__(self) -> None:
        self.manager = MagicMock()

        self.state = MagicMock()
        self.state.is_safe.return_value = True
        # Cancelling makes the attempt unsafe, as the real one does.
        self.state.cancel.side_effect = self._cancel
        self.manager.attach_mock(self.state, "state")
        # Kept for asserting how AttemptState was constructed.
        self.state_class = MagicMock(return_value=self.state)

        self.pools = MagicMock()
        self.connection = self.pools.general.connection.return_value
        self.conn = self.connection.__enter__.return_value

        self.execute_job = MagicMock()
        self.complete_job = MagicMock(return_value=True)
        self.fail_job = MagicMock(return_value=True)
        self.manager.attach_mock(self.execute_job, "execute_job")
        self.manager.attach_mock(self.complete_job, "complete_job")
        self.manager.attach_mock(self.fail_job, "fail_job")

        # Per-kind behaviour for threads not yet constructed:
        # {"watchdog": {"start": exc, "alive": True, "construct": exc}}
        self.thread_behaviour: dict[str, dict[str, Any]] = {
            "watchdog": {},
            "heartbeat": {},
        }
        self.threads: dict[str, MagicMock] = {}
        self.thread_class = MagicMock(side_effect=self._make_thread)

    def _cancel(self) -> None:
        self.state.is_safe.side_effect = None
        self.state.is_safe.return_value = False

    def _make_thread(self, **kwargs: Any) -> MagicMock:
        kind = kwargs["name"].split("-", 1)[0]
        behaviour = self.thread_behaviour[kind]

        if "construct" in behaviour:
            raise behaviour["construct"]

        thread = MagicMock()
        thread.name = kwargs["name"]
        thread.start.side_effect = behaviour.get("start")
        thread.is_alive.return_value = behaviour.get("alive", False)

        self.manager.attach_mock(thread, kind)
        self.threads[kind] = thread
        return thread

    def run(self) -> bool:
        with ExitStack() as stack:
            stack.enter_context(
                patch(f"{MODULE}.AttemptState", self.state_class)
            )
            # Patches threading.Thread itself, so only inside run().
            stack.enter_context(
                patch.object(threading, "Thread", self.thread_class)
            )
            stack.enter_context(patch(f"{MODULE}.execute_job", self.execute_job))
            stack.enter_context(patch(f"{MODULE}.complete_job", self.complete_job))
            stack.enter_context(patch(f"{MODULE}.fail_job", self.fail_job))
            stack.enter_context(patch(CLOCK, return_value=200.0))

            return process_job(
                self.pools, WORKER_ID, JOB, CLAIM_STARTED_AT, CONFIG
            )

    def calls(self, *prefixes: str) -> list[str]:
        """Names of recorded calls that start with any of prefixes."""
        names = [name for name, _, _ in self.manager.mock_calls]
        return [name for name in names if name.startswith(prefixes)]


@pytest.fixture
def harness() -> Harness:
    return Harness()


def _assert_cleaned_up(harness: Harness) -> None:
    harness.state.stop.assert_called_once_with()
    for thread in harness.threads.values():
        thread.join.assert_called_once()


# --- Group A: execution and finalization ------------------------------


def test_successful_execution_completes_job(harness: Harness) -> None:
    assert harness.run() is True

    # Anchored to the claim request start, not the current time.
    harness.state_class.assert_called_once_with(CLAIM_STARTED_AT, CONFIG)

    harness.execute_job.assert_called_once_with(
        JOB, harness.state.ownership_lost
    )
    harness.complete_job.assert_called_once_with(
        harness.conn, JOB_ID, WORKER_ID, ATTEMPT
    )
    harness.fail_job.assert_not_called()
    _assert_cleaned_up(harness)


def test_execution_failure_is_recorded(harness: Harness) -> None:
    harness.execute_job.side_effect = ValueError("job failed")

    assert harness.run() is False

    harness.fail_job.assert_called_once_with(
        harness.conn, JOB_ID, WORKER_ID, ATTEMPT
    )
    harness.complete_job.assert_not_called()
    _assert_cleaned_up(harness)


def test_ownership_lost_cancels_without_finalizing(harness: Harness) -> None:
    harness.execute_job.side_effect = OwnershipLost(JOB_ID)

    assert harness.run() is False

    harness.state.cancel.assert_called_once_with()
    harness.pools.general.connection.assert_not_called()
    harness.complete_job.assert_not_called()
    harness.fail_job.assert_not_called()
    _assert_cleaned_up(harness)


def test_initially_expired_window_starts_nothing(harness: Harness) -> None:
    harness.state.is_safe.return_value = False

    assert harness.run() is False

    harness.thread_class.assert_not_called()
    harness.execute_job.assert_not_called()
    harness.pools.general.connection.assert_not_called()


def test_unsafe_after_thread_startup_skips_execution(
    harness: Harness,
) -> None:
    harness.state.is_safe.side_effect = [True, False]

    assert harness.run() is False

    assert set(harness.threads) == {"watchdog", "heartbeat"}
    harness.execute_job.assert_not_called()
    harness.pools.general.connection.assert_not_called()
    _assert_cleaned_up(harness)


def test_unsafe_after_execution_skips_finalization(harness: Harness) -> None:
    harness.state.is_safe.side_effect = [True, True, False]

    assert harness.run() is False

    harness.execute_job.assert_called_once()
    harness.pools.general.connection.assert_not_called()
    harness.complete_job.assert_not_called()
    _assert_cleaned_up(harness)


def test_unsafe_after_acquiring_connection_skips_sql(
    harness: Harness,
) -> None:
    harness.state.is_safe.side_effect = [True, True, True, False]

    assert harness.run() is False

    harness.pools.general.connection.assert_called_once_with()
    harness.complete_job.assert_not_called()
    harness.fail_job.assert_not_called()
    # The connection was still returned to the pool.
    harness.connection.__exit__.assert_called_once()
    _assert_cleaned_up(harness)


def test_completion_rejected_returns_false(harness: Harness) -> None:
    harness.complete_job.return_value = False

    assert harness.run() is False

    harness.complete_job.assert_called_once()
    harness.fail_job.assert_not_called()


def test_failure_recording_rejected_returns_false(harness: Harness) -> None:
    harness.execute_job.side_effect = ValueError("job failed")
    harness.fail_job.return_value = False

    assert harness.run() is False

    harness.fail_job.assert_called_once()
    harness.complete_job.assert_not_called()


def test_finalization_error_propagates_and_cleans_up(
    harness: Harness,
) -> None:
    error = psycopg.OperationalError("connection lost")
    harness.complete_job.side_effect = error

    with pytest.raises(psycopg.OperationalError) as exc_info:
        harness.run()

    assert exc_info.value is error
    # Not mistaken for a job failure.
    harness.fail_job.assert_not_called()
    _assert_cleaned_up(harness)


def test_confirmed_completion_survives_concurrent_cancellation(
    harness: Harness,
) -> None:
    # The watchdog cancels while complete_job() is committing.
    def complete_during_cancel(*args: Any) -> bool:
        harness.state.cancel()
        return True

    harness.complete_job.side_effect = complete_during_cancel

    # PostgreSQL confirmed completion: that result stands.
    assert harness.run() is True
    harness.fail_job.assert_not_called()


# --- Group B: thread lifecycle ----------------------------------------


def test_watchdog_starts_before_heartbeat(harness: Harness) -> None:
    harness.run()

    assert harness.calls("watchdog.start", "heartbeat.start", "execute_job") == [
        "watchdog.start",
        "heartbeat.start",
        "execute_job",
    ]
    assert harness.thread_class.call_args_list == [
        call(
            target=harness.state.wait_for_deadline,
            name=WATCHDOG_NAME,
            daemon=True,
        ),
        call(
            target=heartbeat_loop,
            args=(
                harness.pools.heartbeat,
                JOB_ID,
                WORKER_ID,
                ATTEMPT,
                harness.state,
                CONFIG,
            ),
            name=HEARTBEAT_NAME,
            daemon=True,
        ),
    ]


def test_watchdog_start_failure_is_lifecycle_error(harness: Harness) -> None:
    error = RuntimeError("can't start new thread")
    harness.thread_behaviour["watchdog"]["start"] = error

    with pytest.raises(WorkerLifecycleError) as exc_info:
        harness.run()

    assert exc_info.value.__cause__ is error
    harness.threads["heartbeat"].start.assert_not_called()
    harness.execute_job.assert_not_called()
    harness.state.stop.assert_called_once_with()
    # Never started, so never joined.
    harness.threads["watchdog"].join.assert_not_called()


def test_heartbeat_start_failure_cleans_up_watchdog(harness: Harness) -> None:
    error = RuntimeError("can't start new thread")
    harness.thread_behaviour["heartbeat"]["start"] = error

    with pytest.raises(WorkerLifecycleError) as exc_info:
        harness.run()

    assert exc_info.value.__cause__ is error
    harness.execute_job.assert_not_called()
    harness.state.stop.assert_called_once_with()
    harness.threads["watchdog"].join.assert_called_once()
    harness.threads["heartbeat"].join.assert_not_called()


def test_thread_construction_failure_is_lifecycle_error(
    harness: Harness,
) -> None:
    error = TypeError("bad thread arguments")
    harness.thread_behaviour["heartbeat"]["construct"] = error

    with pytest.raises(WorkerLifecycleError) as exc_info:
        harness.run()

    assert exc_info.value.__cause__ is error
    # Both are built before either starts: nothing was started.
    harness.threads["watchdog"].start.assert_not_called()
    harness.execute_job.assert_not_called()
    harness.state.stop.assert_called_once_with()


def test_threads_stay_active_during_finalization(harness: Harness) -> None:
    observed: dict[str, bool] = {}

    def complete(*args: Any) -> bool:
        observed["stopped"] = harness.state.stop.called
        observed["joined"] = any(
            thread.join.called for thread in harness.threads.values()
        )
        return True

    harness.complete_job.side_effect = complete

    harness.run()

    assert observed == {"stopped": False, "joined": False}


def test_normal_cleanup_stops_then_joins_both(harness: Harness) -> None:
    harness.run()

    assert harness.calls(
        "complete_job", "state.stop", "watchdog.join", "heartbeat.join"
    ) == ["complete_job", "state.stop", "watchdog.join", "heartbeat.join"]
    # Fixed clock: each join gets the full shared budget.
    harness.threads["watchdog"].join.assert_called_once_with(
        timeout=CONFIG.thread_cleanup_timeout
    )
    harness.threads["heartbeat"].join.assert_called_once_with(
        timeout=CONFIG.thread_cleanup_timeout
    )


@pytest.mark.parametrize(
    "alive, expected_names, absent_names",
    [
        (["heartbeat"], [HEARTBEAT_NAME], [WATCHDOG_NAME]),
        (["watchdog"], [WATCHDOG_NAME], [HEARTBEAT_NAME]),
        (["watchdog", "heartbeat"], [WATCHDOG_NAME, HEARTBEAT_NAME], []),
    ],
    ids=["heartbeat-alive", "watchdog-alive", "both-alive"],
)
def test_surviving_thread_raises_lifecycle_error(
    harness: Harness,
    alive: list[str],
    expected_names: list[str],
    absent_names: list[str],
) -> None:
    for kind in alive:
        harness.thread_behaviour[kind]["alive"] = True

    with pytest.raises(WorkerLifecycleError) as exc_info:
        harness.run()

    message = str(exc_info.value)
    for name in expected_names:
        assert name in message
    for name in absent_names:
        assert name not in message

    # Cleanup was attempted for both threads before raising, not
    # abandoned at the first survivor.
    _assert_cleaned_up(harness)


def test_completion_then_cleanup_failure(
    harness: Harness,
    caplog: pytest.LogCaptureFixture,
) -> None:
    harness.thread_behaviour["heartbeat"]["alive"] = True

    with caplog.at_level(logging.ERROR):
        with pytest.raises(WorkerLifecycleError):
            harness.run()

    # The job was completed and must not be recorded as failed.
    harness.complete_job.assert_called_once()
    harness.fail_job.assert_not_called()
    assert "completion_confirmed: True" in caplog.text


def test_keyboard_interrupt_cleans_up_and_propagates(
    harness: Harness,
) -> None:
    harness.execute_job.side_effect = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        harness.run()

    # Not treated as a job failure.
    harness.fail_job.assert_not_called()
    harness.complete_job.assert_not_called()
    _assert_cleaned_up(harness)


# --- Group C: shared cleanup deadline ---------------------------------


def _mock_thread(name: str, alive: bool = False) -> MagicMock:
    thread = MagicMock()
    thread.name = name
    thread.is_alive.return_value = alive
    return thread


def _join(
    threads: list[MagicMock],
    clock: list[float],
    timeout: float = 5.0,
) -> list[MagicMock]:
    with patch(CLOCK, side_effect=clock):
        return _join_threads(threads, timeout)


def test_join_threads_all_terminate() -> None:
    first, second = _mock_thread("first"), _mock_thread("second")

    assert _join([first, second], [100.0, 100.0, 100.0]) == []


def test_join_threads_shares_remaining_budget() -> None:
    first, second = _mock_thread("first"), _mock_thread("second")

    # deadline=105 | first remaining | second remaining after 2s
    _join([first, second], [100.0, 100.0, 102.0])

    first.join.assert_called_once_with(timeout=5.0)
    second.join.assert_called_once_with(timeout=3.0)


def test_join_threads_exhausted_budget_gives_zero_timeout() -> None:
    first, second = _mock_thread("first"), _mock_thread("second")

    # The first join overran the deadline: never a negative timeout.
    _join([first, second], [100.0, 100.0, 106.0])

    second.join.assert_called_once_with(timeout=0.0)


def test_join_threads_returns_only_survivors() -> None:
    first = _mock_thread("first", alive=True)
    second = _mock_thread("second")

    assert _join([first, second], [100.0, 100.0, 100.0]) == [first]


def test_join_threads_with_no_threads() -> None:
    assert _join([], [100.0]) == []
