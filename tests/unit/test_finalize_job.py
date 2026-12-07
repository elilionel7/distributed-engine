"""
Unit tests for finalize_job().

The pool, AttemptState, complete_job(), fail_job(), get_job_state(),
time.monotonic() and time.sleep() are mocked. WorkerConfig,
JobState, reconcile_finalization() and is_retryable_database_error()
are real.

With the default WorkerConfig: 4 writes, 4 reads per reconciliation
phase, a 15-second deadline and a 1-second retry delay. The fake
clock starts at 1000.0, so the deadline is 1015.0. It only moves when
a test, sleep() or wait_until_renewal() moves it.
"""

import logging
import uuid
from contextlib import ExitStack, contextmanager
from typing import Any, Callable, Iterator
from unittest.mock import MagicMock, patch

import psycopg
import pytest
from psycopg import errors

from engine.config import WorkerConfig
from engine.persistence.get_job_state import JobState
from engine.workers.finalize_job import finalize_job

MODULE = "engine.workers.finalize_job"

JOB_ID = uuid.UUID("00000000-0000-0000-0000-000000000001")
WORKER_ID = "worker-A"
ATTEMPT = 1

CONFIG = WorkerConfig()
MAX_ATTEMPTS = CONFIG.finalization_max_retries + 1
START = 1000.0
BUDGET = CONFIG.finalization_timeout

RUNNING_OURS = JobState("RUNNING", WORKER_ID, ATTEMPT, lease_is_live=True)
COMPLETED_OURS = JobState("COMPLETED", WORKER_ID, ATTEMPT, lease_is_live=False)
RELEASED = JobState("PENDING", None, ATTEMPT, lease_is_live=False)
OTHER_OWNER = JobState("RUNNING", "worker-B", ATTEMPT, lease_is_live=True)


def transient() -> psycopg.OperationalError:
    """A retryable error: client-side, no SQLSTATE."""
    return psycopg.OperationalError("connection lost")


class FakeClock:
    """Mutable monotonic clock: only moves when advanced."""

    def __init__(self, now: float) -> None:
        self.now = now

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


def _script(*steps: Any) -> Callable[..., Any]:
    """
    side_effect that plays steps in order, one per call.

    A step is returned, raised if it is an exception, or called first
    if it is callable. Calls beyond the script fail the test.
    """
    remaining = iter(steps)

    def side_effect(*args: Any, **kwargs: Any) -> Any:
        try:
            step = next(remaining)
        except StopIteration:
            raise AssertionError("unexpected extra call") from None

        if callable(step):
            step = step()

        if isinstance(step, BaseException):
            raise step

        return step

    return side_effect


class Harness:
    """
    Mocks for one finalize_job() call.

    manager records every operation in one timeline: connection
    acquire and release, the three database functions, sleep() and
    the AttemptState calls.
    """

    def __init__(self) -> None:
        self.manager = MagicMock()
        self.clock = FakeClock(START)
        self.safe = True

        self.state = MagicMock()
        self.state.is_safe.side_effect = lambda: self.safe
        self.state.cancel.side_effect = self.cancel
        self.state.wait_until_renewal.side_effect = self._wait
        self.manager.attach_mock(self.state, "state")

        # Called on entering and leaving each borrowed connection.
        self.acquire = MagicMock()
        self.release = MagicMock()
        self.manager.attach_mock(self.acquire, "acquire")
        self.manager.attach_mock(self.release, "release")

        self.conn = MagicMock()
        self.pools = MagicMock()
        self.pools.general.connection.side_effect = self._connection

        # Unscripted calls fail the test.
        self.complete_job = MagicMock(side_effect=_script())
        self.fail_job = MagicMock(side_effect=_script())
        self.get_job_state = MagicMock(side_effect=_script())
        self.manager.attach_mock(self.complete_job, "complete_job")
        self.manager.attach_mock(self.fail_job, "fail_job")
        self.manager.attach_mock(self.get_job_state, "get_job_state")

        self.sleep = MagicMock(side_effect=self.clock.advance)
        self.manager.attach_mock(self.sleep, "sleep")

    def cancel(self) -> None:
        self.safe = False

    def _wait(self, delay: float) -> bool:
        # Like AttemptState: waits out the delay, then reports safety.
        self.clock.advance(delay)
        return self.safe

    @contextmanager
    def _connection(self) -> Iterator[MagicMock]:
        self.acquire()
        try:
            yield self.conn
        finally:
            # Runs on success and failure, like returning a pooled
            # connection; a scripted release error replaces any other.
            self.release()

    # Steps for _script() that act before producing their result.

    def cancelling(self, result: Any) -> Callable[[], Any]:
        def step() -> Any:
            self.cancel()
            return result

        return step

    def advancing(self, seconds: float, result: Any) -> Callable[[], Any]:
        def step() -> Any:
            self.clock.advance(seconds)
            return result

        return step

    def run(self, failed: bool = False) -> bool:
        with ExitStack() as stack:
            stack.enter_context(patch(f"{MODULE}.time.monotonic", self.clock))
            stack.enter_context(patch(f"{MODULE}.time.sleep", self.sleep))
            stack.enter_context(
                patch(f"{MODULE}.complete_job", self.complete_job)
            )
            stack.enter_context(patch(f"{MODULE}.fail_job", self.fail_job))
            stack.enter_context(
                patch(f"{MODULE}.get_job_state", self.get_job_state)
            )

            return finalize_job(
                self.pools,
                JOB_ID,
                WORKER_ID,
                ATTEMPT,
                self.state,
                CONFIG,
                failed,
            )

    def calls(self, *prefixes: str) -> list[str]:
        """Names of recorded calls that start with any of prefixes."""
        names = [name for name, _, _ in self.manager.mock_calls]
        return [name for name in names if name.startswith(prefixes)]


@pytest.fixture
def harness() -> Harness:
    return Harness()


# --- A: direct finalization -------------------------------------------


def test_successful_completion_returns_true(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(True)

    assert harness.run() is True

    harness.complete_job.assert_called_once_with(
        harness.conn, JOB_ID, WORKER_ID, ATTEMPT
    )
    harness.fail_job.assert_not_called()
    harness.get_job_state.assert_not_called()


def test_successful_failure_recording_returns_false(harness: Harness) -> None:
    harness.fail_job.side_effect = _script(True)

    # False: recorded, but completion was not confirmed.
    assert harness.run(failed=True) is False

    harness.fail_job.assert_called_once_with(
        harness.conn, JOB_ID, WORKER_ID, ATTEMPT
    )
    harness.complete_job.assert_not_called()
    harness.get_job_state.assert_not_called()


def test_initially_unsafe_performs_no_database_operations(
    harness: Harness,
) -> None:
    harness.safe = False

    assert harness.run() is False

    harness.acquire.assert_not_called()
    harness.complete_job.assert_not_called()
    harness.get_job_state.assert_not_called()


def test_unsafe_after_write_connection_acquired(harness: Harness) -> None:
    harness.acquire.side_effect = _script(harness.cancelling(None))

    assert harness.run() is False

    harness.complete_job.assert_not_called()
    harness.get_job_state.assert_not_called()
    # The connection was still returned.
    harness.release.assert_called_once_with()


def test_nonretryable_write_exception_propagates(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(errors.SyntaxError())

    with pytest.raises(errors.SyntaxError):
        harness.run()

    harness.get_job_state.assert_not_called()
    harness.release.assert_called_once_with()


# --- B: reconciliation ------------------------------------------------


def test_uncertain_write_then_confirmed_completion(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(COMPLETED_OURS)

    assert harness.run() is True

    assert harness.calls("complete_job", "get_job_state") == [
        "complete_job",
        "get_job_state",
    ]


def test_rejected_write_then_confirmed_completion(harness: Harness) -> None:
    # Rejected because an earlier uncertain write of ours committed.
    harness.complete_job.side_effect = _script(False)
    harness.get_job_state.side_effect = _script(COMPLETED_OURS)

    assert harness.run() is True

    harness.get_job_state.assert_called_once_with(harness.conn, JOB_ID)


def test_released_attempt_returns_false_without_retry(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(RELEASED)

    assert harness.run() is False

    assert harness.complete_job.call_count == 1
    assert harness.get_job_state.call_count == 1
    harness.state.wait_until_renewal.assert_not_called()
    harness.sleep.assert_not_called()


def test_lost_ownership_returns_false_without_retry(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(OTHER_OWNER)

    assert harness.run() is False

    assert harness.complete_job.call_count == 1
    assert harness.get_job_state.call_count == 1
    harness.state.wait_until_renewal.assert_not_called()


def test_missing_job_row_returns_false_without_retry(
    harness: Harness,
    caplog: pytest.LogCaptureFixture,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(None)

    with caplog.at_level(logging.ERROR):
        assert harness.run() is False

    # Not re-read: a missing row is a result, not a failed read.
    assert harness.get_job_state.call_count == 1
    harness.sleep.assert_not_called()
    assert "not found during reconciliation" in caplog.text


def test_completion_confirmed_after_local_cancellation(
    harness: Harness,
) -> None:
    # The watchdog cancels while the write's outcome is in doubt.
    harness.complete_job.side_effect = _script(harness.cancelling(transient()))
    harness.get_job_state.side_effect = _script(COMPLETED_OURS)

    assert harness.run() is True


# --- C: write retries -------------------------------------------------


def test_retry_eligible_completion_succeeds_on_next_write(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient(), True)
    harness.get_job_state.side_effect = _script(RUNNING_OURS)

    assert harness.run() is True

    assert harness.complete_job.call_count == 2
    harness.state.wait_until_renewal.assert_called_once_with(
        CONFIG.finalization_retry_delay
    )


def test_retry_eligible_failure_retries_fail_job_only(
    harness: Harness,
) -> None:
    harness.fail_job.side_effect = _script(transient(), True)
    harness.get_job_state.side_effect = _script(RUNNING_OURS)

    assert harness.run(failed=True) is False

    assert harness.fail_job.call_count == 2
    harness.complete_job.assert_not_called()


def test_write_retry_budget_is_exhausted(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(*[transient()] * MAX_ATTEMPTS)
    harness.get_job_state.side_effect = _script(*[RUNNING_OURS] * MAX_ATTEMPTS)

    assert harness.run() is False

    assert harness.complete_job.call_count == MAX_ATTEMPTS
    # No wait for a write that the budget no longer allows.
    assert harness.state.wait_until_renewal.call_count == MAX_ATTEMPTS - 1


def test_last_permitted_write_confirmed_by_reconciliation(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(*[transient()] * MAX_ATTEMPTS)
    harness.get_job_state.side_effect = _script(
        *[RUNNING_OURS] * (MAX_ATTEMPTS - 1), COMPLETED_OURS
    )

    # The write budget is spent, but reading is still allowed.
    assert harness.run() is True

    assert harness.complete_job.call_count == MAX_ATTEMPTS


def test_cancellation_during_retry_wait_prevents_write(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(RUNNING_OURS)
    # Woken by cancel(), as the real wait is.
    harness.state.wait_until_renewal.side_effect = _script(
        harness.cancelling(False)
    )

    assert harness.run() is False

    assert harness.complete_job.call_count == 1


def test_retry_eligible_snapshot_cannot_authorize_write_after_cancellation(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(harness.cancelling(transient()))
    # The row still says we may retry; local safety says no.
    harness.get_job_state.side_effect = _script(RUNNING_OURS)

    assert harness.run() is False

    assert harness.complete_job.call_count == 1
    harness.state.wait_until_renewal.assert_not_called()


# --- D: reconciliation read retries -----------------------------------


def test_transient_read_error_then_confirmed_completion(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(transient(), COMPLETED_OURS)

    assert harness.run() is True

    assert harness.get_job_state.call_count == 2
    harness.sleep.assert_called_once_with(CONFIG.finalization_retry_delay)


def test_repeated_read_errors_exhaust_read_budget(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(*[transient()] * MAX_ATTEMPTS)

    assert harness.run() is False

    assert harness.get_job_state.call_count == MAX_ATTEMPTS
    assert harness.complete_job.call_count == 1


def test_read_failures_never_trigger_another_write(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient(), True)
    harness.get_job_state.side_effect = _script(transient(), RUNNING_OURS)

    assert harness.run() is True

    # The failed read is retried as a read; only a successful
    # RETRY_ELIGIBLE read leads to the second write.
    assert harness.calls(
        "complete_job", "get_job_state", "sleep", "state.wait_until_renewal"
    ) == [
        "complete_job",
        "get_job_state",
        "sleep",
        "get_job_state",
        "state.wait_until_renewal",
        "complete_job",
    ]


def test_nonretryable_read_exception_propagates(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(errors.UndefinedTable())

    with pytest.raises(errors.UndefinedTable):
        harness.run()

    assert harness.complete_job.call_count == 1
    harness.sleep.assert_not_called()


def test_read_counter_resets_for_each_reconciliation_phase(
    harness: Harness,
) -> None:
    # Each phase uses its whole read budget: MAX_ATTEMPTS - 1 errors,
    # then a successful read.
    errors_per_phase = [transient()] * (MAX_ATTEMPTS - 1)
    harness.complete_job.side_effect = _script(transient(), transient())
    harness.get_job_state.side_effect = _script(
        *errors_per_phase,
        RUNNING_OURS,
        *errors_per_phase,
        COMPLETED_OURS,
    )

    assert harness.run() is True

    assert harness.get_job_state.call_count == 2 * MAX_ATTEMPTS


def test_no_sleep_after_final_permitted_read_fails(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(*[transient()] * MAX_ATTEMPTS)

    assert harness.run() is False

    # Between reads only, not after the last one.
    assert harness.sleep.call_count == MAX_ATTEMPTS - 1


# --- E: deadline enforcement ------------------------------------------


def test_deadline_expires_before_acquiring_write_connection(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    # The read uses up the budget and says a retry is allowed.
    harness.get_job_state.side_effect = _script(
        harness.advancing(BUDGET, RUNNING_OURS)
    )

    assert harness.run() is False

    assert harness.complete_job.call_count == 1
    # One write and one read connection; none for a second write.
    assert harness.acquire.call_count == 2
    harness.state.wait_until_renewal.assert_not_called()


def test_deadline_expires_during_write_connection_acquisition(
    harness: Harness,
) -> None:
    harness.acquire.side_effect = _script(harness.advancing(BUDGET, None))

    assert harness.run() is False

    harness.complete_job.assert_not_called()
    harness.get_job_state.assert_not_called()
    harness.release.assert_called_once_with()


def test_deadline_expires_before_reconciliation_begins(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(
        harness.advancing(BUDGET, transient())
    )

    assert harness.run() is False

    harness.get_job_state.assert_not_called()
    assert harness.acquire.call_count == 1


def test_deadline_expires_during_read_connection_acquisition(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.acquire.side_effect = _script(
        None, harness.advancing(BUDGET, None)
    )

    assert harness.run() is False

    harness.get_job_state.assert_not_called()
    assert harness.release.call_count == 2


def test_retry_delay_is_capped_at_remaining_budget(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    # Fails with half a second of the budget left.
    harness.get_job_state.side_effect = _script(
        harness.advancing(BUDGET - 0.5, transient())
    )

    assert harness.run() is False

    harness.sleep.assert_called_once_with(0.5)
    assert harness.get_job_state.call_count == 1


def test_inflight_completion_accepted_after_deadline(harness: Harness) -> None:
    # Started in time, confirmed after the deadline.
    harness.complete_job.side_effect = _script(
        harness.advancing(BUDGET + 5.0, True)
    )

    assert harness.run() is True

    harness.get_job_state.assert_not_called()


# --- F: connection cleanup --------------------------------------------


def test_confirmed_completion_survives_cleanup_error(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(True)
    harness.release.side_effect = _script(transient())

    assert harness.run() is True

    # Not reconciled: the outcome was already known.
    harness.get_job_state.assert_not_called()


def test_confirmed_failure_survives_cleanup_error(harness: Harness) -> None:
    harness.fail_job.side_effect = _script(True)
    harness.release.side_effect = _script(transient())

    assert harness.run(failed=True) is False

    assert harness.fail_job.call_count == 1
    harness.get_job_state.assert_not_called()


def test_snapshot_survives_cleanup_error(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(COMPLETED_OURS)
    harness.release.side_effect = _script(None, transient())

    assert harness.run() is True

    assert harness.get_job_state.call_count == 1


def test_missing_row_snapshot_survives_cleanup_error(
    harness: Harness,
) -> None:
    harness.complete_job.side_effect = _script(transient())
    harness.get_job_state.side_effect = _script(None)
    harness.release.side_effect = _script(None, transient())

    assert harness.run() is False

    # Kept as a missing-row result, not retried as a failed read.
    assert harness.get_job_state.call_count == 1
    harness.sleep.assert_not_called()


def test_nonretryable_cleanup_exception_propagates(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(True)
    harness.release.side_effect = _script(RuntimeError("pool broken"))

    with pytest.raises(RuntimeError, match="pool broken"):
        harness.run()


def test_connections_released_before_retry_waiting(harness: Harness) -> None:
    harness.complete_job.side_effect = _script(transient(), True)
    harness.get_job_state.side_effect = _script(transient(), RUNNING_OURS)

    assert harness.run() is True

    held = 0
    waits = 0
    for name in harness.calls(
        "acquire", "release", "sleep", "state.wait_until_renewal"
    ):
        if name == "acquire":
            held += 1
        elif name == "release":
            held -= 1
        else:
            assert held == 0, f"{name} called while holding a connection"
            waits += 1

    # Both kinds of wait happened: one sleep, one renewal wait.
    assert waits == 2
    assert held == 0
