import queue
import threading
import time
from contextlib import contextmanager
from typing import Callable, Generator, Optional
from unittest.mock import MagicMock, patch

import pytest

from engine.config import WorkerConfig
from engine.workers.attempt_state import AttemptState


# Default config: lease_seconds=30, lease_safety_margin=5,
# so the safe window is 25 seconds.
CLOCK = "engine.workers.attempt_state.time.monotonic"


# --- Initialization ---------------------------------------------------


def test_initial_state_is_safe() -> None:
    with patch(CLOCK, return_value=104.0):
        state = AttemptState(100.0, WorkerConfig())

        assert state.is_safe()

    assert not state.ownership_lost.is_set()
    assert not state.stop_event.is_set()


def test_initial_deadline_uses_claim_start() -> None:
    # Claim started at 100, confirmed at 104. Deadline must be
    # 100 + 25 = 125, not 104 + 25 = 129.
    with patch(CLOCK, return_value=104.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 124.999
        assert state.is_safe()

        clock.return_value = 125.0
        assert not state.is_safe()

    assert state.ownership_lost.is_set()


def test_initial_deadline_uses_custom_config() -> None:
    # Safe window = 60 - 10 = 50, so the deadline is 150.
    config = WorkerConfig(lease_seconds=60.0, lease_safety_margin=10.0)

    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, config)

        clock.return_value = 149.999
        assert state.is_safe()

        clock.return_value = 150.0
        assert not state.is_safe()

    assert state.ownership_lost.is_set()


def test_initial_expired_deadline_cancels() -> None:
    # The claim round trip used up the whole safe window.
    with patch(CLOCK, return_value=126.0):
        state = AttemptState(100.0, WorkerConfig())

        # Asserted before is_safe(): it would also detect the expiry
        # and set ownership_lost, hiding a missing constructor check.
        assert state.ownership_lost.is_set()
        assert not state.stop_event.is_set()

        assert not state.is_safe()


def test_initial_exact_deadline_cancels() -> None:
    # Reaching the deadline exactly counts as expired.
    with patch(CLOCK, return_value=125.0):
        state = AttemptState(100.0, WorkerConfig())

    assert state.ownership_lost.is_set()


# --- cancel() ---------------------------------------------------------


def test_cancel_marks_ownership_lost() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())

        state.cancel()

    assert state.ownership_lost.is_set()
    assert not state.stop_event.is_set()


def test_cancel_is_idempotent() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())

        state.cancel()
        state.cancel()

        assert not state.is_safe()

    assert state.ownership_lost.is_set()
    assert not state.stop_event.is_set()


# --- is_safe() --------------------------------------------------------


def test_is_safe_cancels_on_expiry() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        assert not state.ownership_lost.is_set()

        clock.return_value = 125.0
        assert not state.is_safe()

    # Expiry is recorded permanently, not just reported.
    assert state.ownership_lost.is_set()
    assert not state.stop_event.is_set()


def test_is_safe_rejects_cancelled_attempt() -> None:
    # Well inside the deadline: only the cancellation makes it unsafe.
    with patch(CLOCK, return_value=110.0):
        state = AttemptState(100.0, WorkerConfig())
        state.cancel()

        assert not state.is_safe()


# --- stop() -----------------------------------------------------------


@pytest.mark.parametrize(
    "already_cancelled",
    [False, True],
    ids=["active", "already-cancelled"],
)
def test_stop_preserves_ownership_state(already_cancelled: bool) -> None:
    # stop() must neither introduce nor clear cancellation.
    with patch(CLOCK, return_value=110.0):
        state = AttemptState(100.0, WorkerConfig())

        if already_cancelled:
            state.cancel()

        state.stop()

        assert not state.is_safe()

    assert state.stop_event.is_set()
    assert state.ownership_lost.is_set() == already_cancelled


def test_stop_is_idempotent() -> None:
    with patch(CLOCK, return_value=110.0):
        state = AttemptState(100.0, WorkerConfig())

        state.stop()
        state.stop()

        assert not state.is_safe()

    assert state.stop_event.is_set()
    assert not state.ownership_lost.is_set()


def test_stopped_attempt_does_not_cancel_on_expiry() -> None:
    with patch(CLOCK, return_value=110.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        state.stop()

        # Deadline passes after the normal stop.
        clock.return_value = 130.0
        assert not state.is_safe()

    assert state.stop_event.is_set()
    assert not state.ownership_lost.is_set()


# --- confirm_renewal() ------------------------------------------------
# Claim started at 100, so the initial deadline is 125.


def test_confirm_renewal_extends_deadline() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 112.0
        assert state.confirm_renewal(110.0)

        # Past the old deadline (125), inside the new one (135).
        clock.return_value = 130.0
        assert state.is_safe()

    assert not state.ownership_lost.is_set()


def test_renewal_deadline_uses_request_start() -> None:
    # Slow but safe: started at 110, confirmed at 124. The deadline
    # must be 110 + 25 = 135, not 124 + 25 = 149.
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 124.0
        assert state.confirm_renewal(110.0)

        clock.return_value = 134.999
        assert state.is_safe()

        clock.return_value = 135.0
        assert not state.is_safe()

    assert state.ownership_lost.is_set()


def test_confirm_renewal_rejects_cancelled_attempt() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        state.cancel()

        # A valid renewal cannot reverse cancellation.
        clock.return_value = 112.0
        assert not state.confirm_renewal(110.0)

        assert state.ownership_lost.is_set()
        assert not state.is_safe()


def test_confirm_renewal_rejects_stopped_attempt() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        state.stop()

        clock.return_value = 112.0
        assert not state.confirm_renewal(110.0)

        assert not state.is_safe()

    # Rejected, but a stop is still not a cancellation.
    assert state.stop_event.is_set()
    assert not state.ownership_lost.is_set()


def test_confirm_renewal_rejects_late_confirmation() -> None:
    # The database renewed the lease, but the local deadline (125)
    # had already passed when confirmation arrived at 126.
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 126.0
        assert not state.confirm_renewal(110.0)

        # Checked before is_safe(), which would also cancel.
        assert state.ownership_lost.is_set()
        assert not state.is_safe()


def test_confirm_renewal_rejects_exact_deadline() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 125.0
        assert not state.confirm_renewal(110.0)

        assert state.ownership_lost.is_set()
        assert not state.is_safe()


def test_confirm_renewal_rejects_expired_candidate() -> None:
    # Old deadline (125) still valid at 116, but the candidate
    # 90 + 25 = 115 has already passed. Defensive: not expected
    # in normal sequential heartbeat execution.
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 116.0
        assert not state.confirm_renewal(90.0)

        assert state.ownership_lost.is_set()
        assert not state.is_safe()


def test_confirm_renewal_never_shortens_deadline() -> None:
    # Candidate 95 + 25 = 120 is valid at 110 but earlier than the
    # current deadline (125), which must be kept. Defensive case.
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        clock.return_value = 110.0
        assert state.confirm_renewal(95.0)

        clock.return_value = 124.999
        assert state.is_safe()

        clock.return_value = 125.0
        assert not state.is_safe()

    assert state.ownership_lost.is_set()


# --- wait_for_deadline(): watchdog and concurrency --------------------
#
# The clock is mocked, so advancing it does not wake a real waiter.
# Tests advance the clock and notify while holding the condition,
# which is what a renewal or cancellation would do.

# Bound on every cross-thread wait, so a deadlock fails the test
# instead of hanging the suite.
THREAD_TIMEOUT = 2.0

WaitEntries = queue.Queue[Optional[float]]


@contextmanager
def _running_waiter(
    state: AttemptState,
    target: Callable[[], None],
) -> Generator[tuple[threading.Thread, WaitEntries], None, None]:
    """
    Run target in a daemon thread and record each time it enters
    Condition.wait().

    target is wait_for_deadline() or a wrapper around
    wait_until_renewal(). The real wait still runs, so the lock is
    released and reacquired exactly as in production. On exit the
    attempt is stopped and the thread joined, even if the test failed.
    """
    entered: WaitEntries = queue.Queue()
    original_wait = state._condition.wait

    def observed_wait(timeout: Optional[float] = None) -> bool:
        entered.put(timeout)
        return original_wait(timeout=timeout)

    with patch.object(state._condition, "wait", side_effect=observed_wait):
        # daemon: a broken implementation cannot keep pytest alive.
        waiter = threading.Thread(target=target, daemon=True)
        waiter.start()

        try:
            yield waiter, entered
        finally:
            state.stop()
            waiter.join(timeout=THREAD_TIMEOUT)


def _await_wait(entered: WaitEntries) -> Optional[float]:
    """
    Block until the waiter enters Condition.wait() once more.

    Returns the timeout it is waiting with.
    """
    try:
        return entered.get(timeout=THREAD_TIMEOUT)
    except queue.Empty:
        pytest.fail("waiter did not reach Condition.wait()")


def _advance_and_notify(
    state: AttemptState,
    clock: MagicMock,
    now: float,
) -> None:
    """Move the mocked clock and wake the watchdog to re-evaluate."""
    # Taking the lock guarantees the watchdog is inside wait(): it only
    # releases the lock there, so the notify cannot be lost.
    with state._condition:
        clock.return_value = now
        state._condition.notify_all()


def _assert_exits(watchdog: threading.Thread) -> None:
    watchdog.join(timeout=THREAD_TIMEOUT)
    assert not watchdog.is_alive()


def test_watchdog_cancels_on_deadline() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            _await_wait(entered)

            _advance_and_notify(state, clock, 125.0)

            _assert_exits(watchdog)
            # Checked before cleanup's stop(): the watchdog itself
            # recorded the expiry.
            assert state.ownership_lost.is_set()
            assert not state.stop_event.is_set()


def test_watchdog_cancels_without_notification() -> None:
    # Real clock, no notify: the watchdog must wake on its own timeout.
    # This is what protects the attempt when the heartbeat thread is
    # blocked and nothing else will wake the watchdog.
    # Safe window = 0.3 - 0.1 = 0.2 seconds.
    config = WorkerConfig(
        lease_seconds=0.3,
        lease_safety_margin=0.1,
        heartbeat_interval=0.05,
        heartbeat_retry_delay=0.05,
    )
    started = time.monotonic()
    state = AttemptState(started, config)

    watchdog = threading.Thread(target=state.wait_for_deadline, daemon=True)
    watchdog.start()

    try:
        _assert_exits(watchdog)

        assert time.monotonic() - started >= 0.2
        assert state.ownership_lost.is_set()
        assert not state.stop_event.is_set()
    finally:
        state.stop()
        watchdog.join(timeout=THREAD_TIMEOUT)


def test_watchdog_exits_on_cancel() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            _await_wait(entered)

            state.cancel()

            _assert_exits(watchdog)
            assert state.ownership_lost.is_set()
            assert not state.stop_event.is_set()


def test_watchdog_exits_on_stop() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            _await_wait(entered)

            state.stop()

            _assert_exits(watchdog)
            assert state.stop_event.is_set()
            assert not state.ownership_lost.is_set()


def test_watchdog_respects_renewed_deadline() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            # now=100, deadline=125
            assert _await_wait(entered) == pytest.approx(25.0)

            # Renewal started at 110, confirmed at 112: deadline 135.
            # confirm_renewal() notifies; the watchdog waits again.
            clock.return_value = 112.0
            assert state.confirm_renewal(110.0)
            assert _await_wait(entered) == pytest.approx(23.0)

            # The original deadline passes without cancellation.
            _advance_and_notify(state, clock, 125.0)
            assert _await_wait(entered) == pytest.approx(10.0)
            assert watchdog.is_alive()
            assert not state.ownership_lost.is_set()

            # The renewed deadline does cancel.
            _advance_and_notify(state, clock, 135.0)
            _assert_exits(watchdog)
            assert state.ownership_lost.is_set()


def test_watchdog_handles_spurious_wakeup() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            _await_wait(entered)

            # Woken with nothing changed: must re-check and wait again.
            _advance_and_notify(state, clock, 100.0)
            _await_wait(entered)

            assert watchdog.is_alive()
            assert not state.ownership_lost.is_set()
            assert not state.stop_event.is_set()


def test_late_renewal_cannot_revive_cancelled_attempt() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())

        with _running_waiter(state, state.wait_for_deadline) as (watchdog, entered):
            _await_wait(entered)

            _advance_and_notify(state, clock, 126.0)
            _assert_exits(watchdog)
            assert state.ownership_lost.is_set()

            # PostgreSQL confirms a renewal that started at 110,
            # but the watchdog has already cancelled the attempt.
            assert not state.confirm_renewal(110.0)
            assert state.ownership_lost.is_set()
            assert not state.is_safe()


# --- wait_until_renewal() ---------------------------------------------
# Claim started at 100, so the safety deadline is 125.


def _renewal_target(
    state: AttemptState,
    delay: float,
) -> tuple[Callable[[], None], queue.Queue[bool]]:
    """
    Wrap wait_until_renewal() for a thread and capture its result.

    threading.Thread discards its target's return value, so the
    result is put on a queue for the test to read after the join.
    """
    results: queue.Queue[bool] = queue.Queue()

    def target() -> None:
        results.put(state.wait_until_renewal(delay))

    return target, results


def _result(results: queue.Queue[bool]) -> bool:
    return results.get(timeout=THREAD_TIMEOUT)


def test_wait_until_renewal_returns_true_after_delay() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 10.0)

        with _running_waiter(state, target) as (waiter, entered):
            assert _await_wait(entered) == pytest.approx(10.0)

            _advance_and_notify(state, clock, 110.0)

            _assert_exits(waiter)
            assert _result(results) is True
            assert not state.ownership_lost.is_set()
            assert not state.stop_event.is_set()


def test_wait_until_renewal_rejects_cancelled_attempt() -> None:
    # Already cancelled: returns at once, no thread needed.
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())
        state.cancel()

        assert state.wait_until_renewal(10.0) is False

    assert state.ownership_lost.is_set()


def test_wait_until_renewal_rejects_stopped_attempt() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())
        state.stop()

        assert state.wait_until_renewal(10.0) is False

    assert not state.ownership_lost.is_set()


def test_wait_until_renewal_wakes_on_cancel() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 10.0)

        with _running_waiter(state, target) as (waiter, entered):
            _await_wait(entered)

            state.cancel()

            _assert_exits(waiter)
            assert _result(results) is False
            assert state.ownership_lost.is_set()
            assert not state.stop_event.is_set()


def test_wait_until_renewal_wakes_on_stop() -> None:
    with patch(CLOCK, return_value=100.0):
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 10.0)

        with _running_waiter(state, target) as (waiter, entered):
            _await_wait(entered)

            state.stop()

            _assert_exits(waiter)
            assert _result(results) is False
            assert not state.ownership_lost.is_set()


def test_wait_until_renewal_respects_safety_deadline() -> None:
    # Requested delay ends at 130, but the safety deadline is 125:
    # the wait is capped at 25 seconds and then cancels.
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 30.0)

        with _running_waiter(state, target) as (waiter, entered):
            assert _await_wait(entered) == pytest.approx(25.0)

            _advance_and_notify(state, clock, 125.0)

            _assert_exits(waiter)
            assert _result(results) is False
            # Detected by the heartbeat's own wait, with no watchdog.
            assert state.ownership_lost.is_set()


def test_wait_until_renewal_prioritizes_safety_at_equal_deadlines() -> None:
    # At 115, a 10-second delay ends at 125: the safety deadline.
    with patch(CLOCK, return_value=115.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 10.0)

        with _running_waiter(state, target) as (waiter, entered):
            assert _await_wait(entered) == pytest.approx(10.0)

            _advance_and_notify(state, clock, 125.0)

            _assert_exits(waiter)
            assert _result(results) is False
            assert state.ownership_lost.is_set()


def test_wait_until_renewal_handles_spurious_wakeup() -> None:
    with patch(CLOCK, return_value=100.0) as clock:
        state = AttemptState(100.0, WorkerConfig())
        target, results = _renewal_target(state, 10.0)

        with _running_waiter(state, target) as (waiter, entered):
            assert _await_wait(entered) == pytest.approx(10.0)

            # Woken early: the remaining wait shrinks; it is not reset.
            _advance_and_notify(state, clock, 104.0)
            assert _await_wait(entered) == pytest.approx(6.0)

            _advance_and_notify(state, clock, 110.0)

            _assert_exits(waiter)
            assert _result(results) is True
            assert not state.ownership_lost.is_set()
