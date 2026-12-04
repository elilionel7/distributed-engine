import threading
import time
from typing import Optional

from engine.config import WorkerConfig


class AttemptState:
    """
    Shared state for one execution attempt of one claimed job.

    Coordinates the executor, heartbeat and watchdog threads.
    Create a new instance for every attempt; never reuse one.

    Two separate signals:
      ownership_lost: execution is no longer safe. Irreversible.
      stop_event:     normal termination of background threads.
    """

    def __init__(
        self,
        claim_started_at: float,
        config: WorkerConfig,
    ) -> None:
        # One explicit, non-reentrant lock guards the deadline. The
        # condition shares it so the watchdog can sleep and be woken
        # by renewals or cancellation. Never call a method that takes
        # self._lock while already holding it: it would deadlock.
        self._lock = threading.Lock()
        self._condition = threading.Condition(self._lock)

        # Events, so existing code (execute_job's is_set() checks and
        # the heartbeat's stop_event.wait()) keeps working unchanged.
        self.ownership_lost = threading.Event()
        self.stop_event = threading.Event()

        self._safe_window = config.lease_seconds - config.lease_safety_margin

        # Anchor the deadline to the claim request start, not confirmation.
        # Assumes the database calculates the lease from a fresh transaction
        # started no earlier than claim_started_at.
        self._safety_deadline = claim_started_at + self._safe_window

        # A slow claim round trip can use up the whole safe window.
        # No other thread can see this object yet, so setting the
        # event directly needs no lock.
        if time.monotonic() >= self._safety_deadline:
            self.ownership_lost.set()

    def _cancel_locked(self) -> None:
        """
        Mark ownership as lost and wake every condition waiter.

        Caller must already hold self._condition. Idempotent:
        setting an already-set Event is harmless.
        """
        self.ownership_lost.set()
        self._condition.notify_all()

    def cancel(self) -> None:
        """
        Irreversibly signal that execution is no longer safe.

        Does not set stop_event: ownership loss and normal
        termination are independent signals.
        """
        with self._condition:
            self._cancel_locked()

    def _is_safe_locked(self, now: Optional[float] = None) -> bool:
        """
        Safety check for callers that already hold self._condition.

        Cancels the attempt if the safety deadline has passed.
        Pass now to evaluate several deadlines at one instant;
        otherwise the current monotonic time is read.
        """
        if self.ownership_lost.is_set():
            return False

        # Checked before the deadline: after a normal stop, an
        # expired deadline must not be recorded as ownership loss.
        if self.stop_event.is_set():
            return False

        if now is None:
            now = time.monotonic()

        if now >= self._safety_deadline:
            self._cancel_locked()
            return False

        return True

    def is_safe(self) -> bool:
        """
        Return True only if execution may continue right now.

        A snapshot: it cannot guarantee ownership for the duration
        of a later operation. Database fencing is still required.
        If the safety deadline has passed, this also cancels the
        attempt and wakes waiters.
        """
        with self._condition:
            return self._is_safe_locked()

    def stop(self) -> None:
        """
        Signal normal termination of background threads.

        Leaves ownership_lost unchanged: stopping is not a
        cancellation. It does not mean the job succeeded; only
        PostgreSQL confirms completion.
        """
        with self._condition:
            self.stop_event.set()
            self._condition.notify_all()

    def confirm_renewal(self, renewal_started_at: float) -> bool:
        """
        Extend the safety deadline after PostgreSQL confirmed a renewal.

        renewal_started_at is the monotonic time the renewal request
        began, for the same reason the claim is anchored to its start.
        Returns False if the attempt is no longer safe; the caller
        must stop renewing.
        """
        with self._condition:
            # One clock reading for the whole decision, so both
            # deadlines are judged at the same logical instant. This
            # is a consistent decision point, not a real-time
            # guarantee: the thread can still be suspended after it.
            now = time.monotonic()

            # Covers cancelled, stopped, and an existing deadline that
            # already passed (late confirmation). A confirmed renewal
            # cannot undo a local expiry: cancellation is irreversible.
            if not self._is_safe_locked(now):
                return False

            new_deadline = renewal_started_at + self._safe_window

            # The renewal itself took longer than the safe window.
            if now >= new_deadline:
                self._cancel_locked()
                return False

            # Never shorten the deadline: a renewal with an older
            # start time must not undo a later confirmed one.
            if new_deadline > self._safety_deadline:
                self._safety_deadline = new_deadline
                self._condition.notify_all()

            return True

    def wait_for_deadline(self) -> None:
        """
        Block the watchdog until the attempt is stopped or cancelled.

        Cancels the attempt if the safety deadline passes first.
        """
        with self._condition:
            # Re-evaluated on every wakeup: renewal, cancel, stop,
            # timeout or spurious. _is_safe_locked() performs the
            # expiry cancellation itself.
            while self._is_safe_locked():
                remaining = self._safety_deadline - time.monotonic()

                # Releases the lock while waiting so confirm_renewal()
                # can extend the deadline. A remaining <= 0 does not
                # block; the next loop check then cancels.
                self._condition.wait(timeout=remaining)

    def wait_until_renewal(self, delay: float) -> bool:
        """
        Wait until the requested renewal delay has elapsed.

        Return True if renewal may proceed.
        Return False if the attempt is stopped, cancelled,
        or has reached its safety deadline.

        Wakes early on stop() or cancellation. True is a snapshot
        of local safety, not a guarantee that ownership holds for
        the renewal that follows.
        """
        # Computed once, before taking the lock, so lock contention
        # and wakeups never extend the requested delay.
        renewal_deadline = time.monotonic() + delay

        with self._condition:
            while True:
                # One clock reading per iteration.
                now = time.monotonic()

                # Safety first: if both deadlines are reached at the
                # same instant, safety wins and we return False.
                if not self._is_safe_locked(now):
                    return False

                if now >= renewal_deadline:
                    return True

                # Never sleep past the safety deadline. Recalculate the
                # wait on every wakeup without resetting the original
                # renewal deadline. A lease extension may increase the
                # remaining safe waiting time.
                remaining = min(renewal_deadline, self._safety_deadline) - now
                self._condition.wait(timeout=remaining)