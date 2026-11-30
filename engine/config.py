import math
from dataclasses import dataclass


@dataclass(frozen=True)
class WorkerConfig:
    """
    Timing and retry settings for a worker process.

    Frozen so the settings can't change while the worker is running.
    __post_init__ checks that the values are consistent with each other,
    so an invalid config fails at startup rather than mid-job.
    """

    # Lease ownership and renewal
    lease_seconds: float = 30.0
    heartbeat_interval: float = 10.0
    lease_safety_margin: float = 5.0
    heartbeat_retry_delay: float = 2.0

    # How often expired leases are swept back to PENDING
    recovery_interval: float = 10.0

    # Backoff when no PENDING job is available
    poll_initial_delay: float = 1.0
    poll_max_delay: float = 10.0

    # Retrying the complete/fail update after a job runs
    finalization_max_retries: int = 3
    finalization_timeout: float = 15.0
    finalization_retry_delay: float = 1.0

    # How long a running job gets to finish after a shutdown signal
    shutdown_grace_period: float = 60.0

    def __post_init__(self) -> None:
        for name in (
            "lease_seconds",
            "heartbeat_interval",
            "lease_safety_margin",
            "heartbeat_retry_delay",
            "recovery_interval",
            "poll_initial_delay",
            "poll_max_delay",
            "finalization_timeout",
            "finalization_retry_delay",
            "shutdown_grace_period",
        ):
            self._require_positive(name)

        self._require_non_negative_int("finalization_max_retries")

        if self.lease_safety_margin >= self.lease_seconds:
            raise ValueError(
                "lease_safety_margin must be less than lease_seconds "
                f"(got margin={self.lease_safety_margin}, "
                f"lease={self.lease_seconds})"
            )

        safe_window = self.lease_seconds - self.lease_safety_margin

        if self.heartbeat_interval >= safe_window:
            raise ValueError(
                "heartbeat_interval must be less than "
                "lease_seconds - lease_safety_margin "
                f"(got interval={self.heartbeat_interval}, "
                f"safe window={safe_window})"
            )

        # Reserve nominal time for a heartbeat retry,
        # excluding database latency and scheduling delays.
        # This is a conservative policy, not a safety guarantee:
        # whether a retry is safe is decided at runtime against
        # the monotonic safety deadline.

        if self.heartbeat_interval + self.heartbeat_retry_delay >= safe_window:
            raise ValueError(
                "heartbeat_interval + heartbeat_retry_delay must be "
                "less than lease_seconds - lease_safety_margin "
                f"(got {self.heartbeat_interval} + "
                f"{self.heartbeat_retry_delay}, "
                f"safe window={safe_window})"
            )

        if self.poll_initial_delay > self.poll_max_delay:
            raise ValueError(
                "poll_initial_delay must not exceed poll_max_delay "
                f"(got initial={self.poll_initial_delay}, "
                f"max={self.poll_max_delay})"
            )

    def _require_positive(self, name) -> None:
        value = getattr(self, name)

        # bool is a subclass of int, so reject it explicitly.
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"{name} must be a number, got {type(value).__name__}")

        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"{name} must be a positive finite number, got {value!r}")

    def _require_non_negative_int(self, name) -> None:
        value = getattr(self, name)

        if isinstance(value, bool) or not isinstance(value, int):
            raise ValueError(f"{name} must be an int, got {type(value).__name__}")

        if value < 0:
            raise ValueError(f"{name} must be >= 0, got {value!r}")
