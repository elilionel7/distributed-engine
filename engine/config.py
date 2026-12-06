import math
from dataclasses import dataclass, field

# PostgreSQL's maximum for statement_timeout and lock_timeout (INT_MAX ms).
_POSTGRES_MAX_TIMEOUT_MS = 2_147_483_647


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

    # Shared budget for joining an attempt's background threads
    # after it ends. Independent of shutdown_grace_period.
    thread_cleanup_timeout: float = 5.0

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
            "thread_cleanup_timeout",
        ):
            _require_positive(name, getattr(self, name))

        _require_non_negative_int(
            "finalization_max_retries", self.finalization_max_retries
        )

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


@dataclass(frozen=True)
class PoolConfig:
    """
    Settings for one database connection pool.

    Defaults are for the general pool. The heartbeat pool
    overrides them with smaller, more aggressive values.

    All timeouts are in seconds. statement_timeout and
    lock_timeout are converted to whole milliseconds when they
    are applied to PostgreSQL connections.

    These are proposed defaults and have not been benchmarked.
    """

    # Pool size
    min_size: int = 1
    max_size: int = 2

    # Client-side waits
    acquire_timeout: float = 5.0  # waiting for a free connection from the pool
    connect_timeout: int = 5  # opening a new connection (libpq: whole seconds)

    # Server-side limits, enforced by PostgreSQL per statement
    statement_timeout: float = 10.0
    lock_timeout: float = 3.0

    def __post_init__(self) -> None:
        # 0 is valid: a pool may open connections on demand.
        _require_non_negative_int("min_size", self.min_size)

        # 0 is invalid: the pool must be able to hand out a connection.
        _require_non_negative_int("max_size", self.max_size)
        if self.max_size == 0:
            raise ValueError("max_size must be >= 1, got 0")

        # libpq enforces a minimum positive connection timeout
        # of 2 seconds. Zero disables the timeout.
        _require_non_negative_int("connect_timeout", self.connect_timeout)
        if self.connect_timeout < 2:
            raise ValueError(
                f"connect_timeout must be >= 2, got {self.connect_timeout!r}"
            )

        for name in ("acquire_timeout", "statement_timeout", "lock_timeout"):
            _require_positive(name, getattr(self, name))

        if self.min_size > self.max_size:
            raise ValueError(
                "min_size must not exceed max_size "
                f"(got min={self.min_size}, max={self.max_size})"
            )

        for name in ("statement_timeout", "lock_timeout"):
            seconds = getattr(self, name)

            # Upper bound is checked in seconds, before any conversion.
            # Converting first would let a huge finite value such as
            # 1e308 reach round(inf), which raises OverflowError
            # instead of ValueError.
            if seconds > _POSTGRES_MAX_TIMEOUT_MS / 1000:
                raise ValueError(
                    f"{name} must not exceed PostgreSQL's limit of "
                    f"{_POSTGRES_MAX_TIMEOUT_MS} ms, "
                    f"got {seconds!r} seconds"
                )

            # Now safe to round. PostgreSQL treats 0 as "no timeout",
            # so a tiny positive value that rounds to 0 ms would
            # silently disable it.
            if _to_milliseconds(seconds) < 1:
                raise ValueError(
                    f"{name} must be at least 1 ms after conversion, "
                    f"got {seconds!r} seconds"
                )

        # Engine policy, not a PostgreSQL rule: lock waits should
        # time out before the overall statement limit. Compared in
        # milliseconds because that is what PostgreSQL receives.
        if self.lock_timeout_ms >= self.statement_timeout_ms:
            raise ValueError(
                "lock_timeout must be less than statement_timeout "
                "after conversion to milliseconds "
                f"(got lock={self.lock_timeout_ms} ms, "
                f"statement={self.statement_timeout_ms} ms)"
            )

    @property
    def statement_timeout_ms(self) -> int:
        return _to_milliseconds(self.statement_timeout)

    @property
    def lock_timeout_ms(self) -> int:
        return _to_milliseconds(self.lock_timeout)

def _default_heartbeat_pool() -> PoolConfig:
    # Smaller and more aggressive than the general pool.
    # Shorter timeouts preserve time for renewal retries
    # before the lease safety deadline.
    return PoolConfig(
        min_size=1,
        max_size=1,
        acquire_timeout=2.0,
        connect_timeout=3,
        statement_timeout=3.0,
        lock_timeout=1.0,
    )


@dataclass(frozen=True)
class DatabaseConfig:
    """
    Database settings for one worker process.

    general:   pool for claim, complete, fail and recovery queries.
    heartbeat: pool reserved for lease renewal, isolated from
           general pool connection contention.
    startup_timeout is how long the worker waits for both pools
    to become ready before giving up. It is a proposed default
    and has not been benchmarked.
    """

    # General pool configuration
    general: PoolConfig = field(default_factory=PoolConfig)

    # Heartbeat pool configuration
    heartbeat: PoolConfig = field(default_factory=_default_heartbeat_pool)

    # Startup timeout
    startup_timeout: float = 10.0

    def __post_init__(self) -> None:
        for name in ("general", "heartbeat"):
            pool = getattr(self, name)

            if not isinstance(pool, PoolConfig):
                raise ValueError(
                    f"{name} must be a PoolConfig, got {type(pool).__name__}"
                )

            # PoolConfig allows min_size=0 for on-demand pools. The
            # worker does not: startup must open a real connection
            # in each pool before claiming jobs, or "ready" proves
            # nothing.
            if pool.min_size < 1:
                raise ValueError(
                    f"{name}.min_size must be >= 1 so startup can confirm "
                    f"a working connection, got {pool.min_size}"
                )

        _require_positive("startup_timeout", self.startup_timeout)

def _to_milliseconds(seconds: float) -> int:
    # round() rather than int(): float multiplication can land just
    # below a whole number (1.005 * 1000 == 1004.999...).
    # Exact halves round to even (0.0025 -> 2 ms).
    return round(seconds * 1000)


def _require_positive(name: str, value: object) -> None:
    # bool is a subclass of int, so reject it explicitly.
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number, got {type(value).__name__}")

    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a positive finite number, got {value!r}")


def _require_non_negative_int(name: str, value: object) -> None:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an int, got {type(value).__name__}")

    if value < 0:
        raise ValueError(f"{name} must be >= 0, got {value!r}")
