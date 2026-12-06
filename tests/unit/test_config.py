import math
import re
from dataclasses import FrozenInstanceError

import pytest

from engine.config import DatabaseConfig, PoolConfig, WorkerConfig


DURATION_FIELDS = [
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
]

POOL_DURATION_FIELDS = (
    "acquire_timeout",
    "statement_timeout",
    "lock_timeout",
)

# --- Valid configurations ---------------------------------------------


def test_default_config_is_valid():
    config = WorkerConfig()

    assert config.lease_seconds == 30.0
    assert config.heartbeat_interval == 10.0
    assert config.lease_safety_margin == 5.0
    assert config.heartbeat_retry_delay == 2.0

    assert config.recovery_interval == 10.0

    assert config.poll_initial_delay == 1.0
    assert config.poll_max_delay == 10.0

    assert config.finalization_max_retries == 3
    assert config.finalization_timeout == 15.0
    assert config.finalization_retry_delay == 1.0

    assert config.shutdown_grace_period == 60.0
    assert config.thread_cleanup_timeout == 5.0

def test_custom_config_is_valid() -> None:
    default_config = WorkerConfig()

    config = WorkerConfig(
        lease_seconds=60,
        heartbeat_interval=15.0,
        lease_safety_margin=10.0,
        heartbeat_retry_delay=3.0,
        poll_initial_delay=0.5,
        poll_max_delay=5.0,
        finalization_max_retries=5,
        thread_cleanup_timeout=8.0,
    )

    # Verify overridden values
    assert config.lease_seconds == 60
    assert config.heartbeat_interval == 15.0
    assert config.lease_safety_margin == 10.0
    assert config.heartbeat_retry_delay == 3.0
    assert config.poll_initial_delay == 0.5
    assert config.poll_max_delay == 5.0
    assert config.finalization_max_retries == 5
    assert config.thread_cleanup_timeout == 8.0

    # Verify unspecified fields retain their defaults
    assert config.recovery_interval == 10.0
    assert config.finalization_timeout == 15.0

    # Verify instance independence
    assert default_config.lease_seconds == 30.0
    assert default_config.heartbeat_interval == 10.0
    assert default_config.finalization_max_retries == 3

def test_zero_finalization_retries_is_valid() -> None:
    config = WorkerConfig(finalization_max_retries=0)

    assert config.finalization_max_retries == 0


def test_equal_initial_and_max_poll_delay_is_valid() -> None:
    config = WorkerConfig(
        poll_initial_delay=5.0,
        poll_max_delay=5.0,
    )

    assert config.poll_initial_delay == 5.0
    assert config.poll_max_delay == 5.0

# --- Invalid individual values ----------------------------------------


@pytest.mark.parametrize("field", DURATION_FIELDS)
@pytest.mark.parametrize(
    "value",
    [0, 0.0, -1.0, math.nan, math.inf, -math.inf],
    ids=["zero-int", "zero-float", "negative", "nan", "inf", "-inf"],
)
def test_invalid_duration_is_rejected(field: str, value: float) -> None:
    with pytest.raises(ValueError, match=field):
        WorkerConfig(**{field: value})


@pytest.mark.parametrize("field", DURATION_FIELDS)
@pytest.mark.parametrize(
    "value",
    [True, False, "30", "invalid", None, [], {}],
    ids=[
        "true",
        "false",
        "numeric-string",
        "invalid-string",
        "none",
        "list",
        "dict",
    ],
)
def test_invalid_duration_type_is_rejected(
    field: str, value: object
) -> None:
    with pytest.raises(ValueError, match=field):
        WorkerConfig(**{field: value})


@pytest.mark.parametrize(
    "value",
    [-1, 2.5, 1.0, True, False, "3", None],
    ids=[
        "negative",
        "fractional",
        "float-whole",
        "true",
        "false",
        "string",
        "none",
    ],
)
def test_invalid_finalization_max_retries_is_rejected(
    value: object,
) -> None:
    with pytest.raises(ValueError, match="finalization_max_retries"):
        WorkerConfig(finalization_max_retries=value)


# --- Invalid relationships --------------------------------------------


@pytest.mark.parametrize("margin", [30.0, 40.0], ids=["equal", "exceeds"])
def test_invalid_safety_margin_is_rejected(margin: float) -> None:
    with pytest.raises(
        ValueError,
        match="lease_safety_margin must be less than lease_seconds",
    ):
        WorkerConfig(lease_seconds=30.0, lease_safety_margin=margin)


@pytest.mark.parametrize("interval", [25.0, 28.0], ids=["equal", "exceeds"])
def test_invalid_heartbeat_interval_is_rejected(interval: float) -> None:
    # safe window = 30 - 5 = 25
    with pytest.raises(
        ValueError,
        match="heartbeat_interval must be less than",
    ):
        WorkerConfig(
            lease_seconds=30.0,
            lease_safety_margin=5.0,
            heartbeat_interval=interval,
        )


@pytest.mark.parametrize(
    ("interval", "retry_delay"),
    [(23.0, 2.0), (20.0, 10.0)],
    ids=["equal", "exceeds"],
)
def test_invalid_heartbeat_retry_delay_is_rejected(
    interval: float,
    retry_delay: float,
) -> None:
    # safe window = 30 - 5 = 25
    with pytest.raises(
        ValueError,
        match=re.escape("heartbeat_interval + heartbeat_retry_delay"),
    ):
        WorkerConfig(
            lease_seconds=30.0,
            lease_safety_margin=5.0,
            heartbeat_interval=interval,
            heartbeat_retry_delay=retry_delay,
        )


def test_invalid_poll_initial_delay_is_rejected() -> None:
    with pytest.raises(
        ValueError,
        match="poll_initial_delay must not exceed poll_max_delay",
    ):
        WorkerConfig(poll_initial_delay=11.0, poll_max_delay=10.0)


# --- Immutability -----------------------------------------------------


def test_config_is_immutable() -> None:
    config = WorkerConfig()

    with pytest.raises(FrozenInstanceError):
        config.lease_seconds = 60.0  # type: ignore[misc]

    assert config.lease_seconds == 30.0


# --- PoolConfig: valid configurations ---------------------------------


def test_pool_config_defaults() -> None:
    config = PoolConfig()

    assert config.min_size == 1
    assert config.max_size == 2
    assert config.acquire_timeout == 5.0
    assert config.connect_timeout == 5
    assert config.statement_timeout == 10.0
    assert config.lock_timeout == 3.0


def test_pool_config_custom_values() -> None:
    # Heartbeat pool settings
    config = PoolConfig(
        min_size=1,
        max_size=1,
        acquire_timeout=2.0,
        connect_timeout=3,
        statement_timeout=3.0,
        lock_timeout=1.0,
    )

    assert config.min_size == 1
    assert config.max_size == 1
    assert config.acquire_timeout == 2.0
    assert config.connect_timeout == 3
    assert config.statement_timeout == 3.0
    assert config.lock_timeout == 1.0


def test_pool_config_allows_zero_min_size() -> None:
    config = PoolConfig(min_size=0)

    assert config.min_size == 0


def test_pool_config_allows_fixed_size() -> None:
    config = PoolConfig(min_size=1, max_size=1)

    assert config.min_size == config.max_size == 1


@pytest.mark.parametrize(
    "seconds, expected_ms",
    [
        (3.0, 3000),
        (1.005, 1005),
        (0.0012, 1),
        (0.0018, 2),
        (0.0025, 2),
    ],
)
def test_pool_config_timeout_conversion(
    seconds: float,
    expected_ms: int,
) -> None:
    # The conversion is tested through lock_timeout because the
    # statement timeout must stay larger after conversion.
    config = PoolConfig(lock_timeout=seconds, statement_timeout=10.0)

    assert config.lock_timeout_ms == expected_ms
    assert config.statement_timeout_ms == 10_000


def test_pool_config_is_immutable() -> None:
    config = PoolConfig()

    with pytest.raises(FrozenInstanceError):
        config.max_size = 10  # type: ignore[misc]

    assert config.max_size == 2

# --- PoolConfig: invalid individual values ----------------------------


@pytest.mark.parametrize(
    "value",
    [-1, 1.5, 1.0, True, False, "1", None],
    ids=[
        "negative",
        "fractional",
        "float-whole",
        "true",
        "false",
        "string",
        "none",
    ],
)
def test_pool_config_rejects_invalid_min_size(value: object) -> None:
    with pytest.raises(ValueError, match="^min_size "):
        PoolConfig(min_size=value)


@pytest.mark.parametrize(
    "value",
    [0, -1, 1.5, 1.0, True, False, "2", None],
    ids=[
        "zero",
        "negative",
        "fractional",
        "float-whole",
        "true",
        "false",
        "string",
        "none",
    ],
)
def test_pool_config_rejects_invalid_max_size(value: object) -> None:
    with pytest.raises(ValueError, match="^max_size "):
        PoolConfig(max_size=value)


@pytest.mark.parametrize(
    "value",
    [-1, 0, 1, 2.5, 2.0, True, False, "5", None],
    ids=[
        "negative",
        "zero",
        "one",
        "fractional",
        "float-whole",
        "true",
        "false",
        "string",
        "none",
    ],
)
def test_pool_config_rejects_invalid_connect_timeout(value: object) -> None:
    with pytest.raises(ValueError, match="^connect_timeout "):
        PoolConfig(connect_timeout=value)


@pytest.mark.parametrize("field", POOL_DURATION_FIELDS)
@pytest.mark.parametrize(
    "value",
    [0, 0.0, -1.0, math.nan, math.inf, -math.inf],
    ids=["zero-int", "zero-float", "negative", "nan", "inf", "-inf"],
)
def test_pool_config_rejects_invalid_duration_values(
    field: str,
    value: float,
) -> None:
    with pytest.raises(ValueError, match=f"^{field} "):
        PoolConfig(**{field: value})


@pytest.mark.parametrize("field", POOL_DURATION_FIELDS)
@pytest.mark.parametrize(
    "value",
    [True, False, "3", "invalid", None, [], {}],
    ids=[
        "true",
        "false",
        "numeric-string",
        "invalid-string",
        "none",
        "list",
        "dict",
    ],
)
def test_pool_config_rejects_invalid_duration_types(
    field: str,
    value: object,
) -> None:
    with pytest.raises(ValueError, match=f"^{field} "):
        PoolConfig(**{field: value})


# --- PoolConfig: invalid relationships --------------------------------


def test_pool_config_rejects_min_size_above_max_size() -> None:
    with pytest.raises(
        ValueError,
        match="^min_size must not exceed max_size",
    ):
        PoolConfig(min_size=3, max_size=2)


@pytest.mark.parametrize(
    "lock_timeout, statement_timeout",
    [
        (3, 3),
        (5, 3),
        (0.0012, 0.0014),
    ],
    ids=["equal", "reversed", "conversion-collision"],
)
def test_pool_config_rejects_invalid_timeout_relationship(
    lock_timeout: float,
    statement_timeout: float,
) -> None:
    with pytest.raises(
        ValueError,
        match="^lock_timeout must be less than statement_timeout",
    ):
        PoolConfig(
            lock_timeout=lock_timeout,
            statement_timeout=statement_timeout,
        )


# --- PoolConfig: PostgreSQL conversion boundaries ---------------------


@pytest.mark.parametrize("field", ["statement_timeout", "lock_timeout"])
def test_pool_config_rejects_timeout_rounding_to_zero(field: str) -> None:
    with pytest.raises(ValueError, match=f"^{field} must be at least 1 ms"):
        PoolConfig(**{field: 0.0004})


@pytest.mark.parametrize("field", ["statement_timeout", "lock_timeout"])
@pytest.mark.parametrize(
    "seconds",
    [3_000_000.0, 1e308],
    ids=["above-limit", "overflow-sized"],
)
def test_pool_config_rejects_timeout_above_postgres_limit(
    field: str,
    seconds: float,
) -> None:
    with pytest.raises(
        ValueError,
        match=f"^{field} must not exceed PostgreSQL's limit",
    ):
        PoolConfig(**{field: seconds})


# --- PoolConfig: valid boundaries -------------------------------------


def test_pool_config_accepts_minimum_connect_timeout() -> None:
    config = PoolConfig(connect_timeout=2)

    assert config.connect_timeout == 2


def test_pool_config_accepts_minimum_distinct_timeouts() -> None:
    config = PoolConfig(lock_timeout=0.001, statement_timeout=0.002)

    assert config.lock_timeout_ms == 1
    assert config.statement_timeout_ms == 2


def test_pool_config_accepts_postgres_maximum_timeout() -> None:
    config = PoolConfig(statement_timeout=2_147_483.647)

    assert config.statement_timeout_ms == 2_147_483_647


# --- DatabaseConfig ---------------------------------------------------


def test_database_config_defaults() -> None:
    config = DatabaseConfig()

    assert config.general == PoolConfig()

    assert config.heartbeat == PoolConfig(
        min_size=1,
        max_size=1,
        acquire_timeout=2.0,
        connect_timeout=3,
        statement_timeout=3.0,
        lock_timeout=1.0,
    )

    assert config.startup_timeout == 10.0


def test_database_config_custom_values() -> None:
    general = PoolConfig(min_size=2, max_size=4)
    heartbeat = PoolConfig(
        min_size=1,
        max_size=2,
        statement_timeout=5.0,
        lock_timeout=2.0,
    )

    config = DatabaseConfig(
        general=general,
        heartbeat=heartbeat,
        startup_timeout=30.0,
    )

    assert config.general is general
    assert config.heartbeat is heartbeat
    assert config.startup_timeout == 30.0


@pytest.mark.parametrize("field", ["general", "heartbeat"])
@pytest.mark.parametrize(
    "value",
    [None, {}, "invalid", 1],
    ids=["none", "dict", "string", "int"],
)
def test_database_config_rejects_invalid_pool_types(
    field: str,
    value: object,
) -> None:
    with pytest.raises(ValueError, match=f"^{field} must be a PoolConfig"):
        DatabaseConfig(**{field: value})


@pytest.mark.parametrize("field", ["general", "heartbeat"])
def test_database_config_rejects_zero_min_size(field: str) -> None:
    with pytest.raises(
        ValueError,
        match="^" + re.escape(f"{field}.min_size must be >= 1"),
    ):
        DatabaseConfig(**{field: PoolConfig(min_size=0)})


@pytest.mark.parametrize(
    "value",
    [0, -1.0, math.nan, math.inf, -math.inf, True, False, "10", None],
    ids=[
        "zero",
        "negative",
        "nan",
        "inf",
        "-inf",
        "true",
        "false",
        "string",
        "none",
    ],
)
def test_database_config_rejects_invalid_startup_timeout(
    value: object,
) -> None:
    with pytest.raises(ValueError, match="^startup_timeout "):
        DatabaseConfig(startup_timeout=value)


def test_database_config_is_immutable() -> None:
    config = DatabaseConfig()

    with pytest.raises(FrozenInstanceError):
        config.startup_timeout = 30.0  # type: ignore[misc]