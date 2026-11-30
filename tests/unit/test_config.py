import math
import re
from dataclasses import FrozenInstanceError

import pytest

from engine.config import WorkerConfig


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
]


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
    )

    # Verify overridden values
    assert config.lease_seconds == 60
    assert config.heartbeat_interval == 15.0
    assert config.lease_safety_margin == 10.0
    assert config.heartbeat_retry_delay == 3.0
    assert config.poll_initial_delay == 0.5
    assert config.poll_max_delay == 5.0
    assert config.finalization_max_retries == 5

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