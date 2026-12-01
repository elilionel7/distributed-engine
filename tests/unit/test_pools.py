from unittest.mock import MagicMock, call, patch

import pytest
from psycopg_pool import PoolTimeout

from engine.config import DatabaseConfig, PoolConfig
from engine.persistence.pools import DatabasePools, _create_pool


def test_create_pool() -> None:
    config = PoolConfig()
    conninfo = "postgresql://localhost/test_db"

    with patch("engine.persistence.pools.ConnectionPool") as mock_pool_class:
        pool = _create_pool(conninfo, config, "general")

    mock_pool_class.assert_called_once_with(
        conninfo,
        name="general",
        min_size=1,
        max_size=2,
        timeout=5.0,
        open=False,
        kwargs={
            "autocommit": True,
            "connect_timeout": 5,
            "options": "-c statement_timeout=10000 -c lock_timeout=3000",
        },
    )

    assert pool is mock_pool_class.return_value


CONNINFO = "postgresql://localhost/test_db"


def _make_pools() -> tuple[DatabasePools, MagicMock, MagicMock]:
    """Build DatabasePools with mock pools in place of real ones."""
    general = MagicMock()
    heartbeat = MagicMock()

    with patch(
        "engine.persistence.pools._create_pool",
        side_effect=[general, heartbeat],
    ):
        pools = DatabasePools(CONNINFO, DatabaseConfig())

    return pools, general, heartbeat


def test_database_pools_constructor() -> None:
    config = DatabaseConfig()
    general = MagicMock()
    heartbeat = MagicMock()

    with patch(
        "engine.persistence.pools._create_pool",
        side_effect=[general, heartbeat],
    ) as mock_create:
        pools = DatabasePools(CONNINFO, config)

    assert mock_create.call_args_list == [
        call(CONNINFO, config.general, "general"),
        call(CONNINFO, config.heartbeat, "heartbeat"),
    ]

    assert pools.general is general
    assert pools.heartbeat is heartbeat

    for pool in (general, heartbeat):
        pool.open.assert_not_called()
        pool.wait.assert_not_called()


def test_open_starts_both_before_waiting() -> None:
    pools, general, heartbeat = _make_pools()

    # A parent mock records calls across both pools in one timeline.
    manager = MagicMock()
    manager.attach_mock(general, "general")
    manager.attach_mock(heartbeat, "heartbeat")

    with patch(
        "engine.persistence.pools.time.monotonic",
        return_value=100.0,
    ):
        pools.open()

    assert manager.mock_calls == [
        call.general.open(wait=False),
        call.heartbeat.open(wait=False),
        call.general.wait(timeout=10.0),
        call.heartbeat.wait(timeout=10.0),
    ]


def test_open_uses_shared_deadline() -> None:
    pools, general, heartbeat = _make_pools()

    # deadline=110 | general wait | heartbeat wait | final check
    with patch(
        "engine.persistence.pools.time.monotonic",
        side_effect=[100.0, 101.0, 108.0, 109.0],
    ):
        pools.open()

    general.wait.assert_called_once_with(timeout=9.0)
    heartbeat.wait.assert_called_once_with(timeout=2.0)

    general.close.assert_not_called()
    heartbeat.close.assert_not_called()


# --- open(): deadline enforcement -------------------------------------


def test_open_rejects_exhausted_deadline() -> None:
    pools, general, heartbeat = _make_pools()

    # deadline=110 | general wait | budget gone before heartbeat wait
    with patch(
        "engine.persistence.pools.time.monotonic",
        side_effect=[100.0, 101.0, 110.0],
    ):
        with pytest.raises(PoolTimeout, match="deadline exceeded"):
            pools.open()

    general.wait.assert_called_once_with(timeout=9.0)
    heartbeat.wait.assert_not_called()

    general.close.assert_called_once()
    heartbeat.close.assert_called_once()


def test_open_rejects_late_readiness() -> None:
    pools, general, heartbeat = _make_pools()

    # Both waits succeed, but the final check runs after the deadline.
    with patch(
        "engine.persistence.pools.time.monotonic",
        side_effect=[100.0, 101.0, 108.0, 111.0],
    ):
        with pytest.raises(PoolTimeout, match="deadline exceeded"):
            pools.open()

    general.wait.assert_called_once_with(timeout=9.0)
    heartbeat.wait.assert_called_once_with(timeout=2.0)

    general.close.assert_called_once()
    heartbeat.close.assert_called_once()


# --- open(): failure cleanup ------------------------------------------


@pytest.mark.parametrize(
    "pool_name, method",
    [
        ("general", "open"),
        ("heartbeat", "open"),
        ("general", "wait"),
        ("heartbeat", "wait"),
    ],
    ids=["general-open", "heartbeat-open", "general-wait", "heartbeat-wait"],
)
def test_open_cleans_up_on_failure(pool_name: str, method: str) -> None:
    pools, general, heartbeat = _make_pools()
    mocks = {"general": general, "heartbeat": heartbeat}

    error = RuntimeError("Startup failed")
    getattr(mocks[pool_name], method).side_effect = error

    with patch(
        "engine.persistence.pools.time.monotonic",
        return_value=100.0,
    ):
        with pytest.raises(RuntimeError) as exc_info:
            pools.open()

    assert exc_info.value is error

    general.close.assert_called_once()
    heartbeat.close.assert_called_once()


def test_open_cleans_up_on_interrupt() -> None:
    pools, general, heartbeat = _make_pools()
    heartbeat.wait.side_effect = KeyboardInterrupt()

    with patch(
        "engine.persistence.pools.time.monotonic",
        return_value=100.0,
    ):
        with pytest.raises(KeyboardInterrupt):
            pools.open()

    general.close.assert_called_once()
    heartbeat.close.assert_called_once()


def test_open_preserves_original_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    pools, general, heartbeat = _make_pools()

    startup_error = RuntimeError("Startup failed")
    cleanup_error = RuntimeError("Cleanup failed")
    heartbeat.wait.side_effect = startup_error
    heartbeat.close.side_effect = cleanup_error

    with patch(
        "engine.persistence.pools.time.monotonic",
        return_value=100.0,
    ):
        with pytest.raises(RuntimeError) as exc_info:
            pools.open()

    assert exc_info.value is startup_error

    heartbeat.close.assert_called_once()
    general.close.assert_called_once()

    assert "Cleanup after failed startup failed" in caplog.text
    assert any(
        record.exc_info is not None and record.exc_info[1] is cleanup_error
        for record in caplog.records
    )


# --- close() ----------------------------------------------------------


def test_close_closes_both_pools() -> None:
    pools, general, heartbeat = _make_pools()

    pools.close()

    general.close.assert_called_once()
    heartbeat.close.assert_called_once()


def test_close_attempts_both_on_failure() -> None:
    pools, general, heartbeat = _make_pools()

    error = RuntimeError("Close failed")
    heartbeat.close.side_effect = error

    with pytest.raises(RuntimeError) as exc_info:
        pools.close()

    assert exc_info.value is error
    general.close.assert_called_once()
