"""
Integration tests for DatabasePools against the real test database.

The unit tests prove our code drives the pool objects correctly.
These prove PostgreSQL and psycopg_pool behave the way the design
assumes: session settings apply, connections are reused, and the
heartbeat pool stays available when the general pool is exhausted.
"""

from collections.abc import Iterator

import pytest
from psycopg.errors import DivisionByZero
from psycopg.pq import TransactionStatus
from psycopg_pool import PoolTimeout

from engine.config import DatabaseConfig
from engine.persistence.db import get_test_database_url
from engine.persistence.pools import DatabasePools


@pytest.fixture
def database_pools() -> Iterator[DatabasePools]:
    """
    Open real pools with the default config; always close them.

    open() is outside the try: if it fails it has already closed
    both pools itself, and there is nothing for the fixture to yield.
    Once open() succeeds, the finally guarantees close() runs even
    if the test fails.
    """
    pools = DatabasePools(get_test_database_url(), DatabaseConfig())
    pools.open()

    try:
        yield pools
    finally:
        pools.close()


def _setting_ms(conn, name: str) -> int:
    """Read a timeout setting as an integer, independent of display units."""
    row = conn.execute(
        "SELECT setting::integer FROM pg_settings WHERE name = %s",
        (name,),
    ).fetchone()
    return row[0]


def _backend_pid(conn) -> int:
    """PostgreSQL server process ID: identifies the session."""
    return conn.execute("SELECT pg_backend_pid()").fetchone()[0]


def test_pools_open_and_close() -> None:
    # Own instance, not the fixture: the lifecycle is what's under test.
    pools = DatabasePools(get_test_database_url(), DatabaseConfig())

    try:
        assert pools.general.closed
        assert pools.heartbeat.closed

        pools.open()

        assert not pools.general.closed
        assert not pools.heartbeat.closed

        for pool in (pools.general, pools.heartbeat):
            with pool.connection() as conn:
                assert conn.execute("SELECT 1").fetchone() == (1,)

    finally:
        pools.close()

    assert pools.general.closed
    assert pools.heartbeat.closed


@pytest.mark.parametrize(
    "pool_name, statement_timeout_ms, lock_timeout_ms",
    [
        ("general", 10_000, 3_000),
        ("heartbeat", 3_000, 1_000),
    ],
)
def test_pool_session_settings(
    database_pools: DatabasePools,
    pool_name: str,
    statement_timeout_ms: int,
    lock_timeout_ms: int,
) -> None:
    pool = getattr(database_pools, pool_name)

    with pool.connection() as conn:
        assert conn.autocommit is True
        assert _setting_ms(conn, "statement_timeout") == statement_timeout_ms
        assert _setting_ms(conn, "lock_timeout") == lock_timeout_ms


def test_pool_reuses_connections(database_pools: DatabasePools) -> None:
    # Heartbeat pool: min_size == max_size == 1, so there is
    # exactly one session to hand out.
    with database_pools.heartbeat.connection() as conn:
        first_pid = _backend_pid(conn)

    with database_pools.heartbeat.connection() as conn:
        second_pid = _backend_pid(conn)

    assert first_pid == second_pid


def test_pool_rolls_back_failed_transaction(
    database_pools: DatabasePools,
) -> None:
    pool = database_pools.heartbeat

    with pool.connection() as conn:
        original_pid = _backend_pid(conn)

        with pytest.raises(DivisionByZero):
            with conn.transaction():
                conn.execute("SELECT 1 / 0")

    # Same single connection, rolled back and reused, not replaced.
    with pool.connection() as conn:
        # Checked before any SQL runs: this is the state the pool
        # handed the connection over in.
        assert conn.info.transaction_status == TransactionStatus.IDLE
        assert _backend_pid(conn) == original_pid
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_general_pool_enforces_capacity(
    database_pools: DatabasePools,
) -> None:
    pool = database_pools.general

    with pool.connection(), pool.connection():
        # max_size=2 and both are held: a third caller must time out.
        with pytest.raises(PoolTimeout):
            with pool.connection(timeout=0.2):
                pass

    # Capacity is restored once the connections are returned.
    with pool.connection(timeout=0.2) as conn:
        assert conn.execute("SELECT 1").fetchone() == (1,)


def test_heartbeat_pool_isolation(database_pools: DatabasePools) -> None:
    general = database_pools.general

    # Hold every general connection for the whole test.
    with general.connection(), general.connection():
        with pytest.raises(PoolTimeout):
            with general.connection(timeout=0.2):
                pass

        # Bulkhead: the heartbeat pool is unaffected.
        with database_pools.heartbeat.connection(timeout=0.2) as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)


def test_pool_recovers_from_broken_connection(
    database_pools: DatabasePools,
) -> None:
    pool = database_pools.heartbeat

    with pool.connection() as conn:
        original_pid = _backend_pid(conn)
        # Returned unusable: the pool must discard it, not reuse it.
        conn.close()

    with pool.connection() as conn:
        assert not conn.closed
        assert _backend_pid(conn) != original_pid
        assert conn.execute("SELECT 1").fetchone() == (1,)

        # The replacement is built from the same pool settings.
        assert conn.autocommit is True
        assert _setting_ms(conn, "statement_timeout") == 3_000
        assert _setting_ms(conn, "lock_timeout") == 1_000
