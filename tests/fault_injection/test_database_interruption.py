"""
Database interruption tests: the worker's network path to PostgreSQL
is cut by Toxiproxy while PostgreSQL itself keeps running.

These tests need the Toxiproxy container:

    docker compose -f docker/docker-compose.fault-injection.yml up -d

The worker's pools connect through the proxy. The direct observer
connection (conn_a) does not, so the test can inspect the database
during an outage.
"""

from typing import Any

import psycopg
import pytest
from psycopg import Connection

from engine.persistence.pools import DatabasePools
from tests.fault_injection.toxiproxy import ToxiproxyController


def _backend_pid(conn: Connection[Any]) -> int:
    row = conn.execute("SELECT pg_backend_pid()").fetchone()
    assert row is not None
    return row[0]


def _select_one(conn: Connection[Any]) -> None:
    assert conn.execute("SELECT 1").fetchone() == (1,)


def test_proxy_interrupts_and_restores_database_connectivity(
    toxiproxy: ToxiproxyController,
    proxied_database_pools: DatabasePools,
    conn_a: Connection[Any],
) -> None:
    # Infrastructure only: real pools, no worker threads, no jobs,
    # no heartbeat timing.
    general_pool = proxied_database_pools.general
    heartbeat_pool = proxied_database_pools.heartbeat

    with general_pool.connection() as general_conn:
        with heartbeat_pool.connection() as heartbeat_conn:
            # Before the outage: both pools and the observer work.
            _select_one(general_conn)
            _select_one(heartbeat_conn)
            _select_one(conn_a)
            general_pid_before = _backend_pid(general_conn)
            heartbeat_pid_before = _backend_pid(heartbeat_conn)

            # Both connections stay checked out across the outage.
            toxiproxy.disable()

            with pytest.raises(psycopg.OperationalError):
                general_conn.execute("SELECT 1")
            with pytest.raises(psycopg.OperationalError):
                heartbeat_conn.execute("SELECT 1")

            # The observer does not use the proxy.
            _select_one(conn_a)

        # Leaving both contexts returns the broken connections, so
        # each pool can discard its own.

    toxiproxy.enable()

    # Fresh acquisitions; the broken connection objects are not
    # reused.
    with general_pool.connection() as general_conn:
        _select_one(general_conn)
        general_pid_after = _backend_pid(general_conn)
    with heartbeat_pool.connection() as heartbeat_conn:
        _select_one(heartbeat_conn)
        heartbeat_pid_after = _backend_pid(heartbeat_conn)

    _select_one(conn_a)

    # New PostgreSQL sessions: the pools replaced the broken ones.
    assert general_pid_after != general_pid_before
    assert heartbeat_pid_after != heartbeat_pid_before
