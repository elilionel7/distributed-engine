from __future__ import annotations

import logging
import time

from psycopg_pool import ConnectionPool, PoolTimeout

from engine.config import DatabaseConfig, PoolConfig

logger = logging.getLogger(__name__)


class DatabasePools:
    """
    Owns the general and heartbeat connection pools for one worker.

    general:   claim, complete, fail and recovery queries.
    heartbeat: lease renewal only, isolated from general
               pool connection contention.

    Construction does not connect. Call open() before use and
    close() when finished.
    """

    def __init__(
        self,
        conninfo: str,
        config: DatabaseConfig,
    ) -> None:
        self._startup_timeout = config.startup_timeout

        # Constructed but not opened: no connections or
        # background threads exist until open() is called.
        self.general = _create_pool(conninfo, config.general, "general")
        self.heartbeat = _create_pool(conninfo, config.heartbeat, "heartbeat")

    def open(self) -> None:
        """
        Open both pools and wait until each has min_size connections.

        All or nothing: if either pool is not ready within the shared
        startup budget, both are closed and the original exception
        is re-raised.

        startup_timeout bounds the readiness wait, not the whole
        method: cleanup after a failure can take additional time.
        """
        deadline = time.monotonic() + self._startup_timeout

        try:
            # Start both pools before waiting on either, so their
            # connections are established concurrently and both
            # draw on the same budget from the same moment.
            self.general.open(wait=False)
            self.heartbeat.open(wait=False)

            for pool in (self.general, self.heartbeat):
                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise PoolTimeout("Database pool startup deadline exceeded")

                pool.wait(timeout=remaining)

            if time.monotonic() >= deadline:
                raise PoolTimeout("Database pool startup deadline exceeded")

        except BaseException:
            # BaseException so Ctrl+C during startup also cleans up
            # the pools' background threads.
            try:
                self.close()
            except Exception:
                # Never let a cleanup error replace the startup error.
                logger.exception("Cleanup after failed startup failed")
            raise

    def close(self) -> None:
        """
        Close both pools. Safe to call on unopened or closed pools.

        Each pool is closed even if closing the other one fails.
        """
        try:
            self.heartbeat.close()
        finally:
            self.general.close()


def _create_pool(
    conninfo: str,
    config: PoolConfig,
    name: str,
) -> ConnectionPool:
    """
    Construct a connection pool without opening it.

    Opening and waiting for readiness happen separately during
    startup, so a failure can be cleaned up before any job is claimed.
    """
    return ConnectionPool(
        conninfo,
        name=name,
        min_size=config.min_size,
        max_size=config.max_size,
        # Default wait for a free connection in pool.connection().
        timeout=config.acquire_timeout,
        open=False,
        kwargs={
            "autocommit": True,
            "connect_timeout": config.connect_timeout,
            # Server-side limits, applied when each connection opens.
            "options": (
                f"-c statement_timeout={config.statement_timeout_ms} "
                f"-c lock_timeout={config.lock_timeout_ms}"
            ),
        },
    )
