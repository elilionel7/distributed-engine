import os
import urllib.error
from typing import Iterator

import psycopg
import pytest
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from engine.config import DatabaseConfig
from engine.persistence.db import get_test_database_url
from engine.persistence.pools import DatabasePools
from tests.fault_injection.toxiproxy import (
    TOXIPROXY_API_URL,
    ToxiproxyController,
)


@pytest.fixture
def job_effects_table():
    """
    Create a job_effects table for the test and drop it afterward.

    Each row stands in for an external side effect (e.g. a charge).
    idempotency_key is deliberately NOT unique, so tests can show
    duplicate side effects from a non-idempotent handler.

    No foreign key to jobs: clean_jobs runs TRUNCATE jobs, which
    Postgres refuses on a table referenced by a foreign key.

    Request it FIRST in the test's parameters (like clean_jobs) so its
    teardown runs after conn_a/conn_b have closed; otherwise DROP TABLE
    could wait on their locks.
    """
    with psycopg.connect(
        os.environ["TEST_DATABASE_URL"], autocommit=True
    ) as admin:
        # Clear out a table left behind by an interrupted run.
        admin.execute("DROP TABLE IF EXISTS job_effects")
        admin.execute(
            """
            CREATE TABLE job_effects (
                id BIGSERIAL PRIMARY KEY,
                idempotency_key TEXT NOT NULL,
                job_id UUID NOT NULL,
                worker_id TEXT NOT NULL,
                attempt INTEGER NOT NULL,
                created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )

        try:
            yield
        finally:
            admin.execute("DROP TABLE IF EXISTS job_effects")


@pytest.fixture
def unique_job_effects_table(job_effects_table):
    """
    job_effects with a UNIQUE idempotency_key, for idempotent-handler tests.

    Builds on job_effects_table (which creates and drops the table), so
    the base table stays non-unique for tests that demonstrate duplicates.
    """
    with psycopg.connect(
        os.environ["TEST_DATABASE_URL"], autocommit=True
    ) as admin:
        admin.execute(
            """
            ALTER TABLE job_effects
            ADD CONSTRAINT job_effects_idempotency_key_unique
            UNIQUE (idempotency_key)
            """
        )

    yield


# Where the Toxiproxy container publishes the proxied PostgreSQL port
# on this machine (docker/docker-compose.fault-injection.yml).
PROXIED_HOST = "127.0.0.1"
PROXIED_PORT = 15432

TOXIPROXY_START_HINT = (
    "start it with: docker compose -f "
    "docker/docker-compose.fault-injection.yml up -d"
)


@pytest.fixture
def toxiproxy() -> Iterator[ToxiproxyController]:
    """
    A validated Toxiproxy proxy, enabled at the start of the test.

    Restoration is always attempted in finally, whatever the test
    outcome, so a test that fails while the proxy is disabled does
    not normally leave the next test without a database. It can
    still fail if the control API itself becomes unavailable. Not
    autouse: tests that do not request it need neither Docker nor
    Toxiproxy.

    An unreachable control API is a setup error, never a skip.
    """
    controller = ToxiproxyController()

    try:
        controller.ensure_proxy()
    except urllib.error.HTTPError:
        # The API answered: its error is already specific.
        raise
    except urllib.error.URLError as exc:
        raise RuntimeError(
            f"Toxiproxy control API at {TOXIPROXY_API_URL} is "
            f"unreachable; {TOXIPROXY_START_HINT}"
        ) from exc

    # enable() inside the try: if it takes effect on the server but
    # its response fails, finally still attempts restoration.
    try:
        controller.enable()
        yield controller
    finally:
        controller.enable()


@pytest.fixture
def proxied_database_url(toxiproxy: ToxiproxyController) -> str:
    """
    The test database URL, routed through the Toxiproxy proxy.

    Depends on toxiproxy for ordering only: the proxy is validated
    and enabled before this URL is used.

    Credentials, database name and other parameters are preserved;
    only the network endpoint changes. hostaddr is set as well as
    host: libpq connects to hostaddr when present, so a hostaddr in
    the URL, or PGHOSTADDR in the environment, would otherwise
    bypass the proxy.
    """
    url = make_conninfo(
        get_test_database_url(),
        host=PROXIED_HOST,
        hostaddr=PROXIED_HOST,
        port=PROXIED_PORT,
    )

    params = conninfo_to_dict(url)
    assert params["host"] == PROXIED_HOST
    assert params["hostaddr"] == PROXIED_HOST
    assert params["port"] == str(PROXIED_PORT)
    return url


@pytest.fixture
def proxied_database_pools(
    proxied_database_url: str,
) -> Iterator[DatabasePools]:
    """
    Real worker pools whose connections all pass through Toxiproxy.

    Default DatabaseConfig for now; scenario-specific timing comes
    with the interruption tests. open() is inside the try, so the
    pools are closed even if startup fails (close() is safe on
    unopened or already closed pools).

    Teardown runs before toxiproxy's, so the pools close while the
    proxy is still in whatever state the test left it.
    """
    pools = DatabasePools(proxied_database_url, DatabaseConfig())

    try:
        pools.open()
        yield pools
    finally:
        pools.close()
