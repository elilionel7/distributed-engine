import os
import psycopg


def get_test_database_url() -> str:
    """
    Return TEST_DATABASE_URL after checking it names the test database.

    Raises ValueError for any other database, so tests can never
    connect to (or truncate) a real one by mistake.
    """
    database_url = os.environ["TEST_DATABASE_URL"]

    if database_url.rsplit("/", 1)[-1].split("?", 1)[0] != "distributed_engine_test":
        raise ValueError("Refusing to connect to a non-test database")

    return database_url


def get_test_connection():
    return psycopg.connect(get_test_database_url())
