from dataclasses import dataclass
from typing import Any, Optional
from uuid import UUID

from psycopg import Connection
from psycopg.rows import class_row


@dataclass(frozen=True)
class JobState:
    """
    A snapshot of a job's persisted ownership state.

    lease_is_live is decided by PostgreSQL's clock, never the
    worker's. Only a snapshot: conditional updates still enforce
    ownership when finalization is retried.
    """

    status: str
    worker_id: Optional[str]
    attempt: int
    lease_is_live: bool


def get_job_state(conn: Connection[Any], job_id: UUID) -> Optional[JobState]:
    """
    Return the job's current state, or None if no such job exists.

    Read-only, without explicit row locking.
    The caller owns the connection; database errors propagate.
    """
    # class_row builds a JobState from the columns by name.
    with conn.cursor(row_factory=class_row(JobState)) as cur:
        cur.execute(
            """
            SELECT
                status,
                worker_id,
                attempt,
                -- clock_timestamp(), not NOW(): the actual current
                -- time, even inside a longer transaction.
                -- NULL > anything is NULL, so a missing lease
                -- becomes an explicit FALSE.
                COALESCE(lease_expires_at > clock_timestamp(), FALSE)
                    AS lease_is_live
            FROM jobs
            WHERE id = %s;
            """,
            (job_id,),
        )

        return cur.fetchone()