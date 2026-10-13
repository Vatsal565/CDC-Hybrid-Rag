"""Postgres has the final say on what a caller may see.

The indexes can be wrong for a while: during a partial outage one store keeps the pre-change
state, a parked event leaves a doc stale until replayed, and nothing stops a second writer.
So before results leave the API, every candidate's row must still exist, belong to the
caller's tenant and list one of the caller's principals in its ACL; anything else is dropped.
Mandatory for /answer (Phase 4); also applied to every /search, at one indexed query each.
"""

from datetime import datetime

import psycopg
from psycopg_pool import ConnectionPool

from common.auth import Caller
from services.query_api.retrieval import StoreUnavailable

VISIBLE = """
SELECT id FROM documents
WHERE id = ANY(%s) AND tenant_id = %s AND acl_principals && %s::text[]
"""


def make_pool(dsn: str) -> ConnectionPool:
    """Read-only sessions with a statement timeout: this code only ever reads."""
    return ConnectionPool(
        dsn,
        min_size=1,
        max_size=8,
        timeout=5,
        check=ConnectionPool.check_connection,
        kwargs={
            "autocommit": True,
            "options": "-c default_transaction_read_only=on -c statement_timeout=5000",
        },
        open=True,
    )


class PostgresRecheck:
    def __init__(self, pool: ConnectionPool):
        self.pool = pool

    def visible(self, caller: Caller, doc_ids: set[int]) -> set[int]:
        """The subset of `doc_ids` the caller may see right now."""
        if not doc_ids:
            return set()
        try:
            with self.pool.connection() as conn:
                rows = conn.execute(
                    VISIBLE, (sorted(doc_ids), caller.tenant, caller.principals)
                ).fetchall()
        except psycopg.Error as exc:
            raise StoreUnavailable(f"postgres: {type(exc).__name__}") from None
        return {row[0] for row in rows}

    def now(self) -> datetime:
        """Postgres's clock: canary ages are measured on the clock that stamped them."""
        try:
            with self.pool.connection() as conn:
                return conn.execute("SELECT now()").fetchone()[0]
        except psycopg.Error as exc:
            raise StoreUnavailable(f"postgres: {type(exc).__name__}") from None
