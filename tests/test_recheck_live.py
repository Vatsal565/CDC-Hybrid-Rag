"""PostgresRecheck's query against a real Postgres.

The rows live in a TEMP table named `documents`, which shadows the real one for that one
session and is never decoded into CDC events. Skipped when Postgres isn't reachable.
"""

import pytest

psycopg = pytest.importorskip("psycopg")
psycopg_pool = pytest.importorskip("psycopg_pool")

from common.auth import Caller
from common.config import settings
from services.query_api.recheck import PostgresRecheck, make_pool

ROWS = [
    (1, "slack", ["group:ActionGenie"]),
    (2, "slack", ["group:SearchFlow"]),
    (3, "tableau", ["group:ActionGenie"]),
    (4, "slack", []),
    (5, "slack", ["eid_1", "group:Other"]),
    (6, "slack", ["group:actiongenie"]),  # case differs: a different principal
]


@pytest.fixture(scope="module")
def recheck():
    try:
        psycopg.connect(settings.postgres_dsn, connect_timeout=3).close()
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    pool = psycopg_pool.ConnectionPool(
        settings.postgres_dsn, min_size=1, max_size=1, kwargs={"autocommit": True}, open=True
    )
    with pool.connection() as conn:
        conn.execute(
            "CREATE TEMP TABLE documents (id bigint, tenant_id text, acl_principals text[])"
        )
        for row in ROWS:
            conn.execute("INSERT INTO documents VALUES (%s, %s, %s)", row)
    yield PostgresRecheck(pool)
    pool.close()


def test_only_rows_of_the_tenant_sharing_a_principal_survive(recheck):
    caller = Caller("eid_1", "slack", ("ActionGenie",))
    # 2: other group. 3: other tenant. 4: empty ACL. 6: other case. 99: deleted row.
    assert recheck.visible(caller, {1, 2, 3, 4, 5, 6, 99}) == {1, 5}


def test_no_candidates_needs_no_query(recheck):
    assert recheck.visible(Caller("eid_1", "slack", ()), set()) == set()


def test_pool_sessions_are_read_only():
    try:
        pool = make_pool(settings.postgres_dsn)
    except psycopg.OperationalError:
        pytest.skip("Postgres not reachable")
    with pool.connection() as conn:
        assert conn.execute("SHOW transaction_read_only").fetchone()[0] == "on"
        assert conn.execute("SHOW statement_timeout").fetchone()[0] == "5s"
    pool.close()
