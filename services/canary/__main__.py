"""Update the canary row every CANARY_INTERVAL_S seconds (python -m services.canary).

Each write is an ordinary row change: it flows through Debezium, Kafka and the indexer like
any other, so its age in each store measures the whole path. The query API refuses to serve
while that age exceeds REVOCATION_SLA_S (services/query_api/health.py), so keep this running
next to `make indexer` and `make api`. About 8,600 CDC events a day, kept with the topic.
"""

import logging
import signal
import threading
from datetime import UTC, datetime

import psycopg

from common import canary
from common.config import settings

log = logging.getLogger("canary")

UPSERT = """
INSERT INTO documents (tenant_id, title, body, acl_principals, source_type, source_id)
VALUES (%(tenant)s, 'canary', %(body)s, %(acl)s, %(source_type)s, %(source_id)s)
ON CONFLICT (source_type, source_id) DO UPDATE SET body = EXCLUDED.body
    WHERE documents.tenant_id = %(tenant)s
RETURNING id
"""


def write(conn: psycopg.Connection) -> int:
    body = f"canary {datetime.now(UTC).isoformat()}"
    params = {
        "tenant": canary.TENANT,
        "body": body,
        "acl": canary.ACL,
        "source_type": canary.SOURCE_TYPE,
        "source_id": canary.SOURCE_ID,
    }
    row = conn.execute(UPSERT, params).fetchone()
    if row is None:  # the source key belongs to a row outside the canary tenant
        raise RuntimeError(
            f"a row outside {canary.TENANT} holds source "
            f"({canary.SOURCE_TYPE!r}, {canary.SOURCE_ID!r}); refusing to touch it"
        )
    return row[0]


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    stop = threading.Event()
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    conn, failing, first = None, False, True
    log.info("writing the canary every %.0fs", settings.canary_interval_s)
    while not stop.is_set():
        try:
            if conn is None or conn.closed:
                conn = psycopg.connect(settings.postgres_dsn, autocommit=True, connect_timeout=5)
            doc_id = write(conn)
            if failing or first:
                log.info("canary row is doc %d", doc_id)
            failing = first = False
        except psycopg.Error as exc:
            if not failing:
                log.warning("canary write failed: %s; retrying", type(exc).__name__)
            if conn is not None:
                conn.close()
            failing, conn = True, None
        stop.wait(settings.canary_interval_s)
    if conn is not None:
        conn.close()
    log.info("stopped")


if __name__ == "__main__":
    main()
