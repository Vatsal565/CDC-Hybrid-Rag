"""End-to-end CDC smoke test.

Inserts, updates and deletes one row in Postgres and checks that each change reaches the
Kafka CDC topic as a Debezium event: in order, with increasing LSNs, full before-images
(REPLICA IDENTITY FULL) and a tombstone after the delete. Prints commit-to-Kafka latency.
Rows use tenant 'smoke' so they never mix with evaluation data.

Index checks (OpenSearch, Qdrant) get added here once the indexer exists (Phase 1).

Usage: python scripts/smoke.py [--timeout SECONDS]    exit 0 = pass, 1 = fail
"""

import argparse
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from common.config import settings

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker" / "docker-compose.yml")]
if (ROOT / ".env").exists():
    COMPOSE += ["--env-file", str(ROOT / ".env")]
PG_USER = os.getenv("POSTGRES_USER", "app")
PG_DB = os.getenv("POSTGRES_DB", "appdb")


def psql(sql: str) -> str:
    cmd = [*COMPOSE, "exec", "-T", "postgres", "psql", "-U", PG_USER, "-d", PG_DB]
    cmd += ["-v", "ON_ERROR_STOP=1", "-qtAc", sql]
    result = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError(f"psql failed: {result.stderr.strip() or result.stdout.strip()}")
    return result.stdout.strip()


def partitions(consumer: Consumer, topic: str) -> list[int] | None:
    # Listing all topics (not this one by name) never triggers broker auto-create.
    meta = consumer.list_topics(timeout=10)
    return sorted(meta.topics[topic].partitions) if topic in meta.topics else None


def assign_at_end(consumer: Consumer, topic: str, parts: list[int]) -> None:
    tps = []
    for p in parts:
        _, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        tps.append(TopicPartition(topic, p, high))
    consumer.assign(tps)


def collect(consumer: Consumer, topic: str, doc_id: int, deadline: float) -> tuple[list, bool]:
    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    key_de, value_de = AvroDeserializer(registry), AvroDeserializer(registry)
    events, tombstone = [], False
    while time.monotonic() < deadline and not (len(events) >= 3 and tombstone):
        msg = consumer.poll(0.5)
        if msg is None:
            continue
        if msg.error():
            raise KafkaException(msg.error())
        key = key_de(msg.key(), SerializationContext(topic, MessageField.KEY))
        if not key or key.get("id") != doc_id:
            continue
        if msg.value() is None:
            tombstone = True
            continue
        value = value_de(msg.value(), SerializationContext(topic, MessageField.VALUE))
        latency_ms = time.time() * 1000 - value["source"]["ts_ms"]
        events.append({**value, "latency_ms": latency_ms, "after_tombstone": tombstone})
    return events, tombstone


def check(events: list, tombstone: bool, marker: str) -> list[tuple[bool, str]]:
    by_op = {e["op"]: e for e in events}
    c, u, d = by_op.get("c"), by_op.get("u"), by_op.get("d")
    lsns = [e["source"].get("lsn") for e in events]
    return [
        ([e["op"] for e in events] == ["c", "u", "d"], "events arrive in order c, u, d"),
        (
            None not in lsns and lsns == sorted(set(lsns)) and len(lsns) == 3,
            "source.lsn strictly increases",
        ),
        (
            bool(c)
            and c["after"]["title"] == marker
            and c["after"]["tenant_id"] == "smoke"
            and c["after"]["acl_principals"] == ["smoke-user"],
            "insert carries title, tenant_id and acl_principals",
        ),
        (
            bool(u)
            and u["after"]["body"] == "smoke body v2"
            and (u["before"] or {}).get("body") == "smoke body v1",
            "update has new body and full before-image (REPLICA IDENTITY FULL)",
        ),
        (
            bool(d) and d["after"] is None and (d["before"] or {}).get("body") == "smoke body v2",
            "delete has full before-image and no after",
        ),
        (tombstone, "tombstone follows the delete"),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--timeout", type=float, default=30, help="seconds to wait for events")
    args = parser.parse_args()

    topic = settings.cdc_topic
    marker = f"smoke-{uuid.uuid4().hex[:8]}"
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": marker,
            "enable.auto.commit": False,
        }
    )
    doc_id, deleted = None, False
    try:
        parts = partitions(consumer, topic)
        if parts:
            assign_at_end(consumer, topic, parts)

        doc_id = int(
            psql(
                "INSERT INTO documents (tenant_id, title, body, acl_principals) "
                f"VALUES ('smoke', '{marker}', 'smoke body v1', '{{smoke-user}}') RETURNING id"
            )
        )
        psql(f"UPDATE documents SET body = 'smoke body v2' WHERE id = {doc_id}")
        psql(f"DELETE FROM documents WHERE id = {doc_id}")
        deleted = True

        deadline = time.monotonic() + args.timeout
        while not parts and time.monotonic() < deadline:
            time.sleep(1)  # first row ever: wait for Debezium to create the topic
            parts = partitions(consumer, topic)
        if not parts:
            print(f"FAIL: topic {topic} never appeared; is the connector RUNNING?")
            return 1
        if not consumer.assignment():
            consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])

        events, tombstone = collect(consumer, topic, doc_id, deadline)
    except (RuntimeError, KafkaException) as exc:
        print(f"FAIL: {exc}\nIs the stack up? Check with: make up / docker compose ps")
        return 1
    finally:
        consumer.close()
        if doc_id is not None and not deleted:
            psql(f"DELETE FROM documents WHERE id = {doc_id}")

    print(f"CDC smoke test: doc id {doc_id}, title {marker}, topic {topic}")
    print(f"  {'op':<4}{'lsn':>14}{'commit->kafka':>16}")
    for e in events:
        print(f"  {e['op']:<4}{e['source'].get('lsn') or '-':>14}{e['latency_ms']:>13.0f} ms")
    print(f"  tombstone: {'received' if tombstone else 'missing'}")

    results = check(events, tombstone, marker)
    for ok, label in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {label}")
    print("  indexes: not checked yet (indexer not built; extend in Phase 1)")

    passed = all(ok for ok, _ in results)
    if not passed and len(events) < 3:
        print(f"  only {len(events)} of 3 events within {args.timeout:.0f}s")
    print(f"RESULT: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
