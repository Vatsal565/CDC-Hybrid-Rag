"""End-to-end CDC smoke test.

Inserts, updates and deletes one row in Postgres (tenant 'smoke', so it never mixes with
evaluation data) and checks each step:

- Kafka: each change arrives as a Debezium event, in order, with increasing LSNs, full
  before-images (REPLICA IDENTITY FULL) and a tombstone after the delete.
- Indexes, when the indexer is running: each change becomes visible in both OpenSearch and
  Qdrant, and the original insert event re-published after the update and again after the
  delete (what a DLT replay does) is skipped, so the newer state stays and the row stays gone.

Prints commit-to-Kafka and commit-to-searchable latency per step.

Usage: python scripts/smoke.py [--timeout SECONDS]    exit 0 = pass, 1 = fail
"""

import argparse
import os
import subprocess
import sys
import time
import uuid
from pathlib import Path

from confluent_kafka import OFFSET_BEGINNING, Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from opensearchpy import OpenSearch
from qdrant_client import QdrantClient, models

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


def wait_until(condition, timeout: float, interval: float = 0.05):
    """Poll condition() until it returns something truthy; return that, or None on timeout."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if value := condition():
            return value
        time.sleep(interval)
    return None


class Tap:
    """Reads the CDC topic from its current end and keeps the events for one document."""

    def __init__(self, topic: str, group: str):
        self.topic = topic
        self.consumer = Consumer(
            {"bootstrap.servers": settings.kafka_bootstrap, "group.id": group}
            | {"enable.auto.commit": False}
        )
        registry = SchemaRegistryClient({"url": settings.schema_registry_url})
        self.key_de, self.value_de = AvroDeserializer(registry), AvroDeserializer(registry)
        self.doc_id = None
        self.events = []  # first occurrence of each (op, lsn), in arrival order
        self.raw = {}  # op -> (key bytes, value bytes, partition), for re-publishing
        self.tombstone = False
        if parts := self.partitions():
            self.assign(parts, at_end=True)

    def partitions(self) -> list[int] | None:
        # Listing all topics (not this one by name) never triggers broker auto-create.
        meta = self.consumer.list_topics(timeout=10)
        return sorted(meta.topics[self.topic].partitions) if self.topic in meta.topics else None

    def assign(self, parts: list[int], at_end: bool) -> None:
        tps = []
        for p in parts:
            offset = OFFSET_BEGINNING
            if at_end:
                _, offset = self.consumer.get_watermark_offsets(
                    TopicPartition(self.topic, p), timeout=10
                )
            tps.append(TopicPartition(self.topic, p, offset))
        self.consumer.assign(tps)

    def wait_for(self, op: str, timeout: float) -> dict | None:
        """Return the first event with this op for the document, reading until it arrives."""
        if not self.consumer.assignment():  # first row ever: the topic didn't exist yet
            if not (parts := wait_until(self.partitions, timeout, interval=1)):
                raise RuntimeError(f"topic {self.topic} never appeared; is the connector RUNNING?")
            self.assign(parts, at_end=False)
        return wait_until(lambda: self._read() or self._find(op), timeout, interval=0)

    def _find(self, op: str) -> dict | None:
        if op == "tombstone":
            return {"op": op} if self.tombstone else None
        return next((e for e in self.events if e["op"] == op), None)

    def _read(self) -> None:
        msg = self.consumer.poll(0.2)
        if msg is None:
            return
        if msg.error():
            raise KafkaException(msg.error())
        key = self.key_de(msg.key(), SerializationContext(self.topic, MessageField.KEY))
        if not key or key.get("id") != self.doc_id:
            return
        if msg.value() is None:
            self.tombstone = True
            return
        value = self.value_de(msg.value(), SerializationContext(self.topic, MessageField.VALUE))
        if any(
            (e["op"], e["source"]["lsn"]) == (value["op"], value["source"]["lsn"])
            for e in self.events
        ):
            return  # a re-published copy
        value["kafka_ms"] = time.time() * 1000 - value["source"]["ts_ms"]
        self.events.append(value)
        self.raw.setdefault(value["op"], (msg.key(), msg.value(), msg.partition()))


class Indexes:
    """Reads one document's chunks from both stores, and knows when the indexer has caught up."""

    def __init__(self, topic: str):
        self.topic = topic
        self.os = OpenSearch(settings.opensearch_url, timeout=10)
        self.qdrant = QdrantClient(url=settings.qdrant_url, timeout=10)
        self.offsets = Consumer(  # reads the indexer's committed offsets; never subscribes
            {"bootstrap.servers": settings.kafka_bootstrap, "group.id": settings.indexer_group_id}
            | {"enable.auto.commit": False}
        )

    @staticmethod
    def indexer_running() -> bool:
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        future = admin.describe_consumer_groups([settings.indexer_group_id])
        group = future[settings.indexer_group_id].result(timeout=10)
        return bool(group.members)

    def state(self, doc_id: int) -> tuple[list, list]:
        """(text, lsn) of each chunk, in chunk order, from OpenSearch and from Qdrant."""
        hits = self.os.search(
            index=settings.chunks_index,
            body={"query": {"term": {"doc_id": doc_id}}, "sort": ["chunk_no"], "size": 100},
        )["hits"]["hits"]
        points, _ = self.qdrant.scroll(
            settings.qdrant_collection,
            scroll_filter=models.Filter(
                must=[models.FieldCondition(key="doc_id", match=models.MatchValue(value=doc_id))]
            ),
            limit=100,
            with_payload=True,
        )
        os_state = [(h["_source"]["text"], h["_source"]["lsn"]) for h in hits]
        qd = sorted(points, key=lambda p: p.payload["chunk_no"])
        return os_state, [(p.payload["text"], p.payload["lsn"]) for p in qd]

    def wait_for(self, doc_id: int, want: list, timeout: float) -> bool:
        return bool(wait_until(lambda: self.state(doc_id) == (want, want), timeout))

    def caught_up(self, timeout: float) -> bool:
        """True once the indexer has committed past everything currently in the topic."""
        parts = self.offsets.list_topics(self.topic, timeout=10).topics[self.topic].partitions
        tps = [TopicPartition(self.topic, p) for p in parts]
        ends = {tp.partition: self.offsets.get_watermark_offsets(tp, timeout=10)[1] for tp in tps}

        def done():
            committed = self.offsets.committed(tps, timeout=10)
            return all(c.offset >= ends[c.partition] for c in committed)

        return bool(wait_until(done, timeout, interval=0.2))

    def close(self) -> None:
        self.offsets.close()


def kafka_checks(events: list, tombstone: bool, marker: str) -> list[tuple[bool, str]]:
    by_op = {e["op"]: e for e in events}
    c, u, d = by_op.get("c"), by_op.get("u"), by_op.get("d")
    lsns = [e["source"].get("lsn") for e in events]
    return [
        ([e["op"] for e in events] == ["c", "u", "d"], "Kafka: events arrive in order c, u, d"),
        (
            None not in lsns and lsns == sorted(set(lsns)) and len(lsns) == 3,
            "Kafka: source.lsn strictly increases",
        ),
        (
            bool(c)
            and c["after"]["title"] == marker
            and c["after"]["tenant_id"] == "smoke"
            and c["after"]["acl_principals"] == ["smoke-user"],
            "Kafka: insert carries title, tenant_id and acl_principals",
        ),
        (
            bool(u)
            and u["after"]["body"] == "smoke body v2"
            and (u["before"] or {}).get("body") == "smoke body v1",
            "Kafka: update has new body and full before-image (REPLICA IDENTITY FULL)",
        ),
        (
            bool(d) and d["after"] is None and (d["before"] or {}).get("body") == "smoke body v2",
            "Kafka: delete has full before-image and no after",
        ),
        (tombstone, "Kafka: tombstone follows the delete"),
    ]


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--timeout", type=float, default=30, help="seconds to wait per step")
    args = parser.parse_args()
    t = args.timeout

    topic, marker = settings.cdc_topic, f"smoke-{uuid.uuid4().hex[:8]}"
    results, searchable_ms = [], {}
    tap = Tap(topic, group=marker)
    indexes = Indexes(topic)
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    deleted = False

    def step(op: str, sql: str, want: list | None) -> None:
        """Run one change, wait for its Kafka event and, if indexing, for both stores."""
        result = psql(sql)
        if op == "c":
            tap.doc_id = int(result)
        event = tap.wait_for(op, t)
        if event is None or want is None:
            return
        expected = [(text, event["source"]["lsn"]) for text in want]
        ok = indexes.wait_for(tap.doc_id, expected, t)
        searchable_ms[op] = time.time() * 1000 - event["source"]["ts_ms"] if ok else None
        label = {
            "c": "insert searchable",
            "u": "update replaced the chunks",
            "d": "delete removed the chunks",
        }
        results.append((ok, f"Indexes: {label[op]} in OpenSearch and Qdrant"))

    def replay_insert(expected_state: list, label: str) -> None:
        key, value, partition = tap.raw["c"]
        # Same partition as the original: librdkafka's default partitioner differs from Kafka
        # Connect's murmur2, so relying on the key could send the copy to another partition.
        producer.produce(topic, key=key, value=value, partition=partition)
        producer.flush(10)
        ok = indexes.caught_up(t) and indexes.state(tap.doc_id) == (expected_state, expected_state)
        results.append((ok, f"Indexes: {label}"))

    try:
        indexing = indexes.indexer_running()
        step(
            "c",
            "INSERT INTO documents (tenant_id, title, body, acl_principals) "
            f"VALUES ('smoke', '{marker}', 'smoke body v1', '{{smoke-user}}') RETURNING id",
            ["smoke body v1"] if indexing else None,
        )
        step(
            "u",
            f"UPDATE documents SET body = 'smoke body v2' WHERE id = {tap.doc_id}",
            ["smoke body v2"] if indexing else None,
        )
        if indexing and "c" in tap.raw and (update := tap._find("u")):
            replay_insert(
                [("smoke body v2", update["source"]["lsn"])],
                "stale insert re-published after the update was skipped",
            )
        step("d", f"DELETE FROM documents WHERE id = {tap.doc_id}", [] if indexing else None)
        deleted = True
        tap.wait_for("tombstone", t)
        if indexing and "c" in tap.raw:
            replay_insert([], "stale insert re-published after the delete was skipped")
    except (RuntimeError, KafkaException) as exc:
        print(f"FAIL: {exc}\nIs the stack up? Check with: make up / docker compose ps")
        return 1
    finally:
        tap.consumer.close()
        indexes.close()
        if tap.doc_id is not None and not deleted:
            psql(f"DELETE FROM documents WHERE id = {tap.doc_id}")

    print(f"CDC smoke test: doc id {tap.doc_id}, title {marker}, topic {topic}")
    print(f"  {'op':<4}{'lsn':>14}{'commit->kafka':>16}{'commit->searchable':>21}")
    for e in tap.events:
        ms = searchable_ms.get(e["op"])
        shown = f"{ms:.0f} ms" if ms is not None else "-"
        print(f"  {e['op']:<4}{e['source']['lsn']:>14}{e['kafka_ms']:>13.0f} ms{shown:>21}")
    print(f"  tombstone: {'received' if tap.tombstone else 'missing'}")

    results = kafka_checks(tap.events, tap.tombstone, marker) + results
    for ok, label in results:
        print(f"  {'PASS' if ok else 'FAIL'}  {label}")
    if not indexing:
        print("  indexes: skipped (indexer not running; start it with make indexer)")

    passed = all(ok for ok, _ in results)
    print(f"RESULT: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
