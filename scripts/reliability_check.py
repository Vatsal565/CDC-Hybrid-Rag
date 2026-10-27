"""Phase 2 reliability check: failed events are recoverable from the DLT with no data loss.

Runs the real indexer code (loop, processor, stores, DLT parking, hiding, replayer) against
throwaway topics, indexes and consumer groups, so the live pipeline is untouched. Events are
real Debezium-format Avro messages serialized with the existing CDC schema (no new subjects).
Failures are both injected (a store wrapper that rejects chosen docs until "fixed") and real
(a blank-tenant row, a malformed message, the Qdrant container actually stopped).

Scenarios, each checked against a model of what the indexes must hold:
  1. baseline         20 docs indexed
  2. poison + replay  a rejected update, a malformed message and a blank-tenant update are
                      parked and their docs hidden while the rest of the batch applies; after
                      the fix, replay recovers the rejected one, the bad data is parked again
  3. stale replay     a parked update replayed after a newer one is skipped; a parked update
                      or insert replayed after a delete stays deleted
  4. unrecognised    an unknown error (a model or code fault) is retried before parking: a
                      transient one is applied with nothing parked; a persistent one is parked
                      after 5 retries, and replay recovers it once fixed
  5. Qdrant outage    the indexer pauses (no commit, nothing parked) while an ACL is narrowed
                      and docs change; once Qdrant is back everything lands
  6. OpenSearch out   the same with OpenSearch stopped and restarting (shard recovery included)
  7. schema change    (live stack, needs `make indexer` running) ADD COLUMN mid-stream, then
                      DROP COLUMN; events keep flowing into both stores. Skip with
                      --skip-schema-change.
  Both outages also briefly pause the live indexer, which resumes by itself. Skip them with
  --skip-outages: scenarios 1-4 are the DLT recovery checks `make eval` reruns (Phase 6), and
  touch nothing but throwaway topics, indexes and consumer groups.

Usage: python scripts/reliability_check.py [--skip-outages] [--skip-schema-change] [--json PATH]
exit 0 = all PASS
"""

import argparse
import json
import logging
import subprocess
import sys
import threading
import time
import uuid
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from opensearchpy import OpenSearch
from qdrant_client import QdrantClient, models

from common.config import settings
from services.dlt_replayer.replayer import read, republish
from services.indexer.chunking import split_text
from services.indexer.dlt import Hider, Parker
from services.indexer.embedder import Embedder
from services.indexer.errors import StoreError
from services.indexer.indexes import ensure_indexes
from services.indexer.loop import Indexer
from services.indexer.processor import BatchProcessor
from services.indexer.stores import OpenSearchChunks, OpenSearchVersions, QdrantChunks
from services.indexer.worker import Decoder

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ["docker", "compose", "-f", str(ROOT / "docker/docker-compose.yml")]
COMPOSE += ["--env-file", str(ROOT / ".env")]
log = logging.getLogger("reliability")
for noisy in ("httpx", "httpx2", "sentence_transformers"):
    logging.getLogger(noisy).setLevel(logging.WARNING)
logging.getLogger("opensearch").setLevel(logging.ERROR)  # a traceback per failed request


class Faults:
    """What the injected faults do. `rejected` docs get a recognised error (a store's 4xx);
    `broken` maps a doc to how many more writes fail with an unrecognised one (a model or code
    fault, e.g. RuntimeError); -1 means always."""

    def __init__(self):
        self.rejected: set[int] = set()
        self.broken: dict[int, int] = {}

    def check(self, chunks) -> None:
        docs = {c.doc_id for c in chunks}
        if docs & self.rejected:
            raise StoreError("injected rejection", statuses=(400,))
        for d in docs & set(self.broken):
            if self.broken[d] != 0:
                self.broken[d] -= 1 if self.broken[d] > 0 else 0
                raise RuntimeError("injected model fault")


class Faulty:
    """Wraps a store so upserts fail as `faults` says."""

    def __init__(self, store, faults: Faults):
        self.store, self.faults = store, faults

    def upsert(self, chunks, vectors):
        self.faults.check(chunks)
        self.store.upsert(chunks, vectors)

    def delete_older(self, docs):
        self.store.delete_older(docs)

    def delete_docs(self, doc_ids):
        self.store.delete_docs(doc_ids)


class Source:
    """Produces Debezium-shaped events for the throwaway topic, using the CDC schema."""

    def __init__(self, topic: str, registry: SchemaRegistryClient, template: dict):
        self.topic, self.template = topic, template
        self.producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
        self.lsn = 10_000_000_000

        def ser(kind):
            conf = {
                "auto.register.schemas": False,
                "use.latest.version": True,
                "subject.name.strategy": lambda ctx, rn: f"{settings.cdc_topic}-{kind}",
            }
            return AvroSerializer(registry, conf=conf)

        self.key_ser, self.value_ser = ser("key"), ser("value")

    def row(self, doc_id: int, body: str, acl=("group:Rel",), tenant="rel") -> dict:
        return {
            **self.template["after"],
            "id": doc_id,
            "tenant_id": tenant,
            "title": f"Reliability doc {doc_id}",
            "body": body,
            "acl_principals": list(acl),
            "source_type": "reliability",
            "source_id": f"rel/{doc_id}",
        }

    def send(self, doc_id: int, op: str, row: dict | None = None, raw_value: bytes | None = None):
        self.lsn += 100
        key = self.key_ser({"id": doc_id}, SerializationContext(self.topic, MessageField.KEY))
        if raw_value is None:
            value = self.value_ser(
                {
                    **self.template,
                    "op": op,
                    "before": None if op == "c" else self.row(doc_id, "before"),
                    "after": None if op == "d" else row,
                    "source": {
                        **self.template["source"],
                        "lsn": self.lsn,
                        "ts_ms": int(time.time() * 1000),
                    },
                    "ts_ms": int(time.time() * 1000),
                },
                SerializationContext(self.topic, MessageField.VALUE),
            )
        else:
            value = raw_value
        self.producer.produce(self.topic, key=key, value=value, partition=0)
        if op == "d":
            self.producer.produce(self.topic, key=key, value=None, partition=0)  # tombstone
        self.producer.flush(10)


class Check:
    def __init__(self):
        self.results: list[tuple[bool, str]] = []

    def __call__(self, ok: bool, label: str) -> None:
        self.results.append((bool(ok), label))
        print(f"  {'PASS' if ok else 'FAIL'}  {label}", flush=True)


def compose(*args: str) -> None:
    subprocess.run([*COMPOSE, *args], check=True, capture_output=True)


def template_event(registry: SchemaRegistryClient) -> dict:
    """An insert from the live CDC topic, as the shape for crafted events: a recent one, else
    the first one with today's columns (the topic keeps full history, so the HERB load's
    inserts are there; the last 50 events can be only canary updates and deletes)."""
    c = Consumer(
        {"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"rel-tpl-{uuid.uuid4()}"}
    )
    topic = settings.cdc_topic
    low, high = c.get_watermark_offsets(TopicPartition(topic, 0), timeout=10)
    de = AvroDeserializer(registry)
    try:
        for start, polls in ((max(high - 50, low), 200), (low, 2000)):
            c.assign([TopicPartition(topic, 0, start)])
            for _ in range(polls):
                m = c.poll(1.0)
                if m is None or m.error():
                    continue
                if m.value() is not None:  # not a tombstone
                    v = de(m.value(), SerializationContext(topic, MessageField.VALUE))
                    if v["op"] == "c" and "source_id" in v["after"]:
                        return v
                if m.offset() >= high - 1:
                    break
    finally:
        c.close()
    raise RuntimeError("no insert on the CDC topic to use as a template; run make smoke")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--skip-outages", action="store_true", help="scenarios 1-4 (and 7)")
    parser.add_argument("--skip-schema-change", action="store_true")
    parser.add_argument("--json", metavar="PATH", help="write the results as JSON")
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING, format="    %(levelname)s %(name)s: %(message)s")

    suffix = uuid.uuid4().hex[:8]
    topic, dlt = f"rel-{suffix}", f"rel-{suffix}.dlt"
    group, replayer_group = f"rel-{suffix}", f"rel-{suffix}-replayer"
    names = {
        "chunks_index": f"rel_chunks_{suffix}",
        "versions_index": f"rel_versions_{suffix}",
        "collection": f"rel_chunks_{suffix}",
    }
    registry = SchemaRegistryClient({"url": settings.schema_registry_url})
    template = template_event(registry)  # before creating anything that needs cleaning up
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    for f in admin.create_topics([NewTopic(t, 1, 1) for t in (topic, dlt)]).values():
        f.result()
    os_client = OpenSearch(settings.opensearch_url, timeout=60)
    qdrant = QdrantClient(url=settings.qdrant_url, timeout=60)
    embedder = Embedder()
    ensure_indexes(os_client, qdrant, embedder.dims, **names)

    faults = Faults()
    rejected = faults.rejected
    stores = [
        Faulty(OpenSearchChunks(os_client, names["chunks_index"]), faults),
        Faulty(QdrantChunks(qdrant, names["collection"]), faults),
    ]
    versions = OpenSearchVersions(os_client, names["versions_index"])
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    producer_conf = {  # as in services/indexer/worker.py
        "bootstrap.servers": settings.kafka_bootstrap,
        "acks": "all",
        "enable.idempotence": True,
        "message.max.bytes": 2 * 1024 * 1024,
    }
    parker = Parker(
        Producer(producer_conf),
        dlt,
        hider=Hider(stores, versions),
    )
    indexer = Indexer(
        consumer,
        Decoder(settings.schema_registry_url),
        BatchProcessor(stores, versions, embedder.embed),
        parker=parker,
    )
    source = Source(topic, registry, template)
    check, expected = Check(), {}  # doc_id -> (body, acl) the indexes must show, or None
    replayed_to = {0: 0}
    qdrant_stopped = opensearch_stopped = False

    def end_offset(t: str) -> int:
        return consumer.get_watermark_offsets(TopicPartition(t, 0), timeout=10)[1]

    def committed() -> int:
        return max(consumer.committed([TopicPartition(topic, 0)], timeout=10)[0].offset, 0)

    def drain(timeout: float = 120) -> None:
        target, deadline = end_offset(topic), time.monotonic() + timeout
        while committed() < target and time.monotonic() < deadline:
            indexer.step()

    def dlt_records() -> list:
        c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": replayer_group})
        try:
            return read(c, dlt, {0: 0})
        finally:
            c.close()

    def replay_pending() -> int:
        c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": replayer_group})
        try:
            records = read(c, dlt, dict(replayed_to))
        finally:
            c.close()
        if records:
            republish(source.producer, records, dlt, target_topic=topic)
            replayed_to[0] = records[-1].dlt_offset + 1
        return len(records)

    def state(doc_id: int):
        os_client.indices.refresh(index=names["chunks_index"])
        hits = os_client.search(
            index=names["chunks_index"],
            body={"query": {"term": {"doc_id": doc_id}}, "sort": ["chunk_no"], "size": 50},
        )["hits"]["hits"]
        points, _ = qdrant.scroll(
            names["collection"],
            scroll_filter=models.Filter(
                must=[models.FieldCondition(key="doc_id", match=models.MatchValue(value=doc_id))]
            ),
            limit=50,
            with_payload=True,
        )
        qd = sorted(points, key=lambda p: p.payload["chunk_no"])
        as_os = [(h["_source"]["text"], tuple(h["_source"]["acl"])) for h in hits]
        as_qd = [(p.payload["text"], tuple(p.payload["acl"])) for p in qd]
        return as_os, as_qd

    def reconciled(docs) -> list[int]:
        bad = []
        for d in docs:
            want = expected.get(d)
            want_chunks = [] if want is None else [(t, want[1]) for t in split_text(want[0])]
            if state(d) != (want_chunks, want_chunks):
                bad.append(d)
        return bad

    def put(doc_id: int, op: str, body: str, acl=("group:Rel",)) -> None:
        source.send(doc_id, op, source.row(doc_id, body, acl))
        expected[doc_id] = (body, tuple(acl))

    try:
        print("1. baseline", flush=True)
        for d in range(1, 21):
            put(d, "c", f"doc {d} version one: renewal terms, pricing, support SLA")
        drain()
        check(not reconciled(range(1, 21)), "20 docs indexed in both stores")

        print("2. poison events: park, hide, keep the rest flowing, recover by replay", flush=True)
        for d in (21, 22, 23):
            put(d, "c", f"doc {d} original text")
        drain()
        rejected.add(21)  # the store refuses doc 21 until it's "fixed"
        source.send(21, "u", source.row(21, "doc 21 corrected text"))
        source.send(22, "u", raw_value=b"\x00not avro at all")  # malformed message
        source.send(23, "u", source.row(23, "blank tenant", tenant=""))  # bad row
        for d in (1, 2):
            put(d, "u", f"doc {d} version two, in the same batch as the bad events")
        drain()
        parked = dlt_records()
        check(len(parked) == 3, f"3 events parked in the DLT (got {len(parked)})")
        hidden = {r.doc_id for r in parked if r.headers.get("dlt.hidden") == "true"}
        check(hidden == {21, 22, 23}, f"docs 21, 22, 23 hidden (got {sorted(hidden)})")
        for d in (21, 22, 23):
            expected[d] = None
        check(
            not reconciled([1, 2, 21, 22, 23]), "the rest of the batch applied; parked docs hidden"
        )
        check(committed() == end_offset(topic), "every offset committed, parked ones included")

        rejected.discard(21)  # the fix
        sent = replay_pending()
        drain()
        expected[21] = ("doc 21 corrected text", ("group:Rel",))
        check(sent == 3, f"replay re-sent the 3 pending events (got {sent})")
        check(not reconciled([21]), "doc 21 recovered from the DLT: no data loss")
        check(len(dlt_records()) == 5, "the malformed and blank-tenant events were parked again")
        check(not reconciled([22, 23]), "docs 22 and 23 stay hidden until their data is fixed")

        put(22, "u", "doc 22 fixed at the source")
        drain()
        replay_pending()  # re-sends the re-parked undecodable copy of doc 22's old event
        drain()
        check(not reconciled([22, 23]), "a replayed undecodable copy doesn't re-hide doc 22")

        print("3. stale replays through the DLT", flush=True)
        put(30, "c", "doc 30 v1")
        put(31, "c", "doc 31 v1")
        drain()
        rejected.update({30, 31, 32})
        source.send(30, "u", source.row(30, "doc 30 v2 (parked)"))
        source.send(31, "u", source.row(31, "doc 31 v2 (parked)"))
        source.send(32, "c", source.row(32, "doc 32 inserted (parked)"))
        drain()
        rejected.difference_update({30, 31, 32})
        put(30, "u", "doc 30 v3, newer than the parked update")
        source.send(31, "d")
        source.send(32, "d")
        expected[31] = expected[32] = None
        drain()
        replay_pending()
        drain()
        check(not reconciled([30]), "replayed older update skipped: doc 30 keeps v3")
        check(not reconciled([31]), "replayed update after a delete skipped: doc 31 stays deleted")
        check(not reconciled([32]), "replayed insert after a delete skipped: doc 32 stays deleted")

        print("4. unrecognised errors are retried before anything is parked", flush=True)
        put(50, "c", "doc 50 v1")
        put(51, "c", "doc 51 v1")
        drain()
        parked_before = len(dlt_records())
        faults.broken[50] = 3  # e.g. the GPU out of memory for a moment
        put(50, "u", "doc 50 v2, written through a transient fault")
        drain()
        check(not reconciled([50]), "a transient unrecognised error: retried, then applied")
        check(len(dlt_records()) == parked_before, "and nothing was parked or hidden for it")
        faults.broken[51] = -1  # persistent
        source.send(51, "u", source.row(51, "doc 51 v2 (persistent fault)"))
        drain()
        parked51 = [r for r in dlt_records() if r.doc_id == 51]
        attempts = parked51[0].headers.get("dlt.attempts") if parked51 else None
        check(attempts == "6", f"a persistent one is parked after 5 retries (attempts={attempts})")
        expected[51] = None
        check(not reconciled([51]), "and doc 51 is hidden meanwhile")
        del faults.broken[51]
        replay_pending()
        drain()
        expected[51] = ("doc 51 v2 (persistent fault)", ("group:Rel",))
        check(not reconciled([51]), "after the fix, replay applies it: no data loss")

        if not args.skip_outages:
            print("5. outage: Qdrant stopped while docs change and an ACL is narrowed", flush=True)
            put(40, "c", "doc 40 shared with two groups", acl=("group:A", "group:B"))
            drain()
            parked_before, retries_before = len(dlt_records()), indexer.totals.retries
            compose("stop", "qdrant")
            qdrant_stopped = True
            put(40, "u", "doc 40 shared with two groups", acl=("group:B",))  # revoke group:A
            for d in range(3, 8):
                put(d, "u", f"doc {d} written during the outage")
            observed = {}

            def bring_back():
                time.sleep(8)
                # A separate client: the main thread's consumer is busy inside the retry loop.
                probe = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": group})
                try:
                    tp = TopicPartition(topic, 0)
                    observed["committed"] = max(probe.committed([tp], timeout=10)[0].offset, 0)
                    observed["end"] = probe.get_watermark_offsets(tp, timeout=10)[1]
                finally:
                    probe.close()
                observed["parked"] = len(dlt_records())
                compose("start", "qdrant")

            restorer = threading.Thread(target=bring_back)
            restorer.start()
            drain(timeout=180)
            restorer.join()
            qdrant_stopped = opensearch_stopped = False
            check(
                observed["committed"] < observed["end"], "nothing committed while Qdrant was down"
            )
            check(observed["parked"] == parked_before, "nothing parked because of the outage")
            check(indexer.totals.retries > retries_before, "the indexer retried with backoff")
            check(not reconciled([40, *range(3, 8)]), "after recovery: all changes in both stores")
            check(
                state(40)[1] == [("doc 40 shared with two groups", ("group:B",))],
                "group:A revoked in Qdrant too",
            )

            print("6. outage: OpenSearch stopped (and restarting) while docs change", flush=True)
            parked_before, retries_before = len(dlt_records()), indexer.totals.retries
            compose("stop", "opensearch")
            opensearch_stopped = True
            for d in range(8, 13):
                put(d, "u", f"doc {d} written while OpenSearch was down")
            observed = {}

            def bring_back_opensearch():
                time.sleep(8)
                probe = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": group})
                try:
                    tp = TopicPartition(topic, 0)
                    observed["committed"] = max(probe.committed([tp], timeout=10)[0].offset, 0)
                    observed["end"] = probe.get_watermark_offsets(tp, timeout=10)[1]
                finally:
                    probe.close()
                observed["parked"] = len(dlt_records())
                compose("start", "opensearch")

            restorer = threading.Thread(target=bring_back_opensearch)
            restorer.start()
            drain(timeout=300)  # includes OpenSearch's restart and shard recovery
            restorer.join()
            opensearch_stopped = False
            check(
                observed["committed"] < observed["end"],
                "nothing committed while OpenSearch was down",
            )
            check(observed["parked"] == parked_before, "nothing parked because of the outage")
            check(indexer.totals.retries > retries_before, "the indexer retried with backoff")
            check(not reconciled(range(8, 13)), "after recovery: all changes in both stores")

        if not args.skip_schema_change:
            print("7. schema change mid-stream (live stack)", flush=True)
            schema_change(check)
    finally:
        if qdrant_stopped:
            compose("start", "qdrant")
        if opensearch_stopped:
            compose("start", "opensearch")
        consumer.close()
        for f in admin.delete_topics([topic, dlt]).values():
            f.result()
        for g, f in admin.delete_consumer_groups([group, replayer_group]).items():
            try:
                f.result()
            except KafkaException as exc:  # a group that never committed doesn't exist
                log.debug("consumer group %s not deleted: %s", g, exc)
        os_client.indices.delete(
            index=[names["chunks_index"], names["versions_index"]], ignore_unavailable=True
        )
        if qdrant.collection_exists(names["collection"]):
            qdrant.delete_collection(names["collection"])

    passed = all(ok for ok, _ in check.results)
    print(
        f"RESULT: {'PASS' if passed else 'FAIL'} ({sum(ok for ok, _ in check.results)}/{len(check.results)})"
    )
    if args.json:
        summary = {
            "ok": passed,
            "checks": len(check.results),
            "passed": sum(ok for ok, _ in check.results),
            "failed": [label for ok, label in check.results if not ok],
            "outages": not args.skip_outages,
            "schema_change": not args.skip_schema_change,
        }
        Path(args.json).write_text(json.dumps(summary, indent=1))
    return 0 if passed else 1


def schema_change(check: Check) -> None:
    """ALTER TABLE on the live table while the live indexer runs; it must keep applying."""
    import psycopg

    os_client = OpenSearch(settings.opensearch_url)
    qdrant = QdrantClient(url=settings.qdrant_url)

    def indexed(doc_id: int, timeout: float = 20) -> bool:
        """In both stores."""
        match = models.Filter(
            must=[models.FieldCondition(key="doc_id", match=models.MatchValue(value=doc_id))]
        )
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            os_client.indices.refresh(index=settings.chunks_index)
            body = {"query": {"term": {"doc_id": doc_id}}}
            in_os = os_client.count(index=settings.chunks_index, body=body)["count"]
            in_qd = qdrant.count(settings.qdrant_collection, count_filter=match).count
            if in_os and in_qd:
                return True
            time.sleep(0.5)
        return False

    insert = (
        "INSERT INTO documents (tenant_id, title, body, acl_principals) "
        "VALUES ('smoke', %s, 'schema change probe', '{smoke-user}') RETURNING id"
    )
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as pg:
        ids = []
        try:
            pg.execute("ALTER TABLE documents ADD COLUMN IF NOT EXISTS reliability_probe TEXT")
            ids.append(pg.execute(insert, ("after ADD COLUMN",)).fetchone()[0])
            check(indexed(ids[-1]), "a row written after ADD COLUMN is indexed")
            pg.execute("ALTER TABLE documents DROP COLUMN IF EXISTS reliability_probe")
            ids.append(pg.execute(insert, ("after DROP COLUMN",)).fetchone()[0])
            check(indexed(ids[-1]), "a row written after DROP COLUMN is indexed")
        finally:
            pg.execute("ALTER TABLE documents DROP COLUMN IF EXISTS reliability_probe")
            for i in ids:
                pg.execute("DELETE FROM documents WHERE id = %s", (i,))


if __name__ == "__main__":
    sys.exit(main())
