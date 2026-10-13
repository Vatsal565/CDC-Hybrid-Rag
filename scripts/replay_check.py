"""Phase 1 replay check: replaying the CDC topic must leave the indexes unchanged.

--mode over     Re-consume the whole topic (new consumer group) through the processor against
                the live indexes. Every event must be skipped as not newer, and both stores
                must be unchanged. Stop `make indexer` first: the processor assumes it is the
                only writer.
--mode rebuild  Consume the whole topic into throwaway indexes, then compare them with the live
                ones: same chunk ids, text, metadata and LSNs; vectors equal within float
                tolerance (GPU batching can change the last digits). Nothing else may write to
                Postgres meanwhile; the running indexer is fine.
Both modes refuse to start while the canary (`make canary`) is writing: stop it first.

Usage: python scripts/replay_check.py --mode over|rebuild    exit 0 = identical, 1 = not
"""

import argparse
import logging
import math
import sys
import time
import uuid

from confluent_kafka import OFFSET_BEGINNING, Consumer, TopicPartition
from confluent_kafka.admin import AdminClient
from opensearchpy import OpenSearch, helpers
from qdrant_client import QdrantClient

from common import canary
from common.config import settings
from services.indexer.embedder import Embedder
from services.indexer.indexes import ensure_indexes
from services.indexer.loop import Indexer
from services.indexer.processor import BatchProcessor
from services.indexer.stores import OpenSearchChunks, OpenSearchVersions, QdrantChunks
from services.indexer.worker import Decoder

for noisy in ("httpx", "httpx2"):
    logging.getLogger(noisy).setLevel(logging.WARNING)


def snapshot(os_client: OpenSearch, qdrant: QdrantClient, index: str, collection: str):
    os_client.indices.refresh(index=index)
    os_docs = {h["_id"]: h["_source"] for h in helpers.scan(os_client, index=index, size=2000)}
    points, offset = {}, None
    while True:
        page, offset = qdrant.scroll(
            collection, limit=2000, offset=offset, with_payload=True, with_vectors=True
        )
        for p in page:
            points[f"{p.payload['doc_id']}:{p.payload['chunk_no']}"] = (p.payload, p.vector)
        if offset is None:
            return os_docs, points


def canary_running() -> bool:
    """True if the canary row changed recently: its writes would make the indexes differ."""
    import psycopg

    with psycopg.connect(settings.postgres_dsn) as conn:
        row = conn.execute(
            "SELECT now() - max(updated_at) < make_interval(secs => %s) FROM documents "
            "WHERE tenant_id = %s",
            (3 * settings.canary_interval_s, canary.TENANT),
        ).fetchone()
    return bool(row[0])


def replay(processor: BatchProcessor) -> tuple[int, int, int]:
    """Feed the whole topic through the processor; return (messages, applied, skipped)."""
    consumer = Consumer(
        {"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"replay-{uuid.uuid4()}"}
        | {"enable.auto.commit": False}
    )
    topic = settings.cdc_topic
    parts = consumer.list_topics(topic, timeout=10).topics[topic].partitions
    marks = {p: consumer.get_watermark_offsets(TopicPartition(topic, p)) for p in parts}
    ends = {p: high for p, (low, high) in marks.items() if high > low}  # skip empty partitions
    consumer.assign([TopicPartition(topic, p, OFFSET_BEGINNING) for p in parts])
    # Indexer's batching and decoding, but no commits: this consumer is assigned, not subscribed.
    reader = Indexer(consumer, Decoder(settings.schema_registry_url), processor)
    messages = applied = skipped = 0
    try:
        while any(
            consumer.position([TopicPartition(topic, p)])[0].offset < end for p, end in ends.items()
        ):
            batch = reader.next_batch()
            result = reader.apply(batch)
            messages += len(batch)
            applied += result.applied
            skipped += result.skipped
    finally:
        consumer.close()
    return messages, applied, skipped


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    return dot / (math.sqrt(sum(x * x for x in a)) * math.sqrt(sum(y * y for y in b)))


def compare(live, other, exact_vectors: bool) -> list[str]:
    (os_live, qd_live), (os_other, qd_other) = live, other
    problems = []
    if os_live.keys() != os_other.keys():
        problems.append(f"OpenSearch chunk ids differ: {len(os_live)} vs {len(os_other)}")
    elif diff := [k for k in os_live if os_live[k] != os_other[k]]:
        problems.append(f"OpenSearch: {len(diff)} chunks differ, e.g. {diff[:3]}")
    if qd_live.keys() != qd_other.keys():
        problems.append(f"Qdrant chunk ids differ: {len(qd_live)} vs {len(qd_other)}")
    else:
        payload_diff = [k for k in qd_live if qd_live[k][0] != qd_other[k][0]]
        if payload_diff:
            problems.append(f"Qdrant: {len(payload_diff)} payloads differ, e.g. {payload_diff[:3]}")
        if exact_vectors:
            vec_diff = [k for k in qd_live if qd_live[k][1] != qd_other[k][1]]
        else:
            vec_diff = [k for k in qd_live if cosine(qd_live[k][1], qd_other[k][1]) < 0.9999]
        if vec_diff:
            problems.append(f"Qdrant: {len(vec_diff)} vectors differ, e.g. {vec_diff[:3]}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--mode", choices=["over", "rebuild"], required=True)
    args = parser.parse_args()

    if canary_running():
        print(
            "refusing while the canary is writing (its changes would show as differences); stop it"
        )
        return 1
    if args.mode == "over":
        admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
        group = admin.describe_consumer_groups([settings.indexer_group_id])
        if group[settings.indexer_group_id].result(timeout=10).members:
            print("refusing --mode over while the indexer is running (one writer only); stop it")
            return 1

    os_client = OpenSearch(settings.opensearch_url, timeout=120)
    qdrant = QdrantClient(url=settings.qdrant_url, timeout=120)
    live = snapshot(os_client, qdrant, settings.chunks_index, settings.qdrant_collection)
    print(f"live indexes: {len(live[0])} OpenSearch chunks, {len(live[1])} Qdrant points")
    embedder = Embedder()
    started = time.perf_counter()

    if args.mode == "over":
        processor = BatchProcessor(
            [OpenSearchChunks(os_client), QdrantChunks(qdrant)],
            OpenSearchVersions(os_client),
            embedder.embed,
        )
        messages, applied, skipped = replay(processor)
        after = snapshot(os_client, qdrant, settings.chunks_index, settings.qdrant_collection)
        problems = compare(live, after, exact_vectors=True)
        if applied:
            problems.insert(0, f"{applied} events were applied; all should have been skipped")
    else:
        suffix = uuid.uuid4().hex[:8]
        names = {
            "chunks_index": f"replay_chunks_{suffix}",
            "versions_index": f"replay_versions_{suffix}",
            "collection": f"replay_chunks_{suffix}",
        }
        ensure_indexes(os_client, qdrant, embedder.dims, **names)
        try:
            processor = BatchProcessor(
                [
                    OpenSearchChunks(os_client, names["chunks_index"]),
                    QdrantChunks(qdrant, names["collection"]),
                ],
                OpenSearchVersions(os_client, names["versions_index"]),
                embedder.embed,
            )
            messages, applied, skipped = replay(processor)
            rebuilt = snapshot(os_client, qdrant, names["chunks_index"], names["collection"])
            problems = compare(live, rebuilt, exact_vectors=False)
        finally:
            os_client.indices.delete(index=[names["chunks_index"], names["versions_index"]])
            qdrant.delete_collection(names["collection"])

    print(
        f"replayed {messages} messages in {time.perf_counter() - started:.0f}s: "
        f"{applied} applied, {skipped} skipped"
    )
    for problem in problems:
        print(f"  FAIL  {problem}")
    print(f"RESULT: {'FAIL' if problems else 'PASS'} ({args.mode})")
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main())
