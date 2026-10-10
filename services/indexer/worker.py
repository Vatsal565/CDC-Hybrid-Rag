"""Indexer service: consume CDC events from Kafka and apply them to OpenSearch and Qdrant.

Offsets are committed only after a batch is fully applied (implementation_plan.md decision #4).
Until retries and the DLT exist (Phase 2), a failure stops the service without committing,
so a restart resumes from the last committed batch and nothing is lost.
"""

import logging
import signal
import time

from confluent_kafka import Consumer, KafkaException, Message
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from opensearchpy import OpenSearch
from qdrant_client import QdrantClient

from common.config import settings
from services.indexer.embedder import Embedder
from services.indexer.events import ChangeEvent, from_debezium
from services.indexer.indexes import ensure_indexes
from services.indexer.processor import BatchProcessor
from services.indexer.stores import OpenSearchChunks, OpenSearchVersions, QdrantChunks

log = logging.getLogger("indexer")
MAX_BATCH = 500


class Decoder:
    def __init__(self, registry_url: str):
        registry = SchemaRegistryClient({"url": registry_url})
        self.key_de, self.value_de = AvroDeserializer(registry), AvroDeserializer(registry)

    def __call__(self, msg: Message) -> ChangeEvent | None:
        topic = msg.topic()
        key = self.key_de(msg.key(), SerializationContext(topic, MessageField.KEY))
        value = None
        if msg.value() is not None:
            value = self.value_de(msg.value(), SerializationContext(topic, MessageField.VALUE))
        return from_debezium(key, value)


def build_processor() -> BatchProcessor:
    embedder = Embedder()
    os_client = OpenSearch(settings.opensearch_url, timeout=60)
    qdrant = QdrantClient(url=settings.qdrant_url, timeout=60)
    created = ensure_indexes(os_client, qdrant, embedder.dims)
    if created:
        log.info("created %s", ", ".join(created))
    log.info("embedding with %s on %s", settings.embedding_model, embedder.device)
    return BatchProcessor(
        [OpenSearchChunks(os_client), QdrantChunks(qdrant)],
        OpenSearchVersions(os_client),
        embedder.embed,
    )


def next_batch(consumer: Consumer) -> list[Message]:
    """Block up to 1s for the first message, then take whatever else is already buffered."""
    first = consumer.poll(1.0)
    if first is None:
        return []
    batch = [first, *consumer.consume(num_messages=MAX_BATCH - 1, timeout=0)]
    good = []
    for msg in batch:
        if msg.error():
            if msg.error().fatal():
                raise KafkaException(msg.error())
            log.warning("kafka: %s", msg.error())  # transient; librdkafka retries
        else:
            good.append(msg)
    return good


def run() -> None:
    processor = build_processor()
    decode = Decoder(settings.schema_registry_url)
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.indexer_group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([settings.cdc_topic])

    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True
        log.info("stopping after the current batch")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    totals = {"events": 0, "applied": 0, "chunks": 0}
    log.info("consuming %s as group %s", settings.cdc_topic, settings.indexer_group_id)
    try:
        while not stopping:
            messages = next_batch(consumer)
            if not messages:
                continue
            started = time.perf_counter()
            events = [e for e in map(decode, messages) if e is not None]
            result = processor.process(events)
            consumer.commit(asynchronous=False)
            totals["events"] += len(messages)
            totals["applied"] += result.applied
            totals["chunks"] += result.chunks
            log.info(
                "batch: %d messages, %d applied (%d deletes), %d skipped, %d chunks "
                "in %.0f ms; max commit->indexed lag %.1fs",
                len(messages),
                result.applied,
                result.deleted,
                result.skipped,
                result.chunks,
                (time.perf_counter() - started) * 1000,
                result.max_lag_ms / 1000,
            )
    finally:
        consumer.close()
        log.info("stopped: %(events)d messages, %(applied)d applied, %(chunks)d chunks", totals)
