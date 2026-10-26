"""Indexer service wiring: Kafka consumer, Avro decoding, stores and signal handling.

The consume -> apply -> commit loop itself, with retries during outages, is in loop.py.
Offsets are committed only after a batch is fully applied (implementation_plan.md decision #4)
and only for partitions this instance still owns.
"""

import dataclasses
import logging
import signal

from confluent_kafka import Consumer, Message, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, ConfigResource, NewTopic, ResourceType
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from opensearchpy import OpenSearch
from prometheus_client import start_http_server
from qdrant_client import QdrantClient

from common.config import settings
from services.indexer.dlt import Hider, Parker, replayed
from services.indexer.embedder import Embedder
from services.indexer.errors import IndexStateError
from services.indexer.events import BadEvent, ChangeEvent, from_debezium
from services.indexer.failures import Failure, classify
from services.indexer.indexes import (
    check_source,
    ensure_indexes,
    postgres_state,
    protect_from_auto_create,
)
from services.indexer.loop import Indexer
from services.indexer.metrics import PAUSED
from services.indexer.offsets import behind_retention
from services.indexer.processor import BatchProcessor
from services.indexer.stores import OpenSearchChunks, OpenSearchVersions, QdrantChunks
from services.indexer.telemetry import DltBacklog, Telemetry

log = logging.getLogger("indexer")


class Decoder:
    def __init__(self, registry_url: str):
        registry = SchemaRegistryClient({"url": registry_url})
        self.key_de, self.value_de = AvroDeserializer(registry), AvroDeserializer(registry)

    def __call__(self, msg: Message) -> ChangeEvent | None:
        """A malformed message becomes a BadEvent (parked, with its doc id when the key is
        readable); a Schema Registry outage propagates as a systemic error and is retried."""
        topic = msg.topic()
        try:
            key = self.key_de(msg.key(), SerializationContext(topic, MessageField.KEY))
        except Exception as exc:
            if classify(exc) is not Failure.POISON:
                raise
            raise BadEvent(f"key can't be decoded ({type(exc).__name__})") from None
        value = None
        if msg.value() is not None:
            try:
                value = self.value_de(msg.value(), SerializationContext(topic, MessageField.VALUE))
            except Exception as exc:
                if classify(exc) is not Failure.POISON:
                    raise
                doc_id = key.get("id") if isinstance(key, dict) else None
                raise BadEvent(
                    f"value can't be decoded ({type(exc).__name__})", doc_id=doc_id
                ) from None
        try:
            event = from_debezium(key, value)
        except BadEvent:
            raise
        except (KeyError, TypeError, ValueError, AttributeError) as exc:
            # The envelope isn't shaped as expected (e.g. a renamed key column). Keep the doc id
            # when the key gave one, so the event can still be parked and its doc hidden.
            doc_id = key.get("id") if isinstance(key, dict) else None
            raise BadEvent(
                f"event can't be interpreted ({type(exc).__name__})", doc_id=doc_id
            ) from None
        if event is not None and replayed(msg):
            event = dataclasses.replace(event, replayed=True)
        return event


def build_processor() -> BatchProcessor:
    embedder = Embedder()
    os_client = OpenSearch(settings.opensearch_url, timeout=60)
    qdrant = QdrantClient(url=settings.qdrant_url, timeout=60)
    created = ensure_indexes(os_client, qdrant, embedder.dims)
    protect_from_auto_create(os_client, settings.chunks_index, settings.versions_index)
    system_id, wal_lsn = postgres_state()
    if check_source(os_client, system_id, wal_lsn=wal_lsn):
        created.append("doc_versions bound to this Postgres cluster")
    if created:
        log.info("created %s", ", ".join(created))
    log.info("embedding with %s on %s", settings.embedding_model, embedder.device)
    return BatchProcessor(
        [OpenSearchChunks(os_client), QdrantChunks(qdrant)],
        OpenSearchVersions(os_client),
        embedder.embed,
    )


class Assignment:
    """Rebalance callbacks. A partition whose committed offset is older than what Kafka still
    retains would silently skip deleted events (auto.offset.reset), so that stops the service."""

    def __init__(self):
        self.problem: str | None = None

    def on_assign(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        for c in consumer.committed(partitions, timeout=10):
            low, _ = consumer.get_watermark_offsets(c, timeout=10)
            if behind_retention(c.offset, low):
                self.problem = (
                    f"{c.topic}[{c.partition}]: committed offset {c.offset} is below the oldest "
                    f"retained offset {low}; events were lost to retention, rebuild the indexes"
                )
        log.info("assigned %s", [f"{p.topic}[{p.partition}]" for p in partitions])

    def on_revoke(self, consumer: Consumer, partitions: list[TopicPartition]) -> None:
        log.info("revoked %s", [f"{p.topic}[{p.partition}]" for p in partitions])

    def check(self) -> None:
        if self.problem:
            raise RuntimeError(self.problem)


DLT_MAX_BYTES = 2 * 1024 * 1024  # a ~1 MB CDC record plus DLT headers


def ensure_dlt_topic(topic: str = settings.dlt_topic) -> None:
    """Parked events must outlive any outage until someone replays them. If the indexer started
    before ensure-topics.sh, broker auto-create would give the DLT 7-day retention, so create
    it here when missing, and refuse to run on a DLT that would expire or reject records."""
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    configs = {
        "retention.ms": "-1",
        "retention.bytes": "-1",
        "max.message.bytes": str(DLT_MAX_BYTES),
    }
    if topic not in admin.list_topics(timeout=10).topics:
        admin.create_topics([NewTopic(topic, 1, 1, config=configs)])[topic].result()
        log.info("created DLT topic %s", topic)
        return
    resource = ConfigResource(ResourceType.TOPIC, topic)
    actual = admin.describe_configs([resource])[resource].result()
    retention = actual["retention.ms"].value
    max_bytes = int(actual["max.message.bytes"].value)
    if retention != "-1" or max_bytes < DLT_MAX_BYTES:
        raise IndexStateError(
            f"DLT topic {topic} has retention.ms={retention}, max.message.bytes={max_bytes}; "
            f"parked events could expire or be rejected: run scripts/ensure-topics.sh"
        )


def run() -> None:
    ensure_dlt_topic()
    processor = build_processor()
    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "group.id": settings.indexer_group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    assignment = Assignment()
    consumer.subscribe(
        [settings.cdc_topic], on_assign=assignment.on_assign, on_revoke=assignment.on_revoke
    )

    stopping = False

    def stop(*_):
        nonlocal stopping
        stopping = True
        log.info("stopping after the current batch")

    signal.signal(signal.SIGINT, stop)
    signal.signal(signal.SIGTERM, stop)

    dlt_producer = Producer(
        {
            "bootstrap.servers": settings.kafka_bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            # A CDC record can be up to ~1 MB (Connect's max.request.size) plus DLT headers.
            "message.max.bytes": DLT_MAX_BYTES,
        }
    )
    backlog = DltBacklog(
        settings.kafka_bootstrap, settings.dlt_topic, settings.dlt_replayer_group_id
    )
    indexer = Indexer(
        consumer,
        Decoder(settings.schema_registry_url),
        processor,
        parker=Parker(
            dlt_producer,
            settings.dlt_topic,
            hider=Hider(processor.stores, processor.versions),
        ),
        stopping=lambda: stopping,
        check=assignment.check,
        telemetry=Telemetry(backlog),
    )
    PAUSED.set_function(indexer.paused_for)
    if settings.indexer_metrics_port:
        # Loopback only, like every other port here; Prometheus (in Docker) reaches it through
        # host.docker.internal. Counts and timings only, never row content.
        start_http_server(settings.indexer_metrics_port, addr="127.0.0.1")
        log.info("metrics on 127.0.0.1:%d/metrics", settings.indexer_metrics_port)
    log.info("consuming %s as group %s", settings.cdc_topic, settings.indexer_group_id)
    try:
        indexer.run()
    finally:
        consumer.close()
        backlog.close()
        t = indexer.totals
        log.info(
            "stopped: %d messages, %d applied, %d chunks, %d parked, %d retries",
            t.messages,
            t.applied,
            t.chunks,
            t.parked,
            t.retries,
        )
