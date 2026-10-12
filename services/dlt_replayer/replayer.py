"""Read parked events from the DLT and send them back to the CDC topic.

Replay re-publishes the original key and value bytes to the original topic *and partition*
(librdkafka's default partitioner differs from Kafka Connect's, so relying on the key could
pick another partition). It never writes to OpenSearch or Qdrant: the indexer stays the only
writer and its version check decides whether each replayed event still applies (decision #2).
Progress is the `dlt-replayer` consumer group's committed offset on the DLT.
"""

from dataclasses import dataclass, field


@dataclass
class Record:
    dlt_partition: int
    dlt_offset: int
    key: bytes | None
    value: bytes | None
    headers: dict[str, str] = field(default_factory=dict)

    @property
    def doc_id(self) -> int | None:
        return int(self.headers["dlt.doc_id"]) if "dlt.doc_id" in self.headers else None

    @property
    def origin(self) -> tuple[str, int, int]:
        h = self.headers
        return h["dlt.topic"], int(h["dlt.partition"]), int(h["dlt.offset"])


def to_record(msg) -> Record:
    headers = {k: (v.decode() if v is not None else "") for k, v in (msg.headers() or [])}
    return Record(msg.partition(), msg.offset(), msg.key(), msg.value(), headers)


def read(consumer, topic: str, start: dict[int, int], poll=1.0, timeout=60.0) -> list[Record]:
    """Every record from `start` (partition -> first offset) to the end as of now."""
    import time

    from confluent_kafka import TopicPartition

    ends = {}
    for p, first in start.items():
        low, high = consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if high > max(low, first):
            ends[p] = high
    if not ends:
        return []
    consumer.assign([TopicPartition(topic, p, max(start[p], 0)) for p in ends])
    records, done = [], set()
    deadline = time.monotonic() + timeout
    while len(done) < len(ends):
        if time.monotonic() > deadline:
            raise TimeoutError(f"reading {topic}: no end after {timeout:.0f}s")
        msg = consumer.poll(poll)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(f"reading {topic}: {msg.error()}")
        records.append(to_record(msg))
        if msg.offset() + 1 >= ends[msg.partition()]:
            done.add(msg.partition())
    return sorted(records, key=lambda r: (r.dlt_partition, r.dlt_offset))


def republish(producer, records: list[Record], dlt_topic: str, target_topic: str) -> int:
    """Send each record back to where it came from; raise unless every send is acknowledged.
    Only records that came from `target_topic` are accepted: the destination comes from a
    header, and anyone able to write the DLT must not be able to aim the replayer elsewhere."""
    for r in records:
        if r.origin[0] != target_topic:
            raise ValueError(
                f"{dlt_topic}:{r.dlt_partition}:{r.dlt_offset} came from {r.origin[0]!r}, "
                f"not {target_topic!r}: refusing to replay it"
            )
    failed: list[str] = []

    def delivered(err, _msg):
        if err is not None:
            failed.append(str(err))

    for r in records:
        topic, partition, _ = r.origin
        producer.produce(
            topic,
            key=r.key,
            value=r.value,
            partition=partition,
            headers=[("dlt.replayed_from", f"{dlt_topic}:{r.dlt_partition}:{r.dlt_offset}")],
            on_delivery=delivered,
        )
    if producer.flush(30) or failed:
        raise RuntimeError(f"replay not acknowledged: {failed[:3] or 'flush timeout'}")
    return len(records)
