"""Indexer gauges that need a question to Kafka: consumer lag and pending DLT records.

`Telemetry.tick` is called from the consume loop (also while it waits out an outage) and asks
Kafka at most every `every_s`; a failed question is logged once per streak and never stops the
indexer. Lag is measured against what this instance has committed, so a batch stuck behind an
outage shows as lag rather than being hidden by the consumer's read position.
"""

import logging
import time
from collections.abc import Callable

from services.indexer.metrics import DLT_PENDING, LAG

log = logging.getLogger("indexer")

OFFSET_INVALID = -1001  # confluent_kafka.OFFSET_INVALID: "no offset", used to name a partition


class DltBacklog:
    """Parked records the replayer hasn't replayed yet: the DLT's end offset minus the
    `dlt-replayer` group's committed offset, the same "pending" as `make dlt-list`. A targeted
    replay (--doc-id) records no progress, so it leaves its records counted until a full one."""

    def __init__(self, bootstrap: str, topic: str, group: str):
        self.bootstrap, self.topic, self.group = bootstrap, topic, group
        self.consumer = None

    def __call__(self) -> int:
        from confluent_kafka import Consumer, TopicPartition

        if self.consumer is None:  # never subscribes, so it doesn't join the replayer's group
            self.consumer = Consumer(
                {
                    "bootstrap.servers": self.bootstrap,
                    "group.id": self.group,
                    "enable.auto.commit": False,
                }
            )
        parts = self.consumer.list_topics(self.topic, timeout=5).topics[self.topic].partitions
        tps = [TopicPartition(self.topic, p) for p in parts]
        done = {m.partition: m.offset for m in self.consumer.committed(tps, timeout=5)}
        pending = 0
        for tp in tps:
            low, high = self.consumer.get_watermark_offsets(tp, timeout=5)
            pending += max(0, high - max(done[tp.partition], low))
        return pending

    def close(self) -> None:
        if self.consumer is not None:
            self.consumer.close()


class Telemetry:
    def __init__(
        self,
        dlt_pending: Callable[[], int] | None = None,
        every_s: float = 5.0,
        dlt_every_s: float = 15.0,
        clock: Callable[[], float] = time.monotonic,
    ):
        self.dlt_pending, self.every_s, self.dlt_every_s = dlt_pending, every_s, dlt_every_s
        self.clock = clock
        self._lag_at: float | None = None
        self._dlt_at: float | None = None
        self._failing: set[str] = set()
        self._partitions: set[str] = set()

    def tick(self, indexer) -> None:
        now = self.clock()
        if self._lag_at is None or now - self._lag_at >= self.every_s:
            self._lag_at = now
            self._guard("lag", lambda: self._lag(indexer))
        if self.dlt_pending and (self._dlt_at is None or now - self._dlt_at >= self.dlt_every_s):
            self._dlt_at = now
            self._guard("dlt backlog", lambda: DLT_PENDING.set(self.dlt_pending()))

    def _guard(self, what: str, fn: Callable[[], None]) -> None:
        try:
            fn()
        except Exception as exc:  # noqa: BLE001 - a metric must never stop the indexer
            if what not in self._failing:
                log.warning("metric %s unavailable: %s", what, type(exc).__name__)
            self._failing.add(what)
        else:
            self._failing.discard(what)

    def _lag(self, ix) -> None:
        mine = set()
        for topic, partition in sorted(ix.assigned()):
            tp = ix.make_tp(topic, partition, OFFSET_INVALID)
            low, high = ix.consumer.get_watermark_offsets(tp, timeout=2)
            done = ix.positions.get((topic, partition))
            if done is None:  # nothing committed by this instance yet
                done = ix.consumer.committed([tp], timeout=2)[0].offset
            LAG.labels(str(partition)).set(max(0, high - max(done, low)))
            mine.add(str(partition))
        for gone in self._partitions - mine:  # revoked: don't leave a stale series behind
            LAG.remove(gone)
        self._partitions = mine
