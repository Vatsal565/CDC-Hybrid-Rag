"""The indexer's consume -> apply -> commit loop, independent of the Kafka client so it can be
unit tested with a stand-in consumer.

One step takes a batch, drops messages from partitions this instance no longer owns, decodes
and applies it, then commits explicit offsets. When a store or Kafka is unavailable
(failures.SYSTEMIC) the step pauses consumption and retries the same batch with capped
exponential backoff. It keeps polling meanwhile, so the consumer stays in its group however
long the outage lasts; anything polled from partitions assigned during the pause is buffered,
not lost. Nothing is committed or skipped until the batch is applied.
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from services.indexer.failures import Failure, classify, describe
from services.indexer.offsets import next_offsets, owned

log = logging.getLogger("indexer")


@dataclass
class Totals:
    messages: int = 0
    applied: int = 0
    chunks: int = 0
    retries: int = 0


def _kafka_tp(topic: str, partition: int, offset: int):
    from confluent_kafka import TopicPartition

    return TopicPartition(topic, partition, offset)


class Indexer:
    def __init__(
        self,
        consumer,
        decode: Callable,
        processor,
        *,
        max_batch: int = 500,
        retry_cap_s: float = 5.0,
        make_tp: Callable = _kafka_tp,
        clock: Callable[[], float] = time.monotonic,
        stopping: Callable[[], bool] = lambda: False,
        check: Callable[[], None] = lambda: None,
    ):
        self.consumer, self.decode, self.processor = consumer, decode, processor
        self.max_batch, self.retry_cap_s = max_batch, retry_cap_s
        self.make_tp, self.clock, self.stopping, self.check = make_tp, clock, stopping, check
        self.buffer: list = []
        self.paused = False
        self.totals = Totals()

    def assigned(self) -> set[tuple[str, int]]:
        return {(tp.topic, tp.partition) for tp in self.consumer.assignment()}

    def next_batch(self) -> list:
        if self.buffer:
            batch, self.buffer = self.buffer[: self.max_batch], self.buffer[self.max_batch :]
            return batch
        first = self.consumer.poll(1.0)
        if first is None:
            return []
        batch = [first, *self.consumer.consume(num_messages=self.max_batch - 1, timeout=0)]
        good = []
        for msg in batch:
            if msg.error():
                if msg.error().fatal():
                    from confluent_kafka import KafkaException

                    raise KafkaException(msg.error())
                log.warning("kafka: %s", msg.error())  # transient; librdkafka retries
            else:
                good.append(msg)
        return good

    def apply(self, batch: list):
        events = [e for e in map(self.decode, batch) if e is not None]
        return self.processor.process(events)

    def step(self) -> bool:
        """Process one batch. Returns True if something was applied and committed."""
        self.check()
        batch = owned(self.next_batch(), self.assigned())
        if not batch:
            return False
        started, attempt = time.perf_counter(), 0
        while True:
            try:
                result = self.apply(batch)
                break
            except Exception as exc:
                if classify(exc) is not Failure.SYSTEMIC:
                    raise
                attempt += 1
                self.totals.retries += 1
                delay = min(self.retry_cap_s, 0.5 * 2 ** (attempt - 1))
                log.warning(
                    "paused: %s (attempt %d); retrying in %.1fs", describe(exc), attempt, delay
                )
                self.wait(delay)
                if self.stopping():
                    return False  # nothing committed: the batch is read again after a restart
                batch = owned(batch, self.assigned())  # a rebalance may have moved partitions
                if not batch:
                    self.resume()
                    return False
        if attempt:
            log.info("resumed after %d retries", attempt)
        self.resume()
        offsets = [self.make_tp(t, p, o) for (t, p), o in next_offsets(batch).items()]
        self.consumer.commit(offsets=offsets, asynchronous=False)
        self.totals.messages += len(batch)
        self.totals.applied += result.applied
        self.totals.chunks += result.chunks
        log.info(
            "batch: %d messages, %d applied (%d deletes), %d skipped, %d chunks in %.0f ms; "
            "max commit->indexed lag %.1fs",
            len(batch),
            result.applied,
            result.deleted,
            result.skipped,
            result.chunks,
            (time.perf_counter() - started) * 1000,
            result.max_lag_ms / 1000,
        )
        return True

    def wait(self, seconds: float) -> None:
        """Back off without leaving the consumer group: pause the assigned partitions and keep
        polling. Only partitions assigned during the pause can return messages; keep them."""
        if not self.paused:
            self.consumer.pause(list(self.consumer.assignment()))
            self.paused = True
        deadline = self.clock() + seconds
        while self.clock() < deadline and not self.stopping():
            msg = self.consumer.poll(min(0.2, max(0.0, deadline - self.clock())))
            if msg is not None and not msg.error():
                self.buffer.append(msg)

    def resume(self) -> None:
        if self.paused:
            self.consumer.resume(list(self.consumer.assignment()))
            self.paused = False

    def run(self) -> None:
        while not self.stopping():
            self.step()
