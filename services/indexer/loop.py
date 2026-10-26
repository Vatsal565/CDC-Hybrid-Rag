"""The indexer's consume -> apply -> commit loop, independent of the Kafka client so it can be
unit tested with a stand-in consumer.

One step takes a batch, drops messages from partitions this instance no longer owns, decodes
and applies it, then commits explicit offsets.

- A store, Kafka or Schema Registry is unavailable (failures.SYSTEMIC): pause consumption and
  retry the same batch with capped exponential backoff. Keep polling meanwhile (re-pausing on
  every round), so the consumer stays in its group however long the outage lasts; anything
  polled from partitions assigned during the pause is buffered, not lost. Nothing is committed
  or skipped until the batch is applied. Commit failures are retried the same way.
- An event can't be applied (failures.POISON): apply the batch one event at a time, park the
  events that fail on their own in the DLT (dlt.Parker), and commit the rest. Errors the
  classifier doesn't recognise might be the indexer's own fault (say, the GPU out of memory),
  so they are retried as systemic `unexplained_retries` times before anything is parked.
  An event whose document can't be identified can't be hidden, so it stops the indexer.
- Anything FATAL stops the indexer without committing.
"""

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass

from services.indexer.dlt import Parked
from services.indexer.errors import UnexplainedFailure
from services.indexer.events import BadEvent
from services.indexer.failures import Failure, classify, describe, unexplained
from services.indexer.metrics import BATCH_SECONDS, CHUNKS, DELETES, EVENTS, FRESHNESS, RETRIES
from services.indexer.offsets import next_offsets, owned
from services.indexer.processor import BatchResult

log = logging.getLogger("indexer")


@dataclass
class Totals:
    messages: int = 0
    applied: int = 0
    chunks: int = 0
    parked: int = 0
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
        parker=None,
        max_batch: int = 500,
        retry_cap_s: float = 5.0,
        unexplained_retries: int = 5,
        commit_retries: int = 10,
        make_tp: Callable = _kafka_tp,
        clock: Callable[[], float] = time.monotonic,
        stopping: Callable[[], bool] = lambda: False,
        check: Callable[[], None] = lambda: None,
        telemetry=None,
    ):
        """Without a parker, a POISON failure stops the indexer (Phase 1 behaviour)."""
        self.consumer, self.decode = consumer, decode
        self.processor, self.parker = processor, parker
        self.max_batch, self.retry_cap_s = max_batch, retry_cap_s
        self.unexplained_retries, self.commit_retries = unexplained_retries, commit_retries
        self.make_tp, self.clock, self.stopping, self.check = make_tp, clock, stopping, check
        self.telemetry = telemetry  # telemetry.Telemetry: lag and DLT backlog gauges
        self._paused_at = 0.0
        self.buffer: list = []
        self.positions: dict[tuple[str, int], int] = {}  # next offset this instance committed
        self.paused = False
        self.totals = Totals()

    def assigned(self) -> set[tuple[str, int]]:
        return {(tp.topic, tp.partition) for tp in self.consumer.assignment()}

    def _not_committed(self, msg) -> bool:
        return msg.offset() >= self.positions.get((msg.topic(), msg.partition()), 0)

    def next_batch(self) -> list:
        if self.buffer:
            # A rebalance during a pause can re-deliver what was applied since: drop those.
            self.buffer = [m for m in self.buffer if self._not_committed(m)]
            batch, self.buffer = self.buffer[: self.max_batch], self.buffer[self.max_batch :]
            if batch:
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

    def _poison(self, exc: BaseException) -> bool:
        return self.parker is not None and classify(exc) is Failure.POISON

    def _retry_first(self, exc: BaseException, attempt: int) -> None:
        if unexplained(exc) and attempt < self.unexplained_retries:
            raise UnexplainedFailure(type(exc).__name__) from exc

    def apply(self, batch: list, attempt: int = 0) -> BatchResult:
        """Apply a batch; park the events that can't be applied (when a parker is set)."""
        decoded, parked = [], []
        for msg in batch:
            try:
                event = self.decode(msg)
            except Exception as exc:
                if not self._poison(exc):
                    raise
                self._retry_first(exc, attempt)
                doc_id = getattr(exc, "doc_id", None)
                if doc_id is None:
                    raise BadEvent(
                        f"{describe(exc)}; its document can't be identified, so it can't be "
                        f"hidden: stopping instead of parking it",
                        fatal=True,
                    ) from None
                parked.append(Parked(msg, exc, doc_id, getattr(exc, "lsn", None)))
                continue
            if event is not None:
                decoded.append((msg, event))
        try:
            result = self.processor.process([event for _, event in decoded])
        except Exception as exc:
            if not self._poison(exc):
                raise
            self._retry_first(exc, attempt)
            result = self.isolate(decoded, parked, attempt)
        if parked:
            result.parked = self.parker.park(parked, attempts=attempt + 1)
        return result

    def isolate(self, decoded: list, parked: list, attempt: int = 0) -> BatchResult:
        """Apply events one at a time to find those that fail on their own. Version checks
        make one-at-a-time equivalent to the batch (highest LSN per doc still wins)."""
        total = BatchResult(received=len(decoded))
        for msg, event in decoded:
            try:
                r = self.processor.process([event])
            except Exception as exc:
                if not self._poison(exc):
                    raise
                self._retry_first(exc, attempt)
                parked.append(Parked(msg, exc, event.doc_id, event.lsn))
                continue
            total.applied += r.applied
            total.skipped += r.skipped
            total.deleted += r.deleted
            total.chunks += r.chunks
            total.max_lag_ms = max(total.max_lag_ms, r.max_lag_ms)
            total.lags_ms.extend(r.lags_ms)
        return total

    def _backoff(self, exc: BaseException, attempt: int, what: str) -> None:
        self.totals.retries += 1
        RETRIES.inc()
        delay = min(self.retry_cap_s, 0.5 * 2 ** (attempt - 1))
        log.warning(
            "paused%s: %s (attempt %d); retrying in %.1fs", what, describe(exc), attempt, delay
        )
        self.wait(delay)

    def step(self) -> bool:
        """Process one batch. Returns True if it was applied (or parked) and committed."""
        batch = owned(self.next_batch(), self.assigned())
        self.tick()
        self.check()  # after fetching: on_assign runs inside poll and may have flagged a problem
        if not batch:
            return False
        started, attempt = time.perf_counter(), 0
        while True:
            try:
                result = self.apply(batch, attempt)
                break
            except Exception as exc:
                if classify(exc) is not Failure.SYSTEMIC:
                    raise
                attempt += 1
                self._backoff(exc, attempt, "")
                if self.stopping():
                    return False  # nothing committed: the batch is read again after a restart
                batch = owned(batch, self.assigned())  # a rebalance may have moved partitions
                if not batch:
                    self.resume()
                    return False
        if attempt:
            log.info("resumed after %d retries", attempt)
        self.check()
        if not self.commit(batch):
            return False
        self.resume()
        self.totals.messages += len(batch)
        self.totals.applied += result.applied
        self.totals.chunks += result.chunks
        self.totals.parked += result.parked
        BATCH_SECONDS.observe(time.perf_counter() - started)
        EVENTS.labels("applied").inc(result.applied)
        EVENTS.labels("skipped").inc(result.skipped)
        DELETES.inc(result.deleted)
        CHUNKS.inc(result.chunks)
        for lag_ms in result.lags_ms:
            FRESHNESS.observe(lag_ms / 1000)
        log.info(
            "batch: %d messages, %d applied (%d deletes), %d skipped, %d parked, %d chunks "
            "in %.0f ms; max commit->indexed lag %.1fs",
            len(batch),
            result.applied,
            result.deleted,
            result.skipped,
            result.parked,
            result.chunks,
            (time.perf_counter() - started) * 1000,
            result.max_lag_ms / 1000,
        )
        return True

    def commit(self, batch: list) -> bool:
        """Commit what was applied, never moving an offset backwards. A commit that fails for
        a transient reason (broker blip, coordinator moving) is retried, not fatal."""
        for attempt in range(1, self.commit_retries + 2):
            batch = owned(batch, self.assigned())
            offsets = {
                key: o for key, o in next_offsets(batch).items() if o > self.positions.get(key, 0)
            }
            if not offsets:
                return True
            try:
                self.consumer.commit(
                    offsets=[self.make_tp(t, p, o) for (t, p), o in offsets.items()],
                    asynchronous=False,
                )
            except Exception as exc:
                if classify(exc) is not Failure.SYSTEMIC or attempt > self.commit_retries:
                    raise
                self._backoff(exc, attempt, " (commit)")
                if self.stopping():
                    return False
                continue
            self.positions.update(offsets)
            return True
        return False

    def wait(self, seconds: float) -> None:
        """Back off without leaving the consumer group: keep the assigned partitions paused and
        keep polling. Re-pause every round, so partitions assigned during the wait stop too;
        anything they returned before that is buffered."""
        if not self.paused:
            self._paused_at = self.clock()
        self.paused = True
        deadline = self.clock() + seconds
        while self.clock() < deadline and not self.stopping():
            self.tick()
            self.consumer.pause(list(self.consumer.assignment()))
            msg = self.consumer.poll(min(0.2, max(0.0, deadline - self.clock())))
            if msg is not None and not msg.error():
                self.buffer.append(msg)

    def paused_for(self) -> float:
        """Seconds the indexer has been paused by an outage (0 when it is running)."""
        return self.clock() - self._paused_at if self.paused else 0.0

    def tick(self) -> None:
        if self.telemetry is not None:
            self.telemetry.tick(self)

    def resume(self) -> None:
        if self.paused:
            self.consumer.resume(list(self.consumer.assignment()))
            self.paused = False

    def run(self) -> None:
        while not self.stopping():
            self.step()
