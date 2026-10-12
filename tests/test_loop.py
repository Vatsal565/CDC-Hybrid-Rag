from dataclasses import dataclass

import pytest

from services.indexer.events import BadEvent
from services.indexer.loop import Indexer
from services.indexer.processor import BatchResult


@dataclass(frozen=True)
class TP:
    topic: str
    partition: int
    offset: int = -1


class Msg:
    def __init__(self, partition, offset, topic="cdc"):
        self._t, self._p, self._o = topic, partition, offset

    def topic(self):
        return self._t

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, messages, partitions=(0,)):
        self.queue = list(messages)
        self.parts = [TP("cdc", p) for p in partitions]
        self.paused: set[int] = set()
        self.commits: list[list] = []
        self.on_poll = None  # hook: runs on every poll, e.g. to rebalance during a pause

    def assignment(self):
        return list(self.parts)

    def _next(self):
        mine = {tp.partition for tp in self.parts} - self.paused
        for i, m in enumerate(self.queue):
            if m.partition() in mine:
                return self.queue.pop(i)
        return None

    def poll(self, timeout=None):
        if self.on_poll:
            self.on_poll(self)
        return self._next()

    def consume(self, num_messages=1, timeout=None):
        out = []
        while len(out) < num_messages and (m := self._next()):
            out.append(m)
        return out

    def pause(self, tps):
        self.paused |= {tp.partition for tp in tps}

    def resume(self, tps):
        self.paused -= {tp.partition for tp in tps}

    def commit(self, offsets, asynchronous):
        self.commits.append(sorted(offsets))


class FlakyProcessor:
    """Fails with the given exceptions in order, then succeeds."""

    def __init__(self, *failures):
        self.failures = list(failures)
        self.batches = []

    def process(self, events):
        if self.failures:
            raise self.failures.pop(0)
        self.batches.append(list(events))
        return BatchResult(received=len(events), applied=len(events))


class Clock:
    def __init__(self):
        self.now = 0.0

    def __call__(self):
        self.now += 0.1  # every look at the clock moves time on, so waits end
        return self.now


def indexer(consumer, processor, **kw):
    return Indexer(
        consumer,
        decode=lambda m: (m.partition(), m.offset()),
        processor=processor,
        make_tp=lambda t, p, o: TP(t, p, o),
        clock=Clock(),
        **kw,
    )


def test_outage_pauses_retries_with_backoff_then_commits_once():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    proc = FlakyProcessor(ConnectionError("qdrant down"), ConnectionError("still down"))
    ix = indexer(consumer, proc)
    assert ix.step() is True
    assert proc.batches == [[(0, 0), (0, 1)]]  # the same batch, applied once it worked
    assert consumer.commits == [[TP("cdc", 0, 2)]]  # one commit, after success
    assert ix.totals.retries == 2
    assert consumer.paused == set()  # resumed


def test_stopping_during_an_outage_commits_nothing():
    consumer = FakeConsumer([Msg(0, 0)])
    stop = {"now": False}
    ix = indexer(
        consumer, FlakyProcessor(*[ConnectionError("down")] * 50), stopping=lambda: stop["now"]
    )
    consumer.on_poll = lambda c: stop.update(now=c.paused != set())  # Ctrl-C mid-outage
    assert ix.step() is False
    assert consumer.commits == []


def test_fatal_failures_stop_without_committing():
    consumer = FakeConsumer([Msg(0, 0)])
    ix = indexer(consumer, FlakyProcessor(BadEvent("TRUNCATE on documents", fatal=True)))
    with pytest.raises(BadEvent):
        ix.step()
    assert consumer.commits == []


def test_partition_revoked_during_a_pause_is_not_applied_or_committed():
    consumer = FakeConsumer([Msg(0, 0), Msg(1, 0)], partitions=(0, 1))
    proc = FlakyProcessor(ConnectionError("down"))
    ix = indexer(consumer, proc)

    def revoke_partition_1(c):
        if c.paused:  # a rebalance moves partition 1 to another instance mid-outage
            c.parts = [TP("cdc", 0)]

    consumer.on_poll = revoke_partition_1
    assert ix.step() is True
    assert proc.batches == [[(0, 0)]]
    assert consumer.commits == [[TP("cdc", 0, 1)]]


def test_messages_from_partitions_assigned_during_a_pause_are_kept():
    consumer = FakeConsumer([Msg(0, 0), Msg(1, 0)], partitions=(0,))
    proc = FlakyProcessor(ConnectionError("down"))
    ix = indexer(consumer, proc)

    def assign_partition_1(c):
        if c.paused:  # a rebalance hands us partition 1 while partition 0 is paused
            c.parts = [TP("cdc", 0), TP("cdc", 1)]

    consumer.on_poll = assign_partition_1
    assert ix.step() is True  # partition 0's batch, after the retry
    assert ix.step() is True  # partition 1's message, polled during the pause and buffered
    assert proc.batches == [[(0, 0)], [(1, 0)]]
    assert consumer.commits == [[TP("cdc", 0, 1)], [TP("cdc", 1, 1)]]
