import pytest

from services.indexer.events import BadEvent
from services.indexer.loop import Indexer
from tests.fakes import TP, Clock, FakeConsumer, FlakyProcessor, Msg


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


class FlakyCommits(FakeConsumer):
    def __init__(self, *args, failures=2, **kw):
        super().__init__(*args, **kw)
        self.failures = failures

    def commit(self, offsets, asynchronous):
        if self.failures:
            self.failures -= 1
            raise ConnectionError("coordinator moved")
        super().commit(offsets, asynchronous)


def test_a_failed_commit_is_retried_not_fatal():
    consumer = FlakyCommits([Msg(0, 0)])
    ix = indexer(consumer, FlakyProcessor())
    assert ix.step() is True
    assert consumer.commits == [[TP("cdc", 0, 1)]]
    assert ix.totals.retries == 2


def test_commits_never_move_backwards_and_redelivered_duplicates_are_dropped():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    ix = indexer(consumer, FlakyProcessor())
    assert ix.step() is True  # commits 2
    ix.buffer = [Msg(0, 0), Msg(0, 1)]  # e.g. re-delivered by a rebalance during a pause
    assert ix.step() is False  # nothing new: no backwards commit, nothing re-applied
    assert consumer.commits == [[TP("cdc", 0, 2)]]
