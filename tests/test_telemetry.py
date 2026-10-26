"""Indexer metrics: lag, freshness, events, pause time, parked events, stage timings."""

import pytest
from prometheus_client import REGISTRY

from services.indexer.dlt import Parked, Parker
from services.indexer.events import ChangeEvent
from services.indexer.loop import Indexer
from services.indexer.processor import BatchProcessor, BatchResult
from services.indexer.telemetry import Telemetry
from tests.fakes import (
    TP,
    Clock,
    FakeChunks,
    FakeConsumer,
    FakeProducer,
    FakeVersions,
    FlakyProcessor,
    Msg,
)


def value(name, **labels):
    return REGISTRY.get_sample_value(name, labels) or 0.0


class Counted:
    """The change in a metric between creation and `now()` (metrics are process-wide)."""

    def __init__(self, name, **labels):
        self.name, self.labels, self.before = name, labels, value(name, **labels)

    def now(self):
        return value(self.name, **self.labels) - self.before


class LaggedProcessor:
    """Applies everything and reports per-event commit->indexed lags."""

    def __init__(self, applied=2, skipped=1, deleted=1, chunks=5, lags_ms=(500.0, 2500.0)):
        self.result = {"applied": applied, "skipped": skipped, "deleted": deleted, "chunks": chunks}
        self.lags_ms = list(lags_ms)

    def process(self, events):
        return BatchResult(received=len(events), lags_ms=list(self.lags_ms), **self.result)


def indexer(consumer, processor, **kw):
    return Indexer(
        consumer,
        decode=lambda m: (m.partition(), m.offset()),
        processor=processor,
        make_tp=lambda t, p, o: TP(t, p, o),  # like the real one: the offset is required
        clock=Clock(),
        **kw,
    )


def test_a_batch_counts_events_chunks_and_each_events_freshness():
    applied, skipped = (
        Counted("indexer_events_total", result="applied"),
        Counted("indexer_events_total", result="skipped"),
    )
    deletes, chunks = Counted("indexer_deletes_total"), Counted("indexer_chunks_total")
    n, total = Counted("indexer_freshness_seconds_count"), Counted("indexer_freshness_seconds_sum")
    ix = indexer(FakeConsumer([Msg(0, 0), Msg(0, 1), Msg(0, 2)]), LaggedProcessor())
    assert ix.step() is True
    assert (applied.now(), skipped.now(), deletes.now(), chunks.now()) == (2, 1, 1, 5)
    assert n.now() == 2 and total.now() == pytest.approx(3.0)  # 0.5s and 2.5s


def test_lag_is_the_end_offset_minus_what_was_committed():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    consumer.high = 10
    ix = indexer(consumer, LaggedProcessor(), telemetry=Telemetry(every_s=0))
    assert ix.step() is True  # commits through offset 1: next offset 2
    ix.step()  # idle: asks again, now from the committed position
    assert value("indexer_consumer_lag_messages", partition="0") == 8


def test_lag_before_any_commit_comes_from_the_groups_committed_offset():
    consumer = FakeConsumer([])
    consumer.high, consumer.committed_offset = 50, 42
    ix = indexer(consumer, LaggedProcessor(), telemetry=Telemetry(every_s=0))
    ix.step()
    assert value("indexer_consumer_lag_messages", partition="0") == 8


def test_a_revoked_partition_leaves_no_stale_lag_series():
    consumer = FakeConsumer([], partitions=(0, 1))
    consumer.high = 5
    ix = indexer(consumer, LaggedProcessor(), telemetry=Telemetry(every_s=0))
    ix.step()
    assert REGISTRY.get_sample_value("indexer_consumer_lag_messages", {"partition": "1"}) == 5
    consumer.parts = consumer.parts[:1]
    ix.step()
    assert REGISTRY.get_sample_value("indexer_consumer_lag_messages", {"partition": "1"}) is None


def test_a_failing_metric_never_stops_the_indexer():
    consumer = FakeConsumer([Msg(0, 0)])
    consumer.watermark_error = ConnectionError("kafka metadata unavailable")
    ix = indexer(consumer, LaggedProcessor(), telemetry=Telemetry(every_s=0))
    assert ix.step() is True
    assert consumer.commits  # and it still committed


def test_the_dlt_backlog_gauge_follows_the_replayer_progress():
    pending = iter([3, 0])
    telemetry = Telemetry(dlt_pending=lambda: next(pending), every_s=0, dlt_every_s=0)
    ix = indexer(FakeConsumer([]), LaggedProcessor(), telemetry=telemetry)
    ix.step()
    assert value("indexer_dlt_pending_records") == 3
    ix.step()
    assert value("indexer_dlt_pending_records") == 0


def test_paused_time_runs_during_an_outage_and_resets_afterwards():
    consumer = FakeConsumer([Msg(0, 0)])
    seen = []
    ix = indexer(consumer, FlakyProcessor(ConnectionError("down"), ConnectionError("down")))
    consumer.on_poll = lambda c: seen.append(ix.paused_for())
    retries = Counted("indexer_retries_total")
    assert ix.paused_for() == 0
    assert ix.step() is True
    assert max(seen) > 0 and ix.paused_for() == 0
    assert retries.now() == 2


class Hide:
    def __init__(self, hidden):
        self.hidden = hidden

    def hide(self, entries):
        return {e.doc_id for e in entries} & self.hidden


def test_parked_events_are_counted_by_whether_their_doc_was_hidden():
    hidden, plain = (
        Counted("indexer_parked_total", hidden="true"),
        Counted("indexer_parked_total", hidden="false"),
    )
    parker = Parker(FakeProducer(), "dlt", hider=Hide({1}))
    entries = [Parked(Msg(0, 5), ValueError("x"), 1, 10), Parked(Msg(0, 6), ValueError("x"), 2, 11)]
    assert parker.park(entries) == 2
    assert (hidden.now(), plain.now()) == (1, 1)


def event(lsn, ts_ms, op="u", replayed=False):
    row = None if op == "d" else {
        "tenant_id": "t", "title": "T", "body": "word", "acl_principals": ["group:G"],
        "source_type": "document", "source_id": "D/1", "updated_at": "2026-10-10T00:00:00Z",
    }  # fmt: skip
    return ChangeEvent(lsn, op, lsn, ts_ms, row, replayed)


def test_freshness_leaves_out_snapshot_reads_and_dlt_replays():
    import time

    now_ms = time.time() * 1000
    proc = BatchProcessor([FakeChunks("os")], FakeVersions(), lambda t: [[0.0]] * len(t))
    result = proc.process(
        [
            event(1, now_ms - 800),  # a real change, about 0.8s old
            ChangeEvent(2, "r", 2, now_ms - 9_000_000, event(2, 0).row),  # snapshot read
            ChangeEvent(3, "u", 3, now_ms - 9_000_000, event(3, 0).row, replayed=True),
        ]
    )
    assert len(result.lags_ms) == 1 and 800 <= result.lags_ms[0] < 5000
    assert result.max_lag_ms == result.lags_ms[0]


def test_every_write_stage_is_timed():
    stages = {
        s: Counted("indexer_stage_seconds_count", stage=s)
        for s in ("embed", "os", "qdrant", "versions")
    }
    proc = BatchProcessor(
        [FakeChunks("os"), FakeChunks("qdrant")], FakeVersions(), lambda t: [[0.0]] * len(t)
    )
    proc.process([event(1, 0)])
    assert {name: c.now() for name, c in stages.items()} == dict.fromkeys(stages, 1)


def test_the_series_the_alerts_use_exist_at_zero_before_anything_happens():
    """An increase() alert can't see a counter's first event unless the series already existed
    (scripts/alerts_drill.py caught EventParked missing the first parked event)."""
    for hidden in ("true", "false"):
        assert REGISTRY.get_sample_value("indexer_parked_total", {"hidden": hidden}) is not None
    for result in ("applied", "skipped"):
        assert REGISTRY.get_sample_value("indexer_events_total", {"result": result}) is not None


def test_parked_events_are_also_counted_by_error_type():
    reason = Counted("indexer_parked_reasons_total", reason="ValueError")
    Parker(FakeProducer(), "dlt").park([Parked(Msg(0, 7), ValueError("x"), 1, 10)])
    assert reason.now() == 1
