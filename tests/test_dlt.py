from dataclasses import dataclass

import pytest

from services.indexer.dlt import Hider, Parker
from services.indexer.errors import DeliveryFailed, StoreError
from services.indexer.events import BadEvent, ChangeEvent
from services.indexer.loop import Indexer
from services.indexer.processor import BatchProcessor, BatchResult
from tests.fakes import (
    TP,
    Clock,
    FakeChunks,
    FakeConsumer,
    FakeProducer,
    FakeVersions,
    Msg,
)


@dataclass(frozen=True)
class Event:
    doc_id: int
    lsn: int


class PickyProcessor:
    """Applies events, except it can't apply the docs in `bad` (raises `error(doc)`)."""

    def __init__(self, bad=(), error=lambda doc: BadEvent(f"doc {doc}: blank tenant_id", doc)):
        self.bad, self.error = set(bad), error
        self.applied = []

    def process(self, events):
        for e in events:
            if e.doc_id in self.bad:
                raise self.error(e.doc_id)
        self.applied += [e.doc_id for e in events]
        return BatchResult(received=len(events), applied=len(events))


def decode(m):
    return Event(doc_id=m.offset(), lsn=1000 + m.offset())


def indexer(consumer, processor, producer, decode=decode):
    return Indexer(
        consumer,
        decode=decode,
        processor=processor,
        parker=Parker(producer, "cdc.dlt"),
        make_tp=lambda t, p, o: TP(t, p, o),
        clock=Clock(),
    )


def test_a_bad_event_is_parked_and_the_rest_of_the_batch_applied():
    consumer = FakeConsumer([Msg(0, i, key=f"k{i}".encode()) for i in range(4)])
    proc, producer = PickyProcessor(bad={2}), FakeProducer()
    assert indexer(consumer, proc, producer).step() is True
    assert proc.applied == [0, 1, 3]
    [(topic, key, value, headers)] = producer.sent
    assert (topic, key, value) == ("cdc.dlt", b"k2", b"v")  # original bytes
    assert headers["dlt.doc_id"] == b"2" and headers["dlt.lsn"] == b"1002"
    assert headers["dlt.offset"] == b"2" and headers["dlt.partition"] == b"0"
    assert headers["dlt.error"] == b"BadEvent: doc 2: blank tenant_id"
    assert headers["dlt.error.kind"] == b"poison"
    assert consumer.commits == [[TP("cdc", 0, 4)]]  # the parked event is committed too


def test_an_undecodable_message_is_parked_with_its_doc_id():
    def decode_or_fail(m):
        if m.offset() == 1:
            raise BadEvent("value can't be decoded (SerializationError)", doc_id=41)
        return decode(m)

    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1), Msg(0, 2)])
    proc, producer = PickyProcessor(), FakeProducer()
    assert indexer(consumer, proc, producer, decode=decode_or_fail).step() is True
    assert proc.applied == [0, 2]
    assert producer.sent[0][3]["dlt.doc_id"] == b"41"
    assert "dlt.lsn" not in producer.sent[0][3]


def test_headers_never_repeat_arbitrary_exception_text():
    secret = "Enterprise plan costs 40 USD"
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    proc = PickyProcessor(bad={1}, error=lambda doc: KeyError(secret))
    producer = FakeProducer()
    indexer(consumer, proc, producer).step()
    assert producer.sent[0][3]["dlt.error"] == b"KeyError"


def test_when_every_event_fails_on_its_own_the_batch_is_retried_not_parked():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    proc = PickyProcessor(bad={0, 1}, error=lambda doc: KeyError("model broken"))
    producer = FakeProducer()
    ix = indexer(consumer, proc, producer)
    healed = {"after_retries": 2}

    def heal(_):
        healed["after_retries"] -= 1
        if healed["after_retries"] == 0:
            proc.bad.clear()  # e.g. the model finished loading

    consumer.on_poll = heal
    assert ix.step() is True
    assert producer.sent == []
    assert sorted(proc.applied) == [0, 1]
    assert ix.totals.retries >= 1


def test_nothing_is_committed_until_the_dlt_write_is_acknowledged():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    proc, producer = PickyProcessor(bad={1}), FakeProducer(failures=2)
    ix = indexer(consumer, proc, producer)
    assert ix.step() is True
    assert ix.totals.retries == 2  # two unacknowledged DLT writes, retried as systemic
    assert len(producer.sent) == 1
    assert consumer.commits == [[TP("cdc", 0, 2)]]


def test_without_a_parker_a_bad_event_still_stops_the_indexer():
    consumer = FakeConsumer([Msg(0, 0)])
    ix = Indexer(
        consumer,
        decode=decode,
        processor=PickyProcessor(bad={0}),
        make_tp=lambda t, p, o: TP(t, p, o),
        clock=Clock(),
    )
    with pytest.raises(BadEvent):
        ix.step()
    assert consumer.commits == []


# --- hide rather than stale (dlt.Hider) with the real processor and in-memory stores ---


def row(body):
    return {
        "tenant_id": "sales",
        "title": "Pricing",
        "body": body,
        "acl_principals": ["group:Sales"],
        "source_type": "document",
        "source_id": "Demo/pricing",
        "updated_at": "2026-10-12T00:00:00Z",
    }


def change(lsn, body, doc_id=7, op="u"):
    return ChangeEvent(doc_id=doc_id, op=op, lsn=lsn, ts_ms=0, row=row(body))


class Env:
    """Real BatchProcessor + Hider + Parker over in-memory stores. `script` maps a message
    offset to what decoding it yields: a ChangeEvent, or an exception to raise."""

    def __init__(self, dlt_failures=0):
        self.os, self.qd, self.versions = FakeChunks("os"), FakeChunks("qdrant"), FakeVersions()
        self.processor = BatchProcessor(
            [self.os, self.qd], self.versions, embed=lambda t: [[0.0]] * len(t)
        )
        self.producer = FakeProducer(failures=dlt_failures)
        self.parker = Parker(
            self.producer, "cdc.dlt", hider=Hider([self.os, self.qd], self.versions)
        )

    def run(self, *script):
        def decode(m):
            item = script[m.offset()]
            if isinstance(item, Exception):
                raise item
            return item

        consumer = FakeConsumer([Msg(0, i) for i in range(len(script))])
        ix = Indexer(
            consumer,
            decode=decode,
            processor=self.processor,
            parker=self.parker,
            make_tp=lambda t, p, o: TP(t, p, o),
            clock=Clock(),
        )
        assert ix.step() is True
        return ix

    def texts(self):
        return [c.text for c in self.os.doc(7)], [c.text for c in self.qd.doc(7)]


def bad(lsn, doc_id=7):
    return BadEvent(f"doc {doc_id}: blank tenant_id", doc_id, lsn)


def test_a_parked_change_hides_the_doc_in_both_stores():
    env = Env()
    env.run(change(100, "Enterprise plan: group:Sales and group:Partners", op="c"))
    env.run(bad(200))  # e.g. the update that removed group:Partners can't be applied
    assert env.texts() == ([], [])
    assert env.versions.records[7] == (199, False, True)  # marker just below the parked LSN
    assert env.producer.sent[0][3]["dlt.hidden"] == b"true"


def test_an_older_parked_event_hides_nothing():
    env = Env()
    env.run(change(300, "current", op="c"))
    env.run(bad(200))
    assert env.texts() == (["current"], ["current"])
    assert env.versions.records[7] == (300, False)
    assert env.producer.sent[0][3]["dlt.hidden"] == b"false"


def test_a_hidden_doc_ignores_stragglers_but_takes_the_replay_and_newer_changes():
    env = Env()
    env.run(change(100, "v1", op="c"))
    env.run(bad(200))
    env.run(change(150, "straggler older than the parked event"))
    assert env.texts() == ([], [])  # still hidden
    env.run(change(200, "the parked change, replayed after the fix"))
    assert env.texts() == (["the parked change, replayed after the fix"],) * 2
    env.run(change(250, "newer"))
    assert env.texts() == (["newer"], ["newer"])


def test_unknown_position_still_hides_but_leaves_the_version_alone():
    env = Env()
    env.run(change(100, "v1", op="c"))
    env.run(BadEvent("value can't be decoded (SerializationError)", doc_id=7))
    assert env.texts() == ([], [])
    assert env.versions.records[7] == (100, False)


def test_a_newer_good_event_in_the_same_batch_wins_over_the_parked_one():
    env = Env()
    env.run(change(100, "v1", op="c"))
    env.run(bad(200), change(300, "v3"))
    assert env.texts() == (["v3"], ["v3"])
    assert env.producer.sent[0][3]["dlt.hidden"] == b"false"


def test_retrying_after_an_unacknowledged_dlt_write_does_not_trip_the_version_guard():
    env = Env(dlt_failures=1)
    env.run(change(100, "v1", op="c"))
    ix = env.run(bad(200))  # hide + marker, DLT write fails, retried: no 409 on the marker
    assert ix.totals.retries == 1
    assert env.versions.records[7] == (199, False, True)
    assert len(env.producer.sent) == 1


def test_a_batch_where_every_event_is_known_bad_is_parked_not_retried_forever():
    """Found by the reliability check: two rejected docs in one batch used to look systemic
    and were retried endlessly, blocking the pipeline (e.g. a bulk update breaking many rows)."""
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    proc = PickyProcessor(bad={0, 1}, error=lambda doc: StoreError("rejected", statuses=(400,)))
    producer = FakeProducer()
    ix = indexer(consumer, proc, producer)
    assert ix.step() is True
    assert ix.totals.retries == 0
    assert len(producer.sent) == 2
    assert consumer.commits == [[TP("cdc", 0, 2)]]


# --- review fixes (Phase 2 step 7) ---


def test_an_unexplained_error_on_a_single_event_is_retried_before_anything_is_parked():
    """A model or code fault (e.g. GPU out of memory) must not hide correct docs at once."""
    consumer = FakeConsumer([Msg(0, 0)])
    proc = PickyProcessor(bad={0}, error=lambda doc: RuntimeError("MPS out of memory"))
    producer = FakeProducer()
    ix = indexer(consumer, proc, producer)
    heal = {"after_polls": 3}

    def recover(_):
        heal["after_polls"] -= 1
        if heal["after_polls"] == 0:
            proc.bad.clear()

    consumer.on_poll = recover
    assert ix.step() is True
    assert producer.sent == [] and proc.applied == [0]


def test_a_persistent_unexplained_error_is_parked_after_the_retry_budget():
    consumer = FakeConsumer([Msg(0, 0)])
    proc = PickyProcessor(bad={0}, error=lambda doc: RuntimeError("still broken"))
    producer = FakeProducer()
    ix = indexer(consumer, proc, producer)
    assert ix.step() is True
    assert ix.totals.retries == 5
    [(_, _, _, headers)] = producer.sent
    assert headers["dlt.attempts"] == b"6" and headers["dlt.error"] == b"RuntimeError"


def test_an_event_whose_document_cant_be_identified_stops_the_indexer():
    """It can't be hidden, so parking it would leave whatever it changed searchable."""

    def no_key(m):
        raise BadEvent("key can't be decoded (SchemaRegistryError)")

    consumer = FakeConsumer([Msg(0, 0)])
    ix = indexer(consumer, PickyProcessor(), FakeProducer(), decode=no_key)
    with pytest.raises(BadEvent, match="can't be identified") as caught:
        ix.step()
    assert caught.value.fatal and consumer.commits == []


class RejectingProducer(FakeProducer):
    def flush(self, timeout):
        class TooLarge:
            def retriable(self):
                return False

            def __str__(self):
                return "MSG_SIZE_TOO_LARGE"

        for *_, cb in self.pending:
            cb(TooLarge(), None)
        self.pending = []
        return 0


def test_a_permanent_dlt_delivery_error_stops_instead_of_retrying_forever():
    consumer = FakeConsumer([Msg(0, 0), Msg(0, 1)])
    ix = indexer(consumer, PickyProcessor(bad={1}), RejectingProducer())
    with pytest.raises(DeliveryFailed) as caught:
        ix.step()
    assert caught.value.permanent and consumer.commits == []


def test_unknown_position_park_moves_an_existing_hidden_marker_forward():
    """e55 parked (marker 54); e60 undecodable: replaying e55 must not un-hide the doc."""
    env = Env()
    env.run(change(10, "v1", op="c"))
    env.run(bad(55))
    assert env.versions.records[7] == (54, False, True)
    env.run(BadEvent("value can't be decoded (SerializationError)", doc_id=7))
    assert env.versions.records[7] == (55, False, True)
    env.run(change(55, "the older parked update, replayed"))
    assert env.texts() == ([], [])  # still hidden


def test_a_replayed_undecodable_copy_does_not_hide_a_doc_updated_since():
    env = Env()
    env.run(change(10, "v1", op="c"))
    env.run(BadEvent("value can't be decoded (SerializationError)", doc_id=7))
    env.run(change(300, "edited after the bad event"))
    replayed = [("dlt.replayed_from", b"dlt:0:0")]

    def decode(m):
        raise BadEvent("value can't be decoded (SerializationError)", doc_id=7)

    consumer = FakeConsumer([Msg(0, 0, headers=replayed)])
    Indexer(
        consumer,
        decode=decode,
        processor=env.processor,
        parker=env.parker,
        make_tp=lambda t, p, o: TP(t, p, o),
        clock=Clock(),
    ).step()
    assert env.texts() == (["edited after the bad event"],) * 2
    assert env.producer.sent[-1][3]["dlt.hidden"] == b"false"
