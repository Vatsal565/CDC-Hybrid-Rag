from dataclasses import dataclass

import pytest

from services.indexer.dlt import Parker
from services.indexer.events import BadEvent
from services.indexer.loop import Indexer
from services.indexer.processor import BatchResult
from tests.fakes import TP, Clock, FakeConsumer, FakeProducer, Msg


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
