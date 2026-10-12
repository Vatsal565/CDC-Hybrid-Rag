import pytest

from services.dlt_replayer.replayer import Record, republish, to_record
from tests.fakes import FakeProducer


class DltMsg:
    def __init__(self, partition, offset, headers):
        self._p, self._o, self._h = partition, offset, headers

    def partition(self):
        return self._p

    def offset(self):
        return self._o

    def key(self):
        return b"\x00k"

    def value(self):
        return b"\x00v"

    def headers(self):
        return self._h


def parked(offset=3):
    return to_record(
        DltMsg(
            0,
            offset,
            [
                ("dlt.topic", b"cdc.public.documents"),
                ("dlt.partition", b"2"),
                ("dlt.offset", b"9001"),
                ("dlt.doc_id", b"77"),
                ("dlt.error", b"BadEvent: doc 77: blank tenant_id"),
            ],
        )
    )


def test_to_record_reads_the_parking_headers():
    r = parked()
    assert r.doc_id == 77
    assert r.origin == ("cdc.public.documents", 2, 9001)
    assert (r.key, r.value) == (b"\x00k", b"\x00v")


def test_a_record_without_a_doc_id():
    r = to_record(
        DltMsg(0, 1, [("dlt.topic", b"t"), ("dlt.partition", b"0"), ("dlt.offset", b"5")])
    )
    assert r.doc_id is None


def test_republish_sends_original_bytes_to_the_original_partition():
    producer = FakeProducer()
    assert (
        republish(producer, [parked(offset=3)], "cdc.public.documents.dlt", "cdc.public.documents")
        == 1
    )
    [(topic, key, value, headers)] = producer.sent
    assert (topic, key, value) == ("cdc.public.documents", b"\x00k", b"\x00v")
    assert producer.partitions == [2]
    assert headers == {"dlt.replayed_from": "cdc.public.documents.dlt:0:3"}


def test_republish_raises_unless_every_send_is_acknowledged():
    with pytest.raises(RuntimeError, match="not acknowledged"):
        republish(FakeProducer(failures=1), [parked()], "dlt", "cdc.public.documents")


def test_record_defaults():
    assert Record(0, 0, None, None).headers == {}


def test_republish_refuses_records_from_another_topic():
    """The destination comes from a header; a forged one must not aim the replayer elsewhere."""
    producer = FakeProducer()
    with pytest.raises(ValueError, match="refusing"):
        republish(producer, [parked()], "dlt", target_topic="some.other.topic")
    assert producer.sent == []
