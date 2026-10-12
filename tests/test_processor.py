import pytest

from services.indexer.errors import StoreError
from services.indexer.events import UNAVAILABLE, BadEvent, ChangeEvent, from_debezium
from services.indexer.processor import BatchProcessor
from tests.fakes import FakeChunks, FakeVersions


def row(body, title="T", acl=("group:Demo",), tenant="sales"):
    return {
        "id": 1,
        "tenant_id": tenant,
        "title": title,
        "body": body,
        "acl_principals": list(acl),
        "source_type": "document",
        "source_id": "Demo/x",
        "updated_at": "2026-10-10T00:00:00Z",
    }


def upsert(lsn, body, op="u", doc_id=1, **kw):
    return ChangeEvent(doc_id=doc_id, op=op, lsn=lsn, ts_ms=0, row=row(body, **kw))


def delete(lsn, doc_id=1):
    return ChangeEvent(doc_id=doc_id, op="d", lsn=lsn, ts_ms=0, row=None)


LONG = " ".join(f"w{i}" for i in range(500))  # 3 chunks at 200 words / 40 overlap


@pytest.fixture
def env():
    log = []
    os_, qd, versions = FakeChunks("os", log), FakeChunks("qdrant", log), FakeVersions(log)
    proc = BatchProcessor([os_, qd], versions, embed=lambda texts: [[0.0]] * len(texts))
    return proc, os_, qd, versions, log


def test_update_to_shorter_doc_removes_leftover_chunks(env):
    proc, os_, qd, versions, _ = env
    proc.process([upsert(10, LONG, op="c")])
    assert len(os_.doc(1)) == len(qd.doc(1)) == 3
    proc.process([upsert(20, "short now")])
    for store in (os_, qd):
        assert [c.text for c in store.doc(1)] == ["short now"]
        assert store.doc(1)[0].lsn == 20
    assert versions.records[1] == (20, False)


def test_delete_removes_all_chunks_and_keeps_a_version_record(env):
    proc, os_, qd, versions, _ = env
    proc.process([upsert(10, LONG, op="c")])
    result = proc.process([delete(30)])
    assert os_.doc(1) == qd.doc(1) == []
    assert versions.records[1] == (30, True)
    assert result.deleted == 1


def test_stale_event_after_newer_one_is_skipped(env):
    proc, os_, _, versions, _ = env
    proc.process([upsert(30, "newer")])
    result = proc.process([upsert(20, "older replayed from the DLT")])
    assert result.applied == 0 and result.skipped == 1
    assert [c.text for c in os_.doc(1)] == ["newer"]
    assert versions.records[1] == (30, False)


def test_old_insert_replayed_after_delete_does_not_resurrect(env):
    proc, os_, qd, _, _ = env
    proc.process([upsert(10, "original", op="c")])
    proc.process([delete(30)])
    proc.process([upsert(10, "original", op="c")])
    assert os_.doc(1) == qd.doc(1) == []


def test_duplicate_delivery_is_a_no_op(env):
    proc, _, _, _, log = env
    proc.process([upsert(10, "x", op="c")])
    log.clear()
    result = proc.process([upsert(10, "x", op="c")])
    assert result.skipped == 1 and log == []


@pytest.mark.parametrize("order", [(20, 30), (30, 20)])
def test_highest_lsn_in_a_batch_wins_regardless_of_order(env, order):
    proc, os_, _, versions, _ = env
    proc.process([upsert(lsn, f"v{lsn}") for lsn in order])
    assert [c.text for c in os_.doc(1)] == ["v30"]
    assert versions.records[1] == (30, False)


def test_each_store_is_completed_before_the_next_and_the_version_written_last(env):
    """Upsert then delete-older per store: a store that took the new version is complete even
    if the next store is down (no leftover chunks, no pending delete)."""
    proc, _, _, _, log = env
    proc.process([upsert(10, "x", op="c")])
    assert log == [
        "os.upsert",
        "os.delete_older",
        "qdrant.upsert",
        "qdrant.delete_older",
        "versions.put",
    ]


class RacedVersions(FakeVersions):
    """Another writer records a newer version between our version check and our write."""

    def put(self, versions):
        raise StoreError("doc_versions put", statuses=(409,))


def test_a_version_conflict_hides_the_docs_before_stopping():
    """A 409 means another writer is ahead and our older chunks may cover its newer ones."""
    os_, qd = FakeChunks("os"), FakeChunks("qdrant")
    proc = BatchProcessor([os_, qd], RacedVersions(), embed=lambda t: [[0.0]] * len(t))
    with pytest.raises(StoreError):
        proc.process([upsert(40, "possibly older than the other writer's version", op="c")])
    assert os_.doc(1) == qd.doc(1) == []


def test_failure_in_one_store_leaves_version_unwritten_so_retry_applies():
    log = []
    os_, versions = FakeChunks("os", log), FakeVersions(log)
    broken = FakeChunks("qdrant", log, fail_on_upsert=True)
    embed = lambda texts: [[0.0]] * len(texts)
    with pytest.raises(ConnectionError):
        BatchProcessor([os_, broken], versions, embed).process([upsert(10, "x", op="c")])
    assert versions.records == {}  # nothing recorded, so the event is not treated as applied
    healed = FakeChunks("qdrant", log)
    result = BatchProcessor([os_, healed], versions, embed).process([upsert(10, "x", op="c")])
    assert result.applied == 1 and len(healed.doc(1)) == 1


def test_acl_change_alone_rewrites_chunk_metadata(env):
    proc, os_, qd, _, _ = env
    proc.process([upsert(10, "same body", op="c", acl=["group:A"])])
    proc.process([upsert(20, "same body", acl=["group:B"])])
    assert os_.doc(1)[0].acl == qd.doc(1)[0].acl == ["group:B"]


def test_tenant_change_alone_rewrites_chunk_metadata(env):
    proc, os_, qd, _, _ = env
    proc.process([upsert(10, LONG, op="c", tenant="sales")])
    proc.process([upsert(20, LONG, tenant="tableau")])
    for store in (os_, qd):
        assert {c.tenant_id for c in store.doc(1)} == {"tableau"}


def test_lag_ignores_snapshot_reads(env):
    proc, *_ = env
    snapshot = ChangeEvent(doc_id=1, op="r", lsn=10, ts_ms=0, row=row("x"))
    assert proc.process([snapshot]).max_lag_ms == 0.0


def envelope(op, before=None, after=None, lsn=100):
    return {"op": op, "before": before, "after": after, "source": {"lsn": lsn, "ts_ms": 5}}


def test_from_debezium_maps_ops_and_ignores_tombstones():
    after = row("b")
    assert from_debezium({"id": 1}, None) is None  # tombstone
    created = from_debezium({"id": 1}, envelope("c", after=after))
    assert (created.op, created.lsn, created.ts_ms, created.row) == ("c", 100, 5, after)
    deleted = from_debezium({"id": 1}, envelope("d", before=after))
    assert (deleted.op, deleted.row) == ("d", None)


@pytest.mark.parametrize(
    ("value", "message"),
    [
        (envelope("t"), "TRUNCATE"),
        (envelope("m"), "unsupported"),
        (envelope("c", after=row("b"), lsn=None), "source.lsn"),
        (envelope("c", after=row("b", tenant="  ")), "blank tenant_id"),
        (envelope("u", after=row("b", acl=["group:A", ""])), "acl_principals"),
        (envelope("u", after=row("b", acl=["group:A", None])), "acl_principals"),
        (envelope("u", after=row(UNAVAILABLE)), "TOAST placeholder"),
    ],
)
def test_from_debezium_rejects_events_it_cannot_apply_safely(value, message):
    with pytest.raises(BadEvent, match=message):
        from_debezium({"id": 1}, value)


def test_empty_acl_is_valid_and_means_visible_to_nobody():
    event = from_debezium({"id": 1}, envelope("c", after=row("b", acl=[])))
    assert event.row["acl_principals"] == []
