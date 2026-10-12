"""The processor against real OpenSearch and Qdrant, in throwaway indexes.

Skipped when the services aren't reachable (e.g. in CI).
"""

import uuid

import pytest

opensearchpy = pytest.importorskip("opensearchpy")
qdrant_client = pytest.importorskip("qdrant_client")

from common.config import settings
from services.indexer.events import ChangeEvent
from services.indexer.indexes import IndexStateError, check_source, ensure_indexes
from services.indexer.processor import BatchProcessor
from services.indexer.stores import (
    OpenSearchChunks,
    OpenSearchVersions,
    QdrantChunks,
    StoreError,
)

DIMS = 4


@pytest.fixture(scope="module")
def clients():
    os_client = opensearchpy.OpenSearch(settings.opensearch_url, timeout=5)
    qdrant = qdrant_client.QdrantClient(url=settings.qdrant_url, timeout=5)
    try:
        os_client.info()
        qdrant.get_collections()
    except (
        opensearchpy.exceptions.ConnectionError,
        qdrant_client.http.exceptions.ResponseHandlingException,
    ):
        pytest.skip("OpenSearch or Qdrant not reachable")
    return os_client, qdrant


@pytest.fixture
def stores(clients):
    os_client, qdrant = clients
    suffix = uuid.uuid4().hex[:8]
    names = {
        "chunks_index": f"test_chunks_{suffix}",
        "versions_index": f"test_versions_{suffix}",
        "collection": f"test_chunks_{suffix}",
    }
    ensure_indexes(os_client, qdrant, DIMS, **names)
    os_chunks = OpenSearchChunks(os_client, names["chunks_index"])
    qd_chunks = QdrantChunks(qdrant, names["collection"])
    versions = OpenSearchVersions(os_client, names["versions_index"])
    proc = BatchProcessor([os_chunks, qd_chunks], versions, embed=fake_embed)
    yield proc, os_client, qdrant, names
    os_client.indices.delete(index=[names["chunks_index"], names["versions_index"]])
    qdrant.delete_collection(names["collection"])


def fake_embed(texts):
    return [[1.0, float(len(t) % 7), 0.5, 0.25] for t in texts]


def event(lsn, op, body=None, doc_id=7, acl=("group:Demo",)):
    row = None
    if op != "d":
        row = {
            "tenant_id": "sales",
            "title": "Demo doc",
            "body": body,
            "acl_principals": list(acl),
            "source_type": "document",
            "source_id": "Demo/doc",
            "updated_at": "2026-10-10T12:00:00.000000Z",
        }
    return ChangeEvent(doc_id=doc_id, op=op, lsn=lsn, ts_ms=0, row=row)


def os_chunks_of(os_client, index, doc_id):
    os_client.indices.refresh(index=index)
    hits = os_client.search(index=index, body={"query": {"term": {"doc_id": doc_id}}, "size": 100})[
        "hits"
    ]["hits"]
    return sorted((h["_source"] for h in hits), key=lambda s: s["chunk_no"])


def qd_chunks_of(qdrant, collection, doc_id):
    flt = qdrant_client.models.Filter(
        must=[
            qdrant_client.models.FieldCondition(
                key="doc_id", match=qdrant_client.models.MatchValue(value=doc_id)
            )
        ]
    )
    points, _ = qdrant.scroll(collection, scroll_filter=flt, limit=100, with_payload=True)
    return sorted((p.payload for p in points), key=lambda s: s["chunk_no"])


LONG = " ".join(f"w{i}" for i in range(500))  # 3 chunks


def test_insert_update_delete_round_trip(stores):
    proc, os_client, qdrant, names = stores
    idx, col = names["chunks_index"], names["collection"]

    proc.process([event(100, "c", LONG)])
    assert len(os_chunks_of(os_client, idx, 7)) == len(qd_chunks_of(qdrant, col, 7)) == 3

    # Update right after the insert (inside the 1s refresh window) to a shorter body.
    proc.process([event(200, "u", "now a short body")])
    for chunks in (os_chunks_of(os_client, idx, 7), qd_chunks_of(qdrant, col, 7)):
        assert [(c["text"], c["lsn"]) for c in chunks] == [("now a short body", 200)]
        assert chunks[0]["tenant_id"] == "sales" and chunks[0]["acl"] == ["group:Demo"]

    proc.process([event(300, "d")])
    assert os_chunks_of(os_client, idx, 7) == qd_chunks_of(qdrant, col, 7) == []
    version = os_client.get(index=names["versions_index"], id="7")["_source"]
    assert (version["lsn"], version["deleted"]) == (300, True)


def test_stale_replay_after_delete_is_ignored(stores):
    proc, os_client, qdrant, names = stores
    proc.process([event(100, "c", "original")])
    proc.process([event(300, "d")])
    result = proc.process([event(100, "c", "original")])
    assert result.applied == 0
    assert os_chunks_of(os_client, names["chunks_index"], 7) == []
    assert qd_chunks_of(qdrant, names["collection"], 7) == []


def test_exact_subfield_matches_hyphenated_ids(stores):
    proc, os_client, _, names = stores
    proc.process([event(100, "c", "Escalated by CUST-0001 via eid_4f30e22e.")])
    os_client.indices.refresh(index=names["chunks_index"])
    for term in ("cust-0001", "eid_4f30e22e"):
        hits = os_client.search(
            index=names["chunks_index"], body={"query": {"match": {"text.exact": term}}}
        )["hits"]["total"]["value"]
        assert hits == 1, term


def test_acl_revocation_reaches_both_stores(stores):
    proc, os_client, qdrant, names = stores
    proc.process([event(100, "c", LONG, acl=["group:A", "group:B"])])
    proc.process([event(200, "u", LONG, acl=["group:B"])])
    for chunks in (
        os_chunks_of(os_client, names["chunks_index"], 7),
        qd_chunks_of(qdrant, names["collection"], 7),
    ):
        assert len(chunks) == 3 and all(c["acl"] == ["group:B"] for c in chunks)


def test_deleted_chunks_stop_matching_without_waiting_for_refresh(stores):
    proc, os_client, _, names = stores
    proc.process([event(100, "c", "soon gone")])
    proc.process([event(200, "d")])
    hits = os_client.search(  # deliberately no explicit refresh here
        index=names["chunks_index"], body={"query": {"term": {"doc_id": 7}}}
    )["hits"]["total"]["value"]
    assert hits == 0


def test_version_records_only_move_forward(stores):
    _, os_client, _, names = stores
    versions = OpenSearchVersions(os_client, names["versions_index"])
    versions.put({7: (300, False)})
    with pytest.raises(StoreError, match="409"):
        versions.put({7: (200, False)})  # e.g. a second writer holding an older event
    assert versions.get([7]) == {7: 300}


def temp_names():
    suffix = uuid.uuid4().hex[:8]
    return {
        "chunks_index": f"test_chunks_{suffix}",
        "versions_index": f"test_versions_{suffix}",
        "collection": f"test_chunks_{suffix}",
    }


def cleanup(os_client, qdrant, names):
    os_client.indices.delete(
        index=[names["chunks_index"], names["versions_index"]], ignore_unavailable=True
    )
    if qdrant.collection_exists(names["collection"]):
        qdrant.delete_collection(names["collection"])


def test_refuses_to_start_when_versions_survive_a_lost_store(clients):
    os_client, qdrant = clients
    names = temp_names()
    try:
        ensure_indexes(os_client, qdrant, DIMS, **names)
        qdrant.delete_collection(names["collection"])  # e.g. the qdrantdata volume was lost
        with pytest.raises(IndexStateError, match="is missing"):
            ensure_indexes(os_client, qdrant, DIMS, **names)
    finally:
        cleanup(os_client, qdrant, names)


def test_detects_an_index_recreated_with_a_dynamic_mapping(clients):
    os_client, qdrant = clients
    names = temp_names()
    try:
        # A plain write auto-creates the index with a dynamic mapping (text, not keyword).
        os_client.index(index=names["chunks_index"], body={"tenant_id": "sales"}, refresh=True)
        with pytest.raises(IndexStateError, match="dynamic=strict"):
            ensure_indexes(os_client, qdrant, DIMS, **names)
    finally:
        cleanup(os_client, qdrant, names)


def test_delete_docs_hides_a_doc_in_both_stores(stores):
    proc, os_client, qdrant, names = stores
    proc.process([event(100, "c", LONG), event(100, "c", "keep me", doc_id=8)])
    for store in proc.stores:
        store.delete_docs([7])
    assert os_chunks_of(os_client, names["chunks_index"], 7) == []
    assert qd_chunks_of(qdrant, names["collection"], 7) == []
    assert len(os_chunks_of(os_client, names["chunks_index"], 8)) == 1


def test_hidden_marker_and_in_place_mapping_upgrade(clients):
    os_client, qdrant = clients
    names = temp_names()
    try:
        old = {  # doc_versions as created before the `hidden` field existed
            "mappings": {
                "dynamic": "strict",
                "properties": {
                    "lsn": {"type": "long"},
                    "deleted": {"type": "boolean"},
                    "indexed_at": {"type": "date"},
                },
            }
        }
        ensure_indexes(os_client, qdrant, DIMS, **names)
        os_client.indices.delete(index=names["versions_index"])
        os_client.indices.create(index=names["versions_index"], body=old)
        created = ensure_indexes(os_client, qdrant, DIMS, **names)
        assert f"opensearch/{names['versions_index']} field hidden" in created
        versions = OpenSearchVersions(os_client, names["versions_index"])
        versions.put({7: (199, False, True)})
        doc = os_client.get(index=names["versions_index"], id="7")
        assert doc["_source"]["hidden"] is True and doc["_version"] == 199
    finally:
        cleanup(os_client, qdrant, names)


def test_version_records_are_bound_to_one_postgres_cluster(clients):
    os_client, qdrant = clients
    names = temp_names()
    try:
        ensure_indexes(os_client, qdrant, DIMS, **names)
        index = names["versions_index"]
        assert check_source(os_client, "7693907864872656934", index) is True  # first use
        assert check_source(os_client, "7693907864872656934", index) is False  # same cluster
        with pytest.raises(IndexStateError, match="database was rebuilt"):
            check_source(os_client, "1111111111111111111", index)  # e.g. pgdata recreated
    finally:
        cleanup(os_client, qdrant, names)


def test_a_database_that_went_back_in_time_is_detected(clients):
    """A point-in-time restore keeps the cluster id but moves the WAL behind recorded LSNs."""
    os_client, qdrant = clients
    names = temp_names()
    try:
        ensure_indexes(os_client, qdrant, DIMS, **names)
        index = names["versions_index"]
        OpenSearchVersions(os_client, index).put({7: (5000, False)})
        assert check_source(os_client, "42", index, wal_lsn=9000) is True
        with pytest.raises(IndexStateError, match="back in time"):
            check_source(os_client, "42", index, wal_lsn=4000)
    finally:
        cleanup(os_client, qdrant, names)


def test_missing_doc_versions_with_data_in_the_stores_refuses(clients):
    """The deletes recorded there would be gone: replays would resurrect deleted docs."""
    os_client, qdrant = clients
    names = temp_names()
    try:
        ensure_indexes(os_client, qdrant, DIMS, **names)
        proc = BatchProcessor(
            [
                OpenSearchChunks(os_client, names["chunks_index"]),
                QdrantChunks(qdrant, names["collection"]),
            ],
            OpenSearchVersions(os_client, names["versions_index"]),
            embed=fake_embed,
        )
        proc.process([event(100, "c", "some text")])
        os_client.indices.delete(index=names["versions_index"])
        os_client.indices.refresh(index=names["chunks_index"])
        with pytest.raises(IndexStateError, match="is missing but the chunk stores hold data"):
            ensure_indexes(os_client, qdrant, DIMS, **names)
    finally:
        cleanup(os_client, qdrant, names)
