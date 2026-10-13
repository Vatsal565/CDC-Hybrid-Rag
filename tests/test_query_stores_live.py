"""The query API's searches against real OpenSearch and Qdrant, in throwaway indexes.

Two tenants hold identical texts (as HERB does), so a filter that leaks shows up as a result
from the wrong tenant. Skipped when the services aren't reachable (e.g. in CI).
"""

import uuid
from datetime import UTC, datetime

import pytest

opensearchpy = pytest.importorskip("opensearchpy")
qdrant_client = pytest.importorskip("qdrant_client")

from common import canary
from common.auth import Caller
from common.config import settings
from common.filters import build
from services.indexer.events import Chunk
from services.indexer.indexes import ensure_indexes
from services.indexer.stores import OpenSearchChunks, QdrantChunks
from services.query_api.retrieval import StoreUnavailable
from services.query_api.stores import RETURN_FIELDS, KeywordIndex, VectorIndex

DIMS = 4
TEXT = "Escalation for customer CUST-0001: the alert digest misses critical incidents"
# (doc_id, tenant, acl, updated_at, vector)
DOCS = [
    (1, "slack", ["group:ActionGenie"], "2024-01-10T00:00:00Z", [1.0, 0.0, 0.0, 0.0]),
    (2, "slack", ["group:SearchFlow"], "2024-01-10T00:00:00Z", [0.9, 0.1, 0.0, 0.0]),
    (3, "tableau", ["group:ActionGenie"], "2024-01-10T00:00:00Z", [1.0, 0.0, 0.0, 0.0]),
    (4, "slack", [], "2024-01-10T00:00:00Z", [1.0, 0.0, 0.0, 0.0]),
    (5, "slack", ["eid_1"], "2024-03-01T00:00:00Z", [0.8, 0.2, 0.0, 0.0]),
    (6, "slack", ["group:actiongenie"], "2024-01-10T00:00:00Z", [1.0, 0.0, 0.0, 0.0]),
    (7, "slack", ["EID_1"], "2024-01-10T00:00:00Z", [1.0, 0.0, 0.0, 0.0]),
    (9, canary.TENANT, canary.ACL, "2026-10-13T08:00:05.250000Z", [1.0, 0.0, 0.0, 0.0]),
]
CALLER = Caller("eid_1", "slack", ("ActionGenie",))


def source(tenant: str, doc_id: int) -> tuple[str, str]:
    if tenant == canary.TENANT:
        return canary.SOURCE_TYPE, canary.SOURCE_ID
    return "slack", f"P/{doc_id}"


@pytest.fixture(scope="module")
def indexes():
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
    suffix = uuid.uuid4().hex[:8]
    names = {
        "chunks_index": f"test_qchunks_{suffix}",
        "versions_index": f"test_qversions_{suffix}",
        "collection": f"test_qchunks_{suffix}",
    }
    ensure_indexes(os_client, qdrant, DIMS, **names)
    chunks = [
        Chunk(f"{d}:0", d, 0, tenant, acl, f"Doc {d}", TEXT, *source(tenant, d), at, 10)
        for d, tenant, acl, at, _ in DOCS
    ]
    vectors = [v for *_, v in DOCS]
    OpenSearchChunks(os_client, names["chunks_index"]).upsert(chunks, vectors)
    QdrantChunks(qdrant, names["collection"]).upsert(chunks, vectors)
    os_client.indices.refresh(index=names["chunks_index"])
    yield KeywordIndex(os_client, names["chunks_index"]), VectorIndex(qdrant, names["collection"])
    os_client.indices.delete(index=[names["chunks_index"], names["versions_index"]])
    qdrant.delete_collection(names["collection"])


def docs(hits) -> set[int]:
    return {h.doc_id for h in hits}


def test_both_retrievers_return_only_the_callers_tenant_and_acl(indexes):
    keyword, vector = indexes
    flt = build(CALLER)
    # 2: same tenant, other group. 3: same group name, other tenant. 4: empty ACL.
    # 6, 7: the caller's group and user id in another case. 9: the canary.
    assert docs(keyword.search("alert digest", flt, 50)) == {1, 5}
    assert docs(vector.search([1.0, 0.0, 0.0, 0.0], flt, 50)) == {1, 5}


def test_exact_ids_match_whole(indexes):
    keyword, _ = indexes
    hits = keyword.search("CUST-0001", build(CALLER), 50)
    assert docs(hits) == {1, 5}
    assert "CUST-0001" in hits[0].snippet


def test_date_window_applies_to_both(indexes):
    keyword, vector = indexes
    flt = build(CALLER, since=datetime(2024, 2, 1, tzinfo=UTC))
    assert docs(keyword.search("alert", flt, 50)) == {5}
    assert docs(vector.search([1.0, 0.0, 0.0, 0.0], flt, 50)) == {5}
    flt = build(CALLER, until=datetime(2024, 2, 1, tzinfo=UTC))
    assert docs(keyword.search("alert", flt, 50)) == {1}
    assert docs(vector.search([1.0, 0.0, 0.0, 0.0], flt, 50)) == {1}


def test_hits_never_carry_acl_or_tenant(indexes):
    assert "acl" not in RETURN_FIELDS and "tenant_id" not in RETURN_FIELDS
    keyword, vector = indexes
    for h in keyword.search("alert", build(CALLER), 50) + vector.search(
        [1.0, 0.0, 0.0, 0.0], build(CALLER), 50
    ):
        assert set(vars(h)) == {
            "chunk_id",
            "doc_id",
            "title",
            "text",
            "snippet",
            "source_type",
            "source_id",
            "updated_at",
            "score",  # internal: SearchResult (the response) has no score field
        }


def test_a_missing_index_is_a_store_failure(indexes):
    keyword, vector = indexes
    with pytest.raises(StoreUnavailable):
        KeywordIndex(keyword.client, f"missing_{uuid.uuid4().hex[:8]}").search(
            "alert", build(CALLER), 5
        )
    with pytest.raises(StoreUnavailable):
        VectorIndex(vector.client, f"missing_{uuid.uuid4().hex[:8]}").search(
            [1.0, 0.0, 0.0, 0.0], build(CALLER), 5
        )


def test_wildcard_names_are_refused():
    for name in ("chunks*", "*", "a,b", "_all", ".hidden"):
        with pytest.raises(ValueError):
            KeywordIndex(None, name)


def test_canary_time_is_read_from_both_stores(indexes):
    expected = datetime(2026, 10, 13, 8, 0, 5, 250000, tzinfo=UTC)
    for store in indexes:
        store.check_fields()
        assert store.canary_updated_at() == expected


def test_fields_that_are_not_keyword_refuse_to_serve(indexes):
    keyword, vector = indexes
    name = f"test_badmap_{uuid.uuid4().hex[:8]}"
    keyword.client.indices.create(
        index=name, body={"mappings": {"properties": {"tenant_id": {"type": "text"}}}}
    )
    vector.client.create_collection(
        name, vectors_config=qdrant_client.models.VectorParams(size=DIMS, distance="Cosine")
    )
    try:
        with pytest.raises(StoreUnavailable, match="not a plain keyword"):
            KeywordIndex(keyword.client, name).check_fields()
        with pytest.raises(StoreUnavailable, match="not keyword"):
            VectorIndex(vector.client, name).check_fields()
        with pytest.raises(StoreUnavailable):  # no updated_at mapping to sort on
            KeywordIndex(keyword.client, name).canary_updated_at()
    finally:
        keyword.client.indices.delete(index=name)
        vector.client.delete_collection(name)


def test_a_keyword_with_a_normalizer_refuses_to_serve(indexes):
    keyword, _ = indexes
    name = f"test_normalized_{uuid.uuid4().hex[:8]}"
    keyword.client.indices.create(
        index=name,
        body={
            "settings": {
                "analysis": {"normalizer": {"lc": {"type": "custom", "filter": ["lowercase"]}}}
            },
            "mappings": {
                "properties": {
                    "tenant_id": {"type": "keyword"},
                    "acl": {"type": "keyword", "normalizer": "lc"},
                }
            },
        },
    )
    try:
        with pytest.raises(StoreUnavailable, match="acl .* not a plain keyword"):
            KeywordIndex(keyword.client, name).check_fields()
    finally:
        keyword.client.indices.delete(index=name)
