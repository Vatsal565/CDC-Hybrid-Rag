"""OpenSearch and Qdrant implementations of the processor's store interfaces."""

import uuid
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from itertools import islice

from opensearchpy import OpenSearch, helpers
from qdrant_client import QdrantClient, models

from common.config import settings
from services.indexer.events import Chunk

# Qdrant point ids must be unsigned ints or UUIDs, so each chunk id maps to a stable UUID.
POINT_NAMESPACE = uuid.UUID("5b0f7c1e-2d7a-4c1b-9a51-0d3c7f6e8a90")
# Docs per delete request: each adds 3 clauses, and OpenSearch caps a query at 1024.
DELETE_BATCH = 200
UPSERT_BATCH = 256


def point_id(chunk_id: str) -> str:
    return str(uuid.uuid5(POINT_NAMESPACE, chunk_id))


def batched(items: Iterable, n: int) -> Iterator[tuple]:
    """itertools.batched, which needs Python 3.12; the project supports 3.11."""
    it = iter(items)
    while part := tuple(islice(it, n)):
        yield part


def chunk_fields(c: Chunk) -> dict:
    return {
        "doc_id": c.doc_id,
        "chunk_no": c.chunk_no,
        "tenant_id": c.tenant_id,
        "acl": c.acl,
        "title": c.title,
        "text": c.text,
        "source_type": c.source_type,
        "source_id": c.source_id,
        "updated_at": c.updated_at,
        "lsn": c.lsn,
    }


class OpenSearchChunks:
    def __init__(self, client: OpenSearch, index: str = settings.chunks_index):
        self.client, self.index = client, index

    def upsert(self, chunks: list[Chunk], vectors: list[list[float]]) -> None:
        actions = (
            {"_index": self.index, "_id": c.chunk_id, "_source": chunk_fields(c)} for c in chunks
        )
        helpers.bulk(self.client, actions)  # raises BulkIndexError if any document fails

    def delete_older(self, docs: dict[int, int]) -> None:
        # delete_by_query only sees refreshed documents. Without this, an update arriving within
        # the 1s refresh interval of its insert would miss the insert's chunks and orphan them.
        self.client.indices.refresh(index=self.index)
        for part in batched(docs.items(), DELETE_BATCH):
            should = [
                {"bool": {"filter": [{"term": {"doc_id": d}}, {"range": {"lsn": {"lt": lsn}}}]}}
                for d, lsn in part
            ]
            resp = self.client.delete_by_query(
                index=self.index,
                body={"query": {"bool": {"should": should, "minimum_should_match": 1}}},
                conflicts="proceed",
            )
            if resp.get("failures"):
                raise RuntimeError(f"OpenSearch delete_by_query failures: {resp['failures'][:3]}")


class QdrantChunks:
    def __init__(self, client: QdrantClient, collection: str = settings.qdrant_collection):
        self.client, self.collection = client, collection

    def upsert(self, chunks: list[Chunk], vectors: list[list[float]]) -> None:
        points = [
            models.PointStruct(id=point_id(c.chunk_id), vector=v, payload=chunk_fields(c))
            for c, v in zip(chunks, vectors, strict=True)
        ]
        for part in batched(points, UPSERT_BATCH):
            self.client.upsert(self.collection, points=list(part), wait=True)

    def delete_older(self, docs: dict[int, int]) -> None:
        for part in batched(docs.items(), DELETE_BATCH):
            should = [
                models.Filter(
                    must=[
                        models.FieldCondition(key="doc_id", match=models.MatchValue(value=d)),
                        models.FieldCondition(key="lsn", range=models.Range(lt=lsn)),
                    ]
                )
                for d, lsn in part
            ]
            self.client.delete(
                self.collection,
                points_selector=models.FilterSelector(filter=models.Filter(should=should)),
                wait=True,
            )


class OpenSearchVersions:
    def __init__(self, client: OpenSearch, index: str = settings.versions_index):
        self.client, self.index = client, index

    def get(self, doc_ids: list[int]) -> dict[int, int]:
        if not doc_ids:
            return {}
        # mget is real-time: it sees writes immediately, without waiting for a refresh.
        resp = self.client.mget(index=self.index, body={"ids": [str(d) for d in doc_ids]})
        return {int(d["_id"]): d["_source"]["lsn"] for d in resp["docs"] if d.get("found")}

    def put(self, versions: dict[int, tuple[int, bool]]) -> None:
        now = datetime.now(UTC).isoformat()
        actions = (
            {
                "_index": self.index,
                "_id": str(doc_id),
                "_source": {"lsn": lsn, "deleted": deleted, "indexed_at": now},
            }
            for doc_id, (lsn, deleted) in versions.items()
        )
        helpers.bulk(self.client, actions)
