"""OpenSearch and Qdrant implementations of the processor's store interfaces."""

import uuid
from collections.abc import Iterable, Iterator
from datetime import UTC, datetime
from itertools import islice

from opensearchpy import OpenSearch, helpers
from qdrant_client import QdrantClient, models

from common.config import settings
from services.indexer.errors import StoreError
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


def bulk(client: OpenSearch, actions: Iterable[dict], what: str) -> None:
    try:
        helpers.bulk(client, actions)
    except helpers.BulkIndexError as exc:
        # Each error item embeds the failed document's _source (chunk text, tenant, ACL).
        # Keep only id, status and error type so content never reaches logs or DLT headers.
        failed = [
            (op.get("_id"), op.get("status"), (op.get("error") or {}).get("type"))
            for item in exc.errors
            for op in item.values()
        ]
        raise StoreError(
            f"{what}: {len(failed)} writes failed, e.g. {failed[:5]}",
            statuses=[status for _, status, _ in failed],
        ) from None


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
    name = "opensearch"  # the stage label in indexer_stage_seconds

    def __init__(self, client: OpenSearch, index: str = settings.chunks_index):
        self.client, self.index = client, index

    def upsert(self, chunks: list[Chunk], vectors: list[list[float]]) -> None:
        actions = (
            {"_index": self.index, "_id": c.chunk_id, "_source": chunk_fields(c)} for c in chunks
        )
        bulk(self.client, actions, "OpenSearch chunk upsert")

    def delete_older(self, docs: dict[int, int]) -> None:
        # delete_by_query only sees refreshed documents. Without this, an update arriving within
        # the 1s refresh interval of its insert would miss the insert's chunks and orphan them.
        self.client.indices.refresh(index=self.index)
        for part in batched(docs.items(), DELETE_BATCH):
            should = [
                {"bool": {"filter": [{"term": {"doc_id": d}}, {"range": {"lsn": {"lt": lsn}}}]}}
                for d, lsn in part
            ]
            self._delete({"bool": {"should": should, "minimum_should_match": 1}})

    def delete_docs(self, doc_ids: list[int]) -> None:
        self.client.indices.refresh(index=self.index)
        for part in batched(doc_ids, DELETE_BATCH):
            self._delete({"terms": {"doc_id": list(part)}})

    def _delete(self, query: dict) -> None:
        resp = self.client.delete_by_query(
            index=self.index,
            body={"query": query},
            conflicts="proceed",
            refresh=True,  # removed chunks stop matching searches right away
        )
        # With conflicts=proceed, a conflict or timeout leaves chunks behind without an
        # exception; the version would then be recorded and the leftovers never retried.
        if resp.get("failures") or resp.get("version_conflicts") or resp.get("timed_out"):
            raise StoreError(
                f"OpenSearch delete_by_query incomplete: failures={len(resp.get('failures', []))} "
                f"version_conflicts={resp.get('version_conflicts')} timed_out={resp.get('timed_out')}"
            )


class QdrantChunks:
    name = "qdrant"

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

    def delete_docs(self, doc_ids: list[int]) -> None:
        for part in batched(doc_ids, DELETE_BATCH):
            match = models.FieldCondition(key="doc_id", match=models.MatchAny(any=list(part)))
            self.client.delete(
                self.collection,
                points_selector=models.FilterSelector(filter=models.Filter(must=[match])),
                wait=True,
            )


class OpenSearchVersions:
    def __init__(self, client: OpenSearch, index: str = settings.versions_index):
        self.client, self.index = client, index

    def get(self, doc_ids: list[int]) -> dict[int, int]:
        return {d: lsn for d, (lsn, _) in self.lookup(doc_ids).items()}

    def lookup(self, doc_ids: list[int]) -> dict[int, tuple[int, bool]]:
        """(lsn, hidden) per doc that has a record."""
        if not doc_ids:
            return {}
        # mget is real-time: it sees writes immediately, without waiting for a refresh.
        resp = self.client.mget(index=self.index, body={"ids": [str(d) for d in doc_ids]})
        # mget answers 200 even when a shard is unavailable, with an `error` entry in place of
        # the doc. Reading that as "no version" would let stale events through, so it's an
        # outage (systemic), not a missing record.
        if any("error" in d or "found" not in d for d in resp["docs"]):
            raise StoreError("doc_versions mget returned per-document errors")
        return {
            int(d["_id"]): (d["_source"]["lsn"], d["_source"].get("hidden", False))
            for d in resp["docs"]
            if d["found"]
        }

    def put(self, versions: dict[int, tuple]) -> None:
        """Values are (lsn, deleted) or (lsn, deleted, hidden). The LSN doubles as OpenSearch's
        external version, so a record can only move forward: a write that isn't newer fails
        with a 409 (a second writer), instead of rolling back."""
        now = datetime.now(UTC).isoformat()
        actions = (
            {
                "_index": self.index,
                "_id": str(doc_id),
                "_version": record[0],
                "_version_type": "external",
                "_source": {
                    "lsn": record[0],
                    "deleted": record[1],
                    "hidden": record[2] if len(record) > 2 else False,
                    "indexed_at": now,
                },
            }
            for doc_id, record in versions.items()
        )
        bulk(self.client, actions, "doc_versions put (409 = a newer version exists)")
