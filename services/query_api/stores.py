"""The query API's read side of OpenSearch (BM25) and Qdrant (vectors).

Phase 3 security rules that live here (docs/implementation_plan.md):
- Query text goes only into `multi_match` over explicit fields, never `query_string`.
- The index and collection are named exactly; wildcards and lists are refused.
- Every read is a filtered search with the caller's `SearchFilter`: nothing is fetched by id
  (get/mget/retrieve), so no chunk can bypass the tenant/ACL conditions.
- Only the fields a response may show are requested: never `acl`, `tenant_id` or vectors.
- Store failures become `StoreUnavailable` carrying the store and error type only.
- `check_fields` refuses to serve unless `tenant_id` and `acl` are plain keyword fields
  (no normalizer or other options): exact, case-sensitive matching is what the filter
  relies on.
- `canary_updated_at` reads only the canary row (its tenant and source), for the health gate.
"""

from datetime import datetime

import httpx
from opensearchpy import OpenSearch
from opensearchpy.exceptions import OpenSearchException
from qdrant_client import QdrantClient, models
from qdrant_client.http.exceptions import ApiException

from common import canary
from common.filters import SearchFilter
from services.query_api.retrieval import Hit, StoreUnavailable

MATCH_FIELDS = ["title", "text", "title.exact", "text.exact"]
RETURN_FIELDS = ["doc_id", "chunk_no", "title", "text", "source_type", "source_id", "updated_at"]
SNIPPET_CHARS = 240
TIMEOUT_S = 10
KEYWORD_FIELDS = ("tenant_id", "acl")


def exact_name(name: str) -> str:
    if not name or any(c in name for c in "*?,") or name.startswith(("_", "-", ".")):
        raise ValueError(f"not a single concrete index name: {name!r}")
    return name


def snippet(text: str) -> str:
    if len(text) <= SNIPPET_CHARS:
        return text
    cut = text[:SNIPPET_CHARS].rsplit(" ", 1)[0]
    return cut + " …"


def to_hit(fields: dict, passage: str | None = None, score: float = 0.0) -> Hit:
    return Hit(
        chunk_id=f"{fields['doc_id']}:{fields['chunk_no']}",
        doc_id=int(fields["doc_id"]),
        title=fields["title"],
        text=fields["text"],
        snippet=passage or snippet(fields["text"]),
        source_type=fields.get("source_type"),
        source_id=fields.get("source_id"),
        updated_at=fields["updated_at"],
        score=score,
    )


class KeywordIndex:
    def __init__(self, client: OpenSearch, index: str):
        self.client, self.index = client, exact_name(index)

    def search(self, query: str, flt: SearchFilter, n: int) -> list[Hit]:
        body = {
            "size": n,
            "query": {
                "bool": {
                    "must": [
                        {
                            "multi_match": {
                                "query": query,
                                "fields": MATCH_FIELDS,
                                "type": "best_fields",
                                "tie_breaker": 0.3,
                            }
                        }
                    ],
                    "filter": flt.opensearch,
                }
            },
            "_source": RETURN_FIELDS,
            # Plain-text passages (no tags): clients must treat snippets as text, not HTML.
            "highlight": {
                "pre_tags": [""],
                "post_tags": [""],
                "fields": {"text": {"fragment_size": SNIPPET_CHARS, "number_of_fragments": 1}},
            },
        }
        try:
            resp = self.client.search(
                index=self.index,
                body=body,
                allow_partial_search_results=False,
                request_timeout=TIMEOUT_S,
            )
        except OpenSearchException as exc:
            raise StoreUnavailable(f"opensearch: {type(exc).__name__}") from None
        if resp.get("timed_out") or resp["_shards"].get("failed"):
            raise StoreUnavailable("opensearch: partial results")
        return [
            to_hit(h["_source"], (h.get("highlight", {}).get("text") or [None])[0], h["_score"])
            for h in resp["hits"]["hits"]
        ]

    def check_fields(self) -> None:
        try:
            mapping = self.client.indices.get_mapping(index=self.index)[self.index]["mappings"]
        except OpenSearchException as exc:
            raise StoreUnavailable(f"opensearch: {type(exc).__name__}") from None
        for field in KEYWORD_FIELDS:
            found = mapping.get("properties", {}).get(field)
            if found != {"type": "keyword"}:
                raise StoreUnavailable(
                    f"opensearch: {self.index}.{field} is {found!r}, not a plain keyword; "
                    f"refusing to serve (rebuild the indexes)"
                )

    def canary_updated_at(self) -> datetime | None:
        body = {
            "size": 1,
            "query": {
                "bool": {
                    "filter": [
                        {"term": {"tenant_id": canary.TENANT}},
                        {"term": {"source_type": canary.SOURCE_TYPE}},
                        {"term": {"source_id": canary.SOURCE_ID}},
                    ]
                }
            },
            "sort": [{"updated_at": "desc"}],
            "_source": ["updated_at"],
        }
        try:
            resp = self.client.search(index=self.index, body=body, request_timeout=TIMEOUT_S)
        except OpenSearchException as exc:
            raise StoreUnavailable(f"opensearch: {type(exc).__name__}") from None
        hits = resp["hits"]["hits"]
        return datetime.fromisoformat(hits[0]["_source"]["updated_at"]) if hits else None


class VectorIndex:
    def __init__(self, client: QdrantClient, collection: str):
        self.client, self.collection = client, exact_name(collection)

    def search(self, vector: list[float], flt: SearchFilter, n: int) -> list[Hit]:
        query_filter = models.Filter.model_validate(flt.qdrant)
        try:
            resp = self.client.query_points(
                self.collection,
                query=vector,
                query_filter=query_filter,
                limit=n,
                with_payload=RETURN_FIELDS,
                with_vectors=False,
                timeout=TIMEOUT_S,
            )
        except (ApiException, httpx.HTTPError) as exc:
            raise StoreUnavailable(f"qdrant: {type(exc).__name__}") from None
        return [to_hit(p.payload, score=p.score) for p in resp.points]

    def check_fields(self) -> None:
        try:
            schema = self.client.get_collection(self.collection).payload_schema
        except (ApiException, httpx.HTTPError) as exc:
            raise StoreUnavailable(f"qdrant: {type(exc).__name__}") from None
        for field in KEYWORD_FIELDS:
            found = schema.get(field)
            if found is None or found.data_type != models.PayloadSchemaType.KEYWORD:
                kind = found and found.data_type
                raise StoreUnavailable(
                    f"qdrant: {self.collection}.{field} has payload index {kind!r}, not "
                    f"keyword; refusing to serve (rebuild the indexes)"
                )

    def canary_updated_at(self) -> datetime | None:
        only_canary = models.Filter(
            must=[
                models.FieldCondition(key=key, match=models.MatchValue(value=value))
                for key, value in (
                    ("tenant_id", canary.TENANT),
                    ("source_type", canary.SOURCE_TYPE),
                    ("source_id", canary.SOURCE_ID),
                )
            ]
        )
        try:
            points, _ = self.client.scroll(
                self.collection,
                scroll_filter=only_canary,
                limit=10,
                with_payload=["updated_at"],
                with_vectors=False,
                timeout=TIMEOUT_S,
            )
        except (ApiException, httpx.HTTPError) as exc:
            raise StoreUnavailable(f"qdrant: {type(exc).__name__}") from None
        times = [datetime.fromisoformat(p.payload["updated_at"]) for p in points]
        return max(times, default=None)
