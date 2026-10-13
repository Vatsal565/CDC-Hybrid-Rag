"""/search from verified caller to results: health gate, filter, retrieve, re-check, rank.

Tenant and principals come only from the `Caller` (a verified token). Results carry ranks,
never scores, and only display fields: never ACLs, tenants or vectors.
"""

import logging
from dataclasses import dataclass
from datetime import datetime
from typing import Protocol

from common.auth import Caller
from common.filters import build
from services.query_api.retrieval import Candidate, Retriever

log = logging.getLogger("query_api")


class Recheck(Protocol):
    def visible(self, caller: Caller, doc_ids: set[int]) -> set[int]: ...


class Health(Protocol):
    def check(self) -> None: ...


@dataclass(frozen=True)
class Result:
    rank: int
    chunk_id: str
    doc_id: int
    title: str
    snippet: str
    source_type: str | None
    source_id: str | None
    updated_at: str
    bm25_rank: int | None
    vector_rank: int | None


class SearchService:
    def __init__(self, retriever: Retriever, recheck: Recheck, gate: Health):
        self.retriever, self.recheck, self.gate = retriever, recheck, gate

    def candidates(
        self,
        caller: Caller,
        query: str,
        mode: str,
        since: datetime | None = None,
        until: datetime | None = None,
    ) -> list[Candidate]:
        """Fused candidates the caller may see according to Postgres, best first."""
        self.gate.check()
        found = self.retriever.search(query, build(caller, since, until), mode)
        allowed = self.recheck.visible(caller, {c.hit.doc_id for c in found})
        if dropped := sorted({c.hit.doc_id for c in found} - allowed):
            # The index disagrees with Postgres: stale, hidden-but-not-yet, or a second writer.
            log.warning("recheck dropped %d docs the index offered: %s", len(dropped), dropped)
        return [c for c in found if c.hit.doc_id in allowed]

    def search(self, caller: Caller, query: str, mode: str, k: int, **window) -> list[Result]:
        kept = self.candidates(caller, query, mode, **window)[:k]
        return [
            Result(
                rank=i,
                chunk_id=c.hit.chunk_id,
                doc_id=c.hit.doc_id,
                title=c.hit.title,
                snippet=c.hit.snippet,
                source_type=c.hit.source_type,
                source_id=c.hit.source_id,
                updated_at=c.hit.updated_at,
                bm25_rank=c.ranks.get("bm25"),
                vector_rank=c.ranks.get("vector"),
            )
            for i, c in enumerate(kept, start=1)
        ]
