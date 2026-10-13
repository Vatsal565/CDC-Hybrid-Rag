"""Hybrid retrieval: BM25 and vector search in parallel, fused with RRF (plan decision #6).

Both retrievers get the same `SearchFilter`, so each ranks only the caller's documents. If a
retriever's store fails, the whole search fails (`StoreUnavailable`, a 503): a store that
still answers may hold pre-change state during a write-path outage, so there is no fallback
to the other one, in any mode. Store clients live in stores.py; this module stays free of
them so it can be tested with fakes.
"""

import threading
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Protocol

from common.filters import SearchFilter

MODES = ("hybrid", "bm25", "vector")


class StoreUnavailable(Exception):
    """A search store failed or timed out. The message names the store, never content."""


@dataclass(frozen=True)
class Hit:
    chunk_id: str
    doc_id: int
    title: str
    text: str  # the whole chunk: for the reranker and the answer prompt, not for responses
    snippet: str
    source_type: str | None
    source_id: str | None
    updated_at: str


@dataclass
class Candidate:
    hit: Hit
    score: float  # RRF score: internal ordering only, never returned
    ranks: dict[str, int] = field(default_factory=dict)  # retriever -> 1-based rank


class KeywordStore(Protocol):
    def search(self, query: str, flt: SearchFilter, n: int) -> list[Hit]: ...


class VectorStore(Protocol):
    def search(self, vector: list[float], flt: SearchFilter, n: int) -> list[Hit]: ...


def rrf(results: dict[str, list[Hit]], k: int) -> list[Candidate]:
    """Reciprocal rank fusion: score = sum over retrievers of 1 / (k + rank). Ties go to the
    better single rank, then the chunk id, so the order is deterministic. A chunk found by
    both keeps the BM25 hit, whose snippet is the highlighted passage."""
    merged: dict[str, Candidate] = {}
    for name in sorted(results, key=lambda n: n != "bm25"):
        for rank, hit in enumerate(results[name], start=1):
            c = merged.setdefault(hit.chunk_id, Candidate(hit, 0.0))
            if name in c.ranks:
                continue  # a retriever returning a chunk twice counts once
            c.ranks[name] = rank
            c.score += 1.0 / (k + rank)
    return sorted(merged.values(), key=lambda c: (-c.score, min(c.ranks.values()), c.hit.chunk_id))


class QueryEmbedder:
    """Embeds one query with the model's query instruction. One at a time: the model isn't
    shared safely across threads, and a query takes a few milliseconds."""

    def __init__(self, embed: Callable[[list[str]], list[list[float]]], instruction: str):
        self.embed, self.instruction = embed, instruction
        self.lock = threading.Lock()

    def __call__(self, query: str) -> list[float]:
        with self.lock:
            return self.embed([self.instruction + query])[0]


class Retriever:
    def __init__(
        self,
        keyword: KeywordStore,
        vector: VectorStore,
        embed_query: Callable[[str], list[float]],
        top_n: int,
        rrf_k: int,
        pool: ThreadPoolExecutor | None = None,
    ):
        self.keyword, self.vector, self.embed_query = keyword, vector, embed_query
        self.top_n, self.rrf_k = top_n, rrf_k
        self.pool = pool or ThreadPoolExecutor(max_workers=8, thread_name_prefix="retrieve")

    def search(self, query: str, flt: SearchFilter, mode: str) -> list[Candidate]:
        if mode not in MODES:
            raise ValueError(f"mode must be one of {MODES}")
        jobs = {}
        if mode in ("hybrid", "bm25"):
            jobs["bm25"] = self.pool.submit(self.keyword.search, query, flt, self.top_n)
        if mode in ("hybrid", "vector"):
            jobs["vector"] = self.pool.submit(self._vector, query, flt)
        return rrf({name: job.result() for name, job in jobs.items()}, self.rrf_k)

    def _vector(self, query: str, flt: SearchFilter) -> list[Hit]:
        return self.vector.search(self.embed_query(query), flt, self.top_n)
