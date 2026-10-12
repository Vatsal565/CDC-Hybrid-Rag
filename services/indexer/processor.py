"""Apply a batch of change events to both indexes (implementation_plan.md decisions #2-#4).

For each batch:
1. Keep the highest-LSN event per doc_id. Each event carries the full row, so it supersedes
   the others; taking the max (not the last seen) stays correct if an older event arrives late.
2. Skip events whose LSN is not newer than the stored version: duplicates and stale replays.
3. Chunk and embed the surviving inserts and updates; upsert the chunks into every store.
4. In every store, delete each applied doc's chunks with an older LSN. For a delete that is all
   of them; for an update, the chunks the new version no longer has.
5. Write version records last. A crash before this point leaves the old versions, so the
   batch is reprocessed on restart instead of being skipped.
"""

import time
from collections.abc import Callable
from dataclasses import dataclass
from typing import Protocol

from services.indexer.chunking import embedding_input, split_text
from services.indexer.events import ChangeEvent, Chunk


class ChunkStore(Protocol):
    def upsert(self, chunks: list[Chunk], vectors: list[list[float]]) -> None: ...

    def delete_older(self, docs: dict[int, int]) -> None:
        """Delete chunks of each doc_id whose lsn is below the given lsn."""

    def delete_docs(self, doc_ids: list[int]) -> None:
        """Delete every chunk of these docs (hiding them, see dlt.Hider)."""


class VersionStore(Protocol):
    def get(self, doc_ids: list[int]) -> dict[int, int]:
        """Last applied lsn per doc_id; missing docs are absent."""

    def put(self, versions: dict[int, tuple]) -> None:
        """Record (lsn, deleted) or (lsn, deleted, hidden) per doc_id."""


@dataclass
class BatchResult:
    received: int = 0
    applied: int = 0
    skipped: int = 0  # superseded within the batch, or not newer than the stored version
    parked: int = 0  # sent to the DLT (set by loop.Indexer)
    deleted: int = 0
    chunks: int = 0
    max_lag_ms: float = 0.0  # commit in Postgres -> written to both stores (excludes op=r)


def to_chunks(event: ChangeEvent) -> list[Chunk]:
    row = event.row
    return [
        Chunk(
            chunk_id=f"{event.doc_id}:{n}",
            doc_id=event.doc_id,
            chunk_no=n,
            tenant_id=row["tenant_id"],
            acl=list(row["acl_principals"] or []),
            title=row["title"],
            text=text,
            source_type=row.get("source_type"),
            source_id=row.get("source_id"),
            updated_at=row["updated_at"],
            lsn=event.lsn,
        )
        for n, text in enumerate(split_text(row["body"]))
    ]


class BatchProcessor:
    def __init__(
        self,
        stores: list[ChunkStore],
        versions: VersionStore,
        embed: Callable[[list[str]], list[list[float]]],
    ):
        self.stores = stores
        self.versions = versions
        self.embed = embed

    def process(self, events: list[ChangeEvent]) -> BatchResult:
        result = BatchResult(received=len(events))
        latest: dict[int, ChangeEvent] = {}
        for e in events:
            if e.doc_id not in latest or e.lsn > latest[e.doc_id].lsn:
                latest[e.doc_id] = e

        stored = self.versions.get(list(latest))
        fresh = [e for e in latest.values() if e.lsn > stored.get(e.doc_id, -1)]
        result.applied = len(fresh)
        result.skipped = len(events) - len(fresh)
        if not fresh:
            return result

        chunks = [c for e in fresh if e.op != "d" for c in to_chunks(e)]
        if chunks:
            vectors = self.embed([embedding_input(c.title, c.text) for c in chunks])
            for store in self.stores:
                store.upsert(chunks, vectors)
        older_than = {e.doc_id: e.lsn for e in fresh}
        for store in self.stores:
            store.delete_older(older_than)
        self.versions.put({e.doc_id: (e.lsn, e.op == "d") for e in fresh})

        now_ms = time.time() * 1000
        result.chunks = len(chunks)
        result.deleted = sum(e.op == "d" for e in fresh)
        # Snapshot reads carry the time the row was read, not a commit time (decision #7).
        result.max_lag_ms = max((now_ms - e.ts_ms for e in fresh if e.op != "r"), default=0.0)
        return result
