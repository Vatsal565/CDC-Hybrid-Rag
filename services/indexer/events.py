"""Debezium change events for `documents`, reduced to what the indexer needs."""

from dataclasses import dataclass

OPS = {"c", "u", "r", "d"}  # create, update, snapshot read, delete


@dataclass(frozen=True)
class ChangeEvent:
    doc_id: int
    op: str
    lsn: int  # source.lsn: the version, per implementation_plan.md decision #2
    ts_ms: int  # source.ts_ms: commit time in Postgres, for freshness
    row: dict | None  # after-image for c/u/r; None for d


@dataclass(frozen=True)
class Chunk:
    chunk_id: str  # "{doc_id}:{chunk_no}"
    doc_id: int
    chunk_no: int
    tenant_id: str
    acl: list[str]
    title: str
    text: str
    source_type: str | None
    source_id: str | None
    updated_at: str
    lsn: int


def from_debezium(key: dict | None, value: dict | None) -> ChangeEvent | None:
    """Return None for messages the indexer ignores: the tombstone that follows each delete
    (it exists for log compaction and has no LSN) and operations other than c/u/r/d."""
    if value is None:
        return None
    op = value["op"]
    if op not in OPS:
        return None
    source = value["source"]
    if source.get("lsn") is None:
        raise ValueError(f"event without source.lsn: key={key} op={op}")
    image = value["before"] if op == "d" else value["after"]
    doc_id = key["id"] if key else image["id"]
    return ChangeEvent(
        doc_id=int(doc_id),
        op=op,
        lsn=int(source["lsn"]),
        ts_ms=int(source["ts_ms"]),
        row=None if op == "d" else value["after"],
    )
