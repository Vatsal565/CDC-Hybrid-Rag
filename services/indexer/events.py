"""Debezium change events for `documents`, reduced to what the indexer needs."""

from dataclasses import dataclass

OPS = {"c", "u", "r", "d"}  # create, update, snapshot read, delete
# Debezium's stand-in for an unchanged TOASTed value. REPLICA IDENTITY FULL prevents it
# (verified with a 20 KB body and an ACL-only update); indexing it would replace the real text.
UNAVAILABLE = "__debezium_unavailable_value"


class BadEvent(ValueError):
    """An event the indexer must not apply. Phase 1 stops on it; Phase 2 sends it to the DLT.
    Messages carry ids and field names only, never row content."""


@dataclass(frozen=True)
class ChangeEvent:
    doc_id: int
    op: str
    lsn: int  # source.lsn: the version, per implementation_plan.md decision #2
    ts_ms: int  # source.ts_ms: commit time in Postgres (snapshot read time for op=r)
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
    """Return None only for the tombstone that follows each delete (it exists for log
    compaction and has no LSN). Anything the indexer can't apply safely raises BadEvent."""
    if value is None:
        return None
    op = value["op"]
    if op == "t":
        raise BadEvent("TRUNCATE on documents: the indexes can't follow it; rebuild them")
    if op not in OPS:
        raise BadEvent(f"unsupported Debezium op {op!r}")
    source = value["source"]
    if source.get("lsn") is None:
        raise BadEvent(f"event without source.lsn: key={key} op={op}")
    image = value["before"] if op == "d" else value["after"]
    doc_id = int(key["id"] if key else image["id"])
    if op != "d":
        validate_row(doc_id, value["after"])
    return ChangeEvent(
        doc_id=doc_id,
        op=op,
        lsn=int(source["lsn"]),
        ts_ms=int(source["ts_ms"]),
        row=None if op == "d" else value["after"],
    )


def validate_row(doc_id: int, row: dict) -> None:
    """Fail closed on rows whose tenant or ACL can't be trusted (db/schema.sql has matching
    CHECK constraints). An empty ACL is valid: visible to nobody."""
    for field in ("tenant_id", "title", "body"):
        if row.get(field) == UNAVAILABLE:
            raise BadEvent(f"doc {doc_id}: {field} is Debezium's TOAST placeholder")
    tenant = row.get("tenant_id")
    if not isinstance(tenant, str) or not tenant.strip():
        raise BadEvent(f"doc {doc_id}: blank tenant_id")
    acl = row.get("acl_principals") or []
    if any(not isinstance(p, str) or not p.strip() or p == UNAVAILABLE for p in acl):
        raise BadEvent(f"doc {doc_id}: acl_principals has a NULL, blank or placeholder entry")
