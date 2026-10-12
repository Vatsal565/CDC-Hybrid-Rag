"""Debezium change events for `documents`, reduced to what the indexer needs."""

from dataclasses import dataclass

OPS = {"c", "u", "r", "d"}  # create, update, snapshot read, delete
# Debezium's stand-in for an unchanged TOASTed value. REPLICA IDENTITY FULL prevents it
# (verified with a 20 KB body and an ACL-only update); indexing it would replace the real text.
UNAVAILABLE = "__debezium_unavailable_value"


class BadEvent(ValueError):
    """An event the indexer must not apply: parked in the DLT, or with fatal=True a reason to
    stop. Carries the doc id and LSN when known so parking can hide the right document.
    Messages carry ids and field names only, never row content."""

    def __init__(
        self, message: str, doc_id: int | None = None, lsn: int | None = None, fatal=False
    ):
        super().__init__(message)
        self.doc_id, self.lsn, self.fatal = doc_id, lsn, fatal


@dataclass(frozen=True)
class ChangeEvent:
    doc_id: int
    op: str
    lsn: int  # source.lsn: the version, per implementation_plan.md decision #2
    ts_ms: int  # source.ts_ms: commit time in Postgres (snapshot read time for op=r)
    row: dict | None  # after-image for c/u/r; None for d
    replayed: bool = False  # re-sent from the DLT (its ts_ms is the original commit time)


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
        raise BadEvent(
            "TRUNCATE on documents: the indexes can't follow it; rebuild them", fatal=True
        )
    source = value["source"]
    lsn = None if source.get("lsn") is None else int(source["lsn"])
    image = (value["before"] if op == "d" else value["after"]) or {}
    raw_id = key["id"] if key else image.get("id")
    doc_id = None if raw_id is None else int(raw_id)
    if op not in OPS:
        raise BadEvent(f"unsupported Debezium op {op!r}", doc_id, lsn)
    if lsn is None:
        raise BadEvent(f"event without source.lsn: doc {doc_id} op={op}", doc_id)
    if doc_id is None:
        raise BadEvent(f"event without a document id: op={op}", lsn=lsn)
    if op != "d":
        validate_row(doc_id, lsn, value["after"])
    return ChangeEvent(
        doc_id=doc_id,
        op=op,
        lsn=lsn,
        ts_ms=int(source["ts_ms"]),
        row=None if op == "d" else value["after"],
    )


def validate_row(doc_id: int, lsn: int, row: dict) -> None:
    """Fail closed on rows whose tenant or ACL can't be trusted (db/schema.sql has matching
    CHECK constraints). An empty ACL is valid: visible to nobody."""
    for field in ("tenant_id", "title", "body"):
        if row.get(field) == UNAVAILABLE:
            raise BadEvent(f"doc {doc_id}: {field} is Debezium's TOAST placeholder", doc_id, lsn)
    tenant = row.get("tenant_id")
    if not isinstance(tenant, str) or not tenant.strip():
        raise BadEvent(f"doc {doc_id}: blank tenant_id", doc_id, lsn)
    acl = row.get("acl_principals") or []
    if any(not isinstance(p, str) or not p.strip() or p == UNAVAILABLE for p in acl):
        raise BadEvent(
            f"doc {doc_id}: acl_principals has a NULL, blank or placeholder entry", doc_id, lsn
        )
