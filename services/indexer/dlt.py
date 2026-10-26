"""Parking events that can't be applied in the dead-letter topic (implementation_plan.md
Phase 2).

A parked record is the original message, byte for byte (key and value keep their Avro schema
ids), plus headers saying what went wrong and where it came from. Headers never carry row
content: error text comes from failures.describe. The caller commits the original offset only
after park() returns, i.e. after the DLT write is acknowledged.
"""

import logging
from dataclasses import dataclass
from datetime import UTC, datetime

from services.indexer.errors import DeliveryFailed
from services.indexer.failures import classify, describe
from services.indexer.metrics import PARKED, PARKED_REASONS

log = logging.getLogger("indexer")


@dataclass(frozen=True)
class Parked:
    msg: object  # the original Kafka message
    error: BaseException
    doc_id: int | None = None
    lsn: int | None = None


def replayed(msg) -> bool:
    """True for a message the dlt_replayer re-sent (it carries dlt.replayed_from)."""
    return any(k == "dlt.replayed_from" for k, _ in (msg.headers() or []))


def headers(
    p: Parked, hidden: bool, attempts: int = 1, now: datetime | None = None
) -> list[tuple[str, bytes]]:
    now = now or datetime.now(UTC)
    values = {
        "dlt.error": describe(p.error),
        "dlt.error.kind": classify(p.error).value,
        "dlt.topic": p.msg.topic(),
        "dlt.partition": p.msg.partition(),
        "dlt.offset": p.msg.offset(),
        "dlt.doc_id": p.doc_id,
        "dlt.lsn": p.lsn,
        "dlt.hidden": "true" if hidden else "false",
        "dlt.attempts": attempts,
        "dlt.parked_at": now.isoformat(),
    }
    return [(k, str(v).encode()) for k, v in values.items() if v is not None]


class Hider:
    """Hide rather than stale (implementation_plan.md Phase 2): before an event is parked,
    remove its document's chunks from every store, so a change we couldn't apply (say, a
    revoked principal) never leaves an outdated, possibly wider-access copy searchable.

    - Known LSN: hide only if newer than the doc's recorded version (an older event changes
      nothing the index shows), and move the record to LSN - 1, marked hidden. Stragglers
      older than the parked event are then skipped and can't un-hide the doc, while replaying
      the parked event (or any newer change) applies normally.
    - Unknown LSN (the value couldn't be decoded): hide. If the doc is already hidden by an
      earlier parked event at P (record P - 1), this one is newer, so move the record to P:
      replaying that older event must not un-hide the doc either.
    - Unknown LSN on a replayed copy: change nothing. It was handled when first parked, and the
      doc may have legitimately changed since; hiding it again would remove a current doc.
    """

    def __init__(self, stores: list, versions):
        self.stores, self.versions = stores, versions

    def hide(self, entries: list[Parked]) -> set[int]:
        known: dict[int, int] = {}
        unknown: set[int] = set()
        for p in entries:
            if p.doc_id is None:
                continue  # loop.Indexer stops on these: nothing to hide without the doc
            if p.lsn is not None:
                known[p.doc_id] = max(p.lsn, known.get(p.doc_id, p.lsn))
            elif not replayed(p.msg):
                unknown.add(p.doc_id)
        docs = set(known) | unknown
        if not docs:
            return set()
        stored = self.versions.lookup(sorted(docs))
        hidden, markers = set(), {}
        for d in docs:
            lsn, was_hidden = stored.get(d, (-1, False))
            candidates = []
            if d in known and known[d] > lsn:
                hidden.add(d)
                candidates.append(known[d] - 1)
            if d in unknown:
                hidden.add(d)
                if was_hidden:
                    candidates.append(lsn + 1)
            marker = max(candidates, default=None)
            if marker is not None and marker > lsn:
                markers[d] = (marker, False, True)
        if not hidden:
            return set()
        for store in self.stores:
            store.delete_docs(sorted(hidden))
        if markers:
            self.versions.put(markers)
        return hidden


class Parker:
    def __init__(self, producer, topic: str, hider=None):
        """hider (step 3) removes a parked doc's chunks before parking; None parks only."""
        self.producer, self.topic, self.hider = producer, topic, hider

    def park(self, entries: list[Parked], attempts: int = 1) -> int:
        hidden = self.hider.hide(entries) if self.hider else set()
        failed: list[tuple[str, bool]] = []

        def delivered(err, _msg):
            if err is not None:
                retriable = getattr(err, "retriable", lambda: True)()
                failed.append((str(err), retriable))

        for p in entries:
            self.producer.produce(
                self.topic,
                key=p.msg.key(),
                value=p.msg.value(),
                headers=headers(p, p.doc_id in hidden, attempts),
                on_delivery=delivered,
            )
        if self.producer.flush(30) or failed:
            permanent = any(not retriable for _, retriable in failed)
            reasons = [reason for reason, _ in failed[:3]] or ["flush timeout"]
            raise DeliveryFailed(f"DLT write not acknowledged: {reasons}", permanent=permanent)
        for p in entries:
            PARKED.labels("true" if p.doc_id in hidden else "false").inc()
            PARKED_REASONS.labels(type(p.error).__name__).inc()
            log.warning(
                "parked %s[%s]@%s (doc %s, lsn %s%s) in %s after %d attempt(s): %s",
                p.msg.topic(),
                p.msg.partition(),
                p.msg.offset(),
                p.doc_id,
                p.lsn,
                ", hidden" if p.doc_id in hidden else "",
                self.topic,
                attempts,
                describe(p.error),
            )
        return len(entries)
