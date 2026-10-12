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

log = logging.getLogger("indexer")


@dataclass(frozen=True)
class Parked:
    msg: object  # the original Kafka message
    error: BaseException
    doc_id: int | None = None
    lsn: int | None = None


def headers(p: Parked, hidden: bool, now: datetime | None = None) -> list[tuple[str, bytes]]:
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
        "dlt.parked_at": now.isoformat(),
    }
    return [(k, str(v).encode()) for k, v in values.items() if v is not None]


class Parker:
    def __init__(self, producer, topic: str, hider=None):
        """hider (step 3) removes a parked doc's chunks before parking; None parks only."""
        self.producer, self.topic, self.hider = producer, topic, hider

    def park(self, entries: list[Parked]) -> int:
        hidden = self.hider.hide(entries) if self.hider else set()
        failed: list[str] = []

        def delivered(err, _msg):
            if err is not None:
                failed.append(str(err))

        for p in entries:
            self.producer.produce(
                self.topic,
                key=p.msg.key(),
                value=p.msg.value(),
                headers=headers(p, p.doc_id in hidden),
                on_delivery=delivered,
            )
        if self.producer.flush(30) or failed:
            raise DeliveryFailed(f"DLT write not acknowledged: {failed[:3] or 'flush timeout'}")
        for p in entries:
            log.warning(
                "parked %s[%s]@%s (doc %s, lsn %s%s) in %s: %s",
                p.msg.topic(),
                p.msg.partition(),
                p.msg.offset(),
                p.doc_id,
                p.lsn,
                ", hidden" if p.doc_id in hidden else "",
                self.topic,
                describe(p.error),
            )
        return len(entries)
