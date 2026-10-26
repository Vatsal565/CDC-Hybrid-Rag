"""Phase 5 alert drill: do the parked-event and paused-indexer alerts fire in real Prometheus?

Runs the real indexer loop (`Indexer`, `Parker`, `Telemetry`, `DltBacklog`) with a stand-in
consumer and processor, so the live pipeline, the live DLT and the stack stay untouched:
  - the DLT is a throwaway Kafka topic (created here, deleted at the end)
  - one event is rejected by the "store" (a 4xx: parked, its doc hidden), and the store then
    "goes down" for 45s (the loop pauses and retries), both through the real code paths
  - the process serves its metrics on 127.0.0.1:8002 for Prometheus to scrape, then asks
    Prometheus (localhost:9090) which alerts fired, and compares with what must fire.

Prometheus must scrape port 8002 for the drill. Add this job to docker/prometheus/prometheus.yml
and reload (`docker compose ... kill -s HUP prometheus`), then remove it again:
  - job_name: drill
    static_configs: [{targets: ["host.docker.internal:8002"]}]

Usage: python scripts/alerts_drill.py     exit 0 = every expected alert fired, 1 = one did not
"""

import json
import sys
import threading
import time
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass

from confluent_kafka import Consumer as Consumer_
from confluent_kafka import Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from prometheus_client import start_http_server

from common.config import settings
from services.indexer.dlt import Parker
from services.indexer.errors import StoreError
from services.indexer.loop import Indexer
from services.indexer.metrics import PAUSED
from services.indexer.processor import BatchResult
from services.indexer.telemetry import DltBacklog, Telemetry

PORT = 8002
PROMETHEUS = "http://localhost:9090"
OUTAGE_S = 45
EXPECTED = {"EventParked", "DeadLetterPending", "IndexerPaused"}


@dataclass(frozen=True)
class TP:
    topic: str
    partition: int
    offset: int = -1001


class Msg:
    def __init__(self, offset: int, doc_id: int):
        self._o, self.doc_id = offset, doc_id

    def topic(self):
        return "drill.cdc"

    def partition(self):
        return 0

    def offset(self):
        return self._o

    def key(self):
        return f"key-{self.doc_id}".encode()

    def value(self):
        return b"row image stays out of the metrics"

    def headers(self):
        return []

    def error(self):
        return None


@dataclass(frozen=True)
class Event:
    doc_id: int
    lsn: int


class Consumer:
    """Just enough consumer: hands over queued messages, otherwise idles like a real poll."""

    def __init__(self):
        self.queue: list[Msg] = []
        self.high = 0

    def push(self, *msgs: Msg) -> None:
        self.queue += msgs
        self.high += len(msgs)

    def assignment(self):
        return [TP("drill.cdc", 0)]

    def poll(self, timeout=None):
        if self.queue:
            return self.queue.pop(0)
        time.sleep(min(timeout or 0.2, 0.2))
        return None

    def consume(self, num_messages=1, timeout=None):
        out, self.queue = self.queue[:num_messages], self.queue[num_messages:]
        return out

    def pause(self, tps): ...
    def resume(self, tps): ...
    def commit(self, offsets, asynchronous): ...

    def get_watermark_offsets(self, tp, timeout=None, cached=False):
        return 0, self.high

    def committed(self, tps, timeout=None):
        return [TP(tp.topic, tp.partition, 0) for tp in tps]


class Store:
    """Rejects `bad` docs (a store's 4xx) and refuses everything while `down_until` is ahead."""

    def __init__(self):
        self.bad: set[int] = set()
        self.down_until = 0.0

    def process(self, events):
        if time.monotonic() < self.down_until:
            raise ConnectionError("injected outage")
        for e in events:
            if e.doc_id in self.bad:
                raise StoreError("injected rejection", statuses=(400,))
        return BatchResult(received=len(events), applied=len(events), lags_ms=[300.0] * len(events))


class Hide:
    def hide(self, entries):
        return {e.doc_id for e in entries}


def prometheus(path: str, **params):
    url = f"{PROMETHEUS}{path}?{urllib.parse.urlencode(params)}"
    return json.load(urllib.request.urlopen(url, timeout=10))["data"]


def active() -> set[str]:
    return {a["labels"]["alertname"] for a in prometheus("/api/v1/alerts")["alerts"]}


def watch(fired: dict[str, float], stop: threading.Event) -> None:
    start = time.monotonic()
    while not stop.is_set():
        try:
            for a in prometheus("/api/v1/alerts")["alerts"]:
                if a["state"] == "firing":
                    fired.setdefault(a["labels"]["alertname"], time.monotonic() - start)
        except OSError:
            pass
        stop.wait(2)


def main() -> int:
    targets = prometheus("/api/v1/targets")["activeTargets"]
    if not any(t["scrapeUrl"].endswith(f":{PORT}/metrics") for t in targets):
        print(f"Prometheus doesn't scrape port {PORT}: add the drill job (see the docstring)")
        return 2

    topic = f"obs-drill.dlt.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    admin.create_topics([NewTopic(topic, 1, 1)])[topic].result()
    backlog = DltBacklog(settings.kafka_bootstrap, topic, f"obs-drill-{uuid.uuid4().hex[:8]}")
    consumer, store = Consumer(), Store()
    indexer = Indexer(
        consumer,
        decode=lambda m: Event(m.doc_id, 1000 + m.offset()),
        processor=store,
        parker=Parker(Producer({"bootstrap.servers": settings.kafka_bootstrap}), topic, Hide()),
        make_tp=lambda t, p, o: TP(t, p, o),
        telemetry=Telemetry(backlog, every_s=5, dlt_every_s=5),
    )
    PAUSED.set_function(indexer.paused_for)
    start_http_server(PORT, addr="127.0.0.1")

    fired: dict[str, float] = {}
    cleared = False
    stop = threading.Event()
    threading.Thread(target=watch, args=(fired, stop), daemon=True).start()
    try:
        print("baseline: 25s of healthy scrapes")
        end = time.monotonic() + 25
        while time.monotonic() < end:
            indexer.step()

        print("a store rejects one event: parked, its doc hidden")
        store.bad = {1}
        consumer.push(Msg(0, 1), Msg(1, 2))
        indexer.step()
        print(f"  pending in the throwaway DLT: {backlog()}")

        print(f"the store goes down for {OUTAGE_S}s: the loop pauses and retries")
        store.down_until = time.monotonic() + OUTAGE_S
        consumer.push(Msg(2, 3))
        indexer.step()

        print("recovered: waiting for the 1-minute DeadLetterPending to fire")
        end = time.monotonic() + 100
        while time.monotonic() < end and not EXPECTED <= set(fired):
            indexer.step()

        print("replayed: the replayer group's committed offset moves past the record")
        replayer = Consumer_(
            {"bootstrap.servers": settings.kafka_bootstrap, "group.id": backlog.group}
        )
        replayer.commit(offsets=[TopicPartition(topic, 0, 1)], asynchronous=False)
        replayer.close()
        end = time.monotonic() + 40
        while time.monotonic() < end and "DeadLetterPending" in active():
            indexer.step()
        cleared = "DeadLetterPending" not in active()
    finally:
        stop.set()
        backlog.close()
        admin.delete_topics([topic])[topic].result()

    print("\nalerts that fired (seconds after the drill began):")
    for name in sorted(EXPECTED):
        at = fired.get(name)
        print(
            f"  {'PASS' if at is not None else 'FAIL'}  {name}" + (f"  at {at:.0f}s" if at else "")
        )
    others = sorted(set(fired) - EXPECTED)
    if others:
        print(f"  also firing: {', '.join(others)}")
    print(f"  {'PASS' if cleared else 'FAIL'}  DeadLetterPending cleared after the replay")
    ok = EXPECTED <= set(fired) and cleared
    print(f"RESULT: {'PASS' if ok else 'FAIL'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
