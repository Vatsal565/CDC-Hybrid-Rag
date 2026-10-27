"""Phase 6 freshness benchmark: how long after a commit a new row can be found by search.

Writes N rows at a steady rate, each in its own transaction (tenant `eval-fresh`, source_type
`freshness-test`, deleted at the end), and polls both stores with filtered searches until
every row shows up in both: an OpenSearch search (which sees a chunk only after an index
refresh: the indexer forces one before its delete-older step, so no 1s refresh interval is
waited for) and a Qdrant scroll. commit -> searchable runs from the INSERT's commit returning
to the first poll response holding the row in both stores, timed on one clock (this host's),
so there's no skew between Postgres, Kafka and here. It includes up to one poll interval
(50 ms) and the poll's own round trip, so it errs high, never low; the two stores are written
milliseconds apart, so per store the numbers are usually identical at this resolution. The
indexer's histogram (`indexer_freshness_seconds`, Phase 5) stops at "written to both stores";
this measures what a reader sees.

Then the rows' own caller asks the API for them (bm25 and vector), and the rows are deleted and
waited for until gone from both stores.

Target (plan Phase 6): p95 < 5s. Needs the stack, `make indexer`, `make canary` and `make api`.
Usage: python -m eval.freshness [--rows 200] [--rate 10] [--timeout 60] [--json PATH]
"""

import argparse
import json
import math
import random
import sys
import threading
import time
import uuid
from pathlib import Path

TENANT, GROUP, SOURCE = "eval-fresh", "Fresh", "freshness-test"
SUB = "eval-fresh-user"
TARGET_P95_S = 5.0
POLL_S = 0.05
WORDS = [
    "renewal",
    "pricing",
    "support",
    "onboarding",
    "latency",
    "invoice",
    "roadmap",
    "migration",
    "audit",
    "dashboard",
    "rollout",
    "incident",
    "review",
    "contract",
    "quota",
    "training",
    "feedback",
    "release",
    "escalation",
    "forecast",
]


def percentile(xs: list[float], p: float) -> float:
    """Nearest-rank percentile: the smallest value with at least p% of the data at or below it."""
    if not xs:
        return math.nan
    ordered = sorted(xs)
    return ordered[max(0, math.ceil(p / 100 * len(ordered)) - 1)]


def stats(xs: list[float]) -> dict:
    return {
        "n": len(xs),
        "p50": percentile(xs, 50),
        "p95": percentile(xs, 95),
        "p99": percentile(xs, 99),
        "max": max(xs) if xs else math.nan,
    }


def body(tag: str, i: int, rng: random.Random) -> str:
    """About 80 words: one chunk, embedded like any short document."""
    return f"{tag} freshness probe {i}. " + " ".join(rng.choice(WORDS) for _ in range(80))


class Poller(threading.Thread):
    """Searches both stores for the rows not seen yet and records when each first shows up."""

    def __init__(self, os_client, qdrant, index: str, collection: str):
        super().__init__(daemon=True)
        self.os, self.qdrant, self.index, self.collection = os_client, qdrant, index, collection
        self.lock, self.done = threading.Lock(), threading.Event()
        self.pending = {"opensearch": set(), "qdrant": set()}
        self.seen: dict[str, dict[int, float]] = {"opensearch": {}, "qdrant": {}}
        self.errors = 0

    def add(self, doc_id: int) -> None:
        with self.lock:
            for store in self.pending.values():
                store.add(doc_id)

    def outstanding(self) -> int:
        with self.lock:
            return len(self.pending["opensearch"] | self.pending["qdrant"])

    def run(self) -> None:
        while not self.done.is_set():
            for store, find in (("opensearch", self.in_opensearch), ("qdrant", self.in_qdrant)):
                with self.lock:
                    ids = sorted(self.pending[store])
                if not ids:
                    continue
                try:
                    found = find(ids)
                except Exception:  # noqa: BLE001 - a failed poll is retried on the next round
                    self.errors += 1
                    continue
                at = time.monotonic()
                with self.lock:
                    for doc_id in found:
                        self.pending[store].discard(doc_id)
                        self.seen[store].setdefault(doc_id, at)
            self.done.wait(POLL_S)

    def in_opensearch(self, ids: list[int]) -> set[int]:
        hits = self.os.search(
            index=self.index,
            body={"query": {"terms": {"doc_id": ids}}, "_source": ["doc_id"], "size": len(ids)},
        )["hits"]["hits"]
        return {h["_source"]["doc_id"] for h in hits}

    def in_qdrant(self, ids: list[int]) -> set[int]:
        from qdrant_client import models

        points, _ = self.qdrant.scroll(
            self.collection,
            scroll_filter=models.Filter(
                must=[models.FieldCondition(key="doc_id", match=models.MatchAny(any=ids))]
            ),
            limit=len(ids),
            with_payload=["doc_id"],
            with_vectors=False,
        )
        return {p.payload["doc_id"] for p in points}


def count_in_stores(os_client, qdrant, ids: list[int]) -> int:
    from qdrant_client import models

    from common.config import settings

    os_client.indices.refresh(index=settings.chunks_index)
    in_os = os_client.count(
        index=settings.chunks_index, body={"query": {"terms": {"doc_id": ids}}}
    )["count"]
    match = models.Filter(
        must=[models.FieldCondition(key="doc_id", match=models.MatchAny(any=ids))]
    )
    return in_os + qdrant.count(settings.qdrant_collection, count_filter=match).count


def main() -> int:
    import httpx
    import psycopg
    from opensearchpy import OpenSearch
    from qdrant_client import QdrantClient

    from common.auth import dev_secret, mint
    from common.config import settings

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("--rows", type=int, default=200)
    ap.add_argument("--rate", type=float, default=10.0, help="rows per second")
    ap.add_argument("--timeout", type=float, default=60, help="seconds to wait after the last")
    ap.add_argument("--target-p95", type=float, default=TARGET_P95_S)
    ap.add_argument("--seed", type=int, default=7)
    ap.add_argument("--json", metavar="PATH", help="write the numbers as JSON")
    args = ap.parse_args()

    api = httpx.Client(base_url=args.api, timeout=30)
    try:
        serving = api.get("/healthz").json()["serving"]
    except (httpx.HTTPError, ValueError, KeyError):
        serving = False
    if not serving:
        print("the API isn't serving: run make indexer, make canary and make api first")
        return 1

    os_client = OpenSearch(settings.opensearch_url, timeout=10)
    qdrant = QdrantClient(url=settings.qdrant_url, timeout=10)
    poller = Poller(os_client, qdrant, settings.chunks_index, settings.qdrant_collection)
    rng, tag = random.Random(args.seed), f"zqfresh{uuid.uuid4().hex[:8]}"
    committed: dict[int, float] = {}
    insert = (
        "INSERT INTO documents (tenant_id, title, body, acl_principals, source_type, source_id) "
        "VALUES (%s, %s, %s, %s, %s, %s) RETURNING id"
    )
    print(f"freshness: {args.rows} rows at {args.rate:g}/s, tenant {TENANT}, tag {tag}", flush=True)
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
        conn.execute("DELETE FROM documents WHERE source_type = %s", (SOURCE,))  # an old run's
        try:
            poller.start()
            start = time.monotonic()
            for i in range(args.rows):
                if (wait := start + i / args.rate - time.monotonic()) > 0:
                    time.sleep(wait)
                values = (TENANT, f"freshness probe {tag} {i}", body(tag, i, rng))
                values += ([f"group:{GROUP}"], SOURCE, f"{tag}/{i}")
                doc_id = conn.execute(insert, values).fetchone()[0]
                committed[doc_id] = time.monotonic()
                poller.add(doc_id)
            span = max(committed.values()) - min(committed.values())
            deadline = time.monotonic() + args.timeout
            while poller.outstanding() and time.monotonic() < deadline:
                time.sleep(0.1)
            poller.done.set()
            poller.join()

            token = mint(SUB, TENANT, [GROUP], dev_secret(), ttl_s=600)
            headers, ours = {"Authorization": f"Bearer {token}"}, set(committed)
            via_api = {}
            for mode in ("bm25", "vector"):
                resp = api.post(
                    "/search", json={"query": tag, "mode": mode, "k": 50}, headers=headers
                )
                docs = {r["doc_id"] for r in resp.json()["results"]} if resp.is_success else set()
                via_api[mode] = resp.is_success and len(docs) == min(50, len(ours)) and docs <= ours
        finally:
            poller.done.set()
            conn.execute("DELETE FROM documents WHERE source_type = %s", (SOURCE,))
            deleted_at = time.monotonic()
        ids = sorted(committed)
        gone_s = None
        while ids and time.monotonic() - deleted_at < args.timeout:
            if count_in_stores(os_client, qdrant, ids) == 0:
                gone_s = time.monotonic() - deleted_at
                break
            time.sleep(0.2)

    seen = poller.seen
    both = [
        max(seen["opensearch"][d], seen["qdrant"][d]) - t
        for d, t in committed.items()
        if d in seen["opensearch"] and d in seen["qdrant"]
    ]
    per_store = {
        store: stats([seen[store][d] - t for d, t in committed.items() if d in seen[store]])
        for store in seen
    }
    result = {
        "rows": len(committed),
        "rate": args.rate,
        "achieved_rate": (len(committed) - 1) / span if span > 0 else None,
        "searchable": stats(both),
        "opensearch": per_store["opensearch"],
        "qdrant": per_store["qdrant"],
        "missing": len(committed) - len(both),
        "poll_errors": poller.errors,
        "api": via_api,
        "delete_gone_s": gone_s,
        "target_p95_s": args.target_p95,
    }
    s = result["searchable"]
    result["ok"] = bool(
        both
        and not result["missing"]
        and s["p95"] < args.target_p95
        and all(via_api.values())
        and gone_s is not None
    )

    def line(label: str, st: dict) -> str:
        return (
            f"  {label:<38}p50 {st['p50']:.2f}s  p95 {st['p95']:.2f}s  "
            f"p99 {st['p99']:.2f}s  max {st['max']:.2f}s"
        )

    if result["achieved_rate"]:
        print(f"  achieved rate {result['achieved_rate']:.1f} rows/s")
    if both:
        print(line("commit -> searchable in both stores", s))
        print(line("  OpenSearch alone", per_store["opensearch"]))
        print(line("  Qdrant alone", per_store["qdrant"]))
    print(f"  not searchable within {args.timeout:g}s of the last write: {result['missing']}")
    if poller.errors:
        print(f"  failed polls (retried): {poller.errors}")
    print(
        "  API finds them as their caller: "
        + ", ".join(f"{m} {'yes' if ok else 'NO'}" for m, ok in via_api.items())
    )
    gone = f"{gone_s:.2f}s after the commit" if gone_s is not None else "NOT within the timeout"
    print(f"  delete of all {len(committed)} rows: gone from both stores {gone}")
    verdict = "PASS" if result["ok"] else "FAIL"
    p95 = f"{s['p95']:.2f}s" if both else "n/a"
    print(f"RESULT: {verdict} (p95 {p95}, target < {args.target_p95:g}s)")
    if args.json:
        Path(args.json).write_text(json.dumps(result, indent=1))
    return 0 if result["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
