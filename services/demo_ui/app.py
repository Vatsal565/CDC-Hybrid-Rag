"""Demo console for the running query API (make ui): one local page that shows the project
working. A dev tool beside the product, not part of it.

- The page picks a HERB employee to read as. This server mints that person's dev token (the
  same secret as scripts/mint_token.py) and calls the API's /search and /answer with it, so the
  browser never holds a token or the secret, and the API is used exactly like any client.
- Live change writes a note row in the reader's tenant (source_type "demo-ui"), narrows its
  ACL, restores it or deletes it, and reports when each change shows in the API and in both
  indexes. Only rows this process wrote can be changed or inspected, and the inspection returns
  ACLs and counts, never content. Demo rows are deleted at startup and on shutdown.
- System reads health, counts, Kafka lag and traffic for the pipeline view.

Loopback only, like the API in dev mode. Open http://127.0.0.1:8090 after `make ui`.
"""

import json
import logging
import os
import random
import re
import threading
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

import httpx
from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, ConfigDict, Field

from common import canary
from common.auth import dev_secret, mint
from common.config import settings
from eval.directory import DATA_DIR, Person, load
from services.query_api.llm import PROVIDER_KEYS

log = logging.getLogger("demo_ui")

ROOT = Path(__file__).resolve().parent.parent.parent
STATIC = Path(__file__).resolve().parent / "static"
API_URL = os.getenv("DEMO_API_URL", "http://127.0.0.1:8000")
CONNECT_URL = os.getenv("CONNECT_URL", "http://localhost:8083")
CONNECTOR = "postgres-documents"
SOURCE_TYPE = "demo-ui"
REVOKED = "group:demo-ui-revoked"  # no token carries it, so a note with this ACL has no reader
PREFERRED_READER = "eid_9b023657"
READERS_PER_TENANT = 3
LOOPBACK = {"127.0.0.1", "::1"}
MARKER_WORDS = ("kestrel", "juniper", "harbor", "lantern", "meridian", "quarry", "saffron")
METRIC = re.compile(r"^(\w+)\{([^}]*)\}\s+(\S+)$")
LABEL = re.compile(r'(\w+)="([^"]*)"')


@dataclass(frozen=True)
class Reader:
    person: Person
    ask: list[str]  # questions their documents can answer
    search: list[str]  # queries that find their documents


@dataclass
class Write:
    reader: str
    marker: str  # unique word in the note's title and body, searched for to find it
    acl: list[str]  # what the row's ACL is now
    at: float  # monotonic time the last change committed
    op: str  # insert | revoke | restore | delete


# ---------------------------------------------------------------------------- readers


def examples(products: tuple[str, ...], data_dir: Path) -> tuple[list[str], list[str]]:
    """Ask: HERB content questions about the reader's products. Search: a PR title and the
    fixed paraphrase queries whose target the reader can see (with_exact_ids adds ids)."""
    ask, search = [], []
    for name in products:
        path = data_dir / "products" / f"{name}.json"
        if not path.exists():
            continue
        data = json.loads(path.read_text())
        questions = data.get("answerable_questions", [])
        ask += [
            q["question"]
            for q in questions
            if q.get("type") == "content" and len(q["question"]) <= 120
        ][:2]
        if prs := data.get("prs"):
            search.append(prs[0]["title"])
    checks = ROOT / "eval" / "search_check.json"
    if checks.exists():
        for case in json.loads(checks.read_text()).get("paraphrase", []):
            if case["target"].split("/")[0] in products:
                search.append(case["query"])
    return ask[:4], search[:5]


ID_PATTERNS = ("CUST-[0-9]{4}", "eid_[0-9a-f]{8}")  # what BM25's exact field keeps whole


def with_exact_ids(readers: dict[str, Reader], pool) -> dict[str, Reader]:
    """Put a customer id and an employee id from each reader's own documents first among the
    search examples: exact identifiers are where keyword search beats meaning."""
    out = {}
    with pool.connection() as conn:
        for sub, r in readers.items():
            p = r.person
            principals = [p.sub, *(f"group:{g}" for g in p.groups)]
            ids = []
            for pattern in ID_PATTERNS:
                row = conn.execute(
                    "SELECT (regexp_match(body, %s))[1] FROM documents WHERE tenant_id = %s "
                    "AND acl_principals && %s::text[] AND body ~ %s ORDER BY id LIMIT 1",
                    (f"({pattern})", p.tenant, principals, pattern),
                ).fetchone()
                if row and row[0] != p.sub:
                    ids.append(row[0])
            out[sub] = Reader(p, r.ask, [*ids, *r.search][:5])
    return out


def featured(people: dict[str, Person], data_dir: Path) -> dict[str, Reader]:
    """A few readers per tenant (most teams first, as scripts/mint_token.py --list)."""
    by_tenant: dict[str, list[Person]] = {}
    for p in people.values():
        by_tenant.setdefault(p.tenant, []).append(p)
    chosen = []
    for tenant in sorted(by_tenant):
        ranked = sorted(by_tenant[tenant], key=lambda p: (-len(p.groups), p.sub))
        chosen += ranked[:READERS_PER_TENANT]
    if PREFERRED_READER in people and people[PREFERRED_READER] not in chosen:
        chosen.insert(0, people[PREFERRED_READER])
    return {p.sub: Reader(p, *examples(p.groups, data_dir)) for p in chosen}


# ---------------------------------------------------------------------------- requests


class SearchIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reader: str
    query: str = Field(min_length=1, max_length=1000)
    mode: Literal["hybrid", "bm25", "vector"] = "hybrid"
    k: int = Field(8, ge=1, le=50)


class AskIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reader: str
    query: str = Field(min_length=1, max_length=1000)


class NoteIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    reader: str
    text: str = Field(min_length=1, max_length=2000)


class AclIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    action: Literal["revoke", "restore"]


# ---------------------------------------------------------------------------- system view


def parse_metrics(text: str) -> dict[str, list[dict]]:
    """The API's request and LLM counters from Prometheus text format."""
    out: dict[str, list[dict]] = {"requests": [], "llm": []}
    names = {"query_requests_total": "requests", "llm_calls_total": "llm"}
    for line in text.splitlines():
        m = METRIC.match(line)
        if m and m.group(1) in names:
            labels = dict(LABEL.findall(m.group(2)))
            out[names[m.group(1)]].append({**labels, "count": int(float(m.group(3)))})
    return out


class KafkaView:
    """Read-only offsets: events in a topic and how far a consumer group got. Never joins or
    commits for a group, so the indexer's consumer group is not disturbed."""

    def __init__(self):
        from confluent_kafka import Consumer
        from confluent_kafka.admin import AdminClient

        conf = {"bootstrap.servers": settings.kafka_bootstrap}
        self.admin = AdminClient(conf)
        self.consumer = Consumer(
            {**conf, "group.id": "demo-ui-readonly", "enable.auto.commit": False}
        )
        self.lock = threading.Lock()

    def ends(self, topic: str) -> dict[int, tuple[int, int]]:
        from confluent_kafka import TopicPartition

        with self.lock:
            meta = self.consumer.list_topics(topic, timeout=3).topics[topic]
            return {
                p: self.consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=3)
                for p in meta.partitions
            }

    def committed(self, group: str, topic: str) -> dict[int, int]:
        from confluent_kafka import ConsumerGroupTopicPartitions, KafkaException

        try:
            result = self.admin.list_consumer_group_offsets([ConsumerGroupTopicPartitions(group)])
            parts = result[group].result(timeout=3).topic_partitions
        except KafkaException:
            return {}
        return {tp.partition: tp.offset for tp in parts if tp.topic == topic and tp.offset >= 0}

    def summary(self) -> dict:
        cdc, dlt = self.ends(settings.cdc_topic), self.ends(settings.dlt_topic)
        done = self.committed(settings.indexer_group_id, settings.cdc_topic)
        replayed = self.committed(settings.dlt_replayer_group_id, settings.dlt_topic)
        return {
            "events": sum(high - low for low, high in cdc.values()),
            "indexer_lag": sum(high - done.get(p, low) for p, (low, high) in cdc.items()),
            "dlt_total": sum(high - low for low, high in dlt.values()),
            "dlt_pending": sum(
                high - max(replayed.get(p, low), low) for p, (low, high) in dlt.items()
            ),
        }


def probe(fn) -> dict:
    """One figure for the system view; a failure shows as that part being down."""
    try:
        return fn()
    except Exception as exc:  # noqa: BLE001 - any failure means "this part is unreachable"
        return {"error": type(exc).__name__}


# ---------------------------------------------------------------------------- app


def create_app(
    readers: dict[str, Reader],
    default: str,
    secret: str,
    pool=None,
    http: httpx.Client | None = None,
    kafka_view=None,
    loopback_only: bool = True,
) -> FastAPI:
    """`pool` (psycopg_pool) is needed by Live change and the row count; without it those
    answer 503. `kafka_view` is created on first use. Tests turn `loopback_only` off."""
    http = http or httpx.Client(timeout=httpx.Timeout(30, connect=3))
    writes: dict[int, Write] = {}
    lock = threading.Lock()
    kafka: dict[str, KafkaView] = {"view": kafka_view} if kafka_view else {}

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        yield
        if pool is not None and writes:
            with pool.connection() as conn:
                conn.execute(
                    "DELETE FROM documents WHERE id = ANY(%s) AND source_type = %s",
                    (list(writes), SOURCE_TYPE),
                )
            log.info("deleted %d demo note(s)", len(writes))

    app = FastAPI(title="CDC hybrid RAG demo console", lifespan=lifespan, docs_url=None)
    app.mount("/static", StaticFiles(directory=STATIC), name="static")

    if loopback_only:

        @app.middleware("http")
        async def local_callers_only(request: Request, call_next):
            if request.client is None or request.client.host not in LOOPBACK:
                return JSONResponse({"detail": "the demo console answers local callers only"}, 403)
            return await call_next(request)

    def reader_of(sub: str) -> Reader:
        if (r := readers.get(sub)) is None:
            raise HTTPException(404, "unknown reader")
        return r

    def auth(sub: str) -> dict:
        p = reader_of(sub).person
        return {
            "Authorization": f"Bearer {mint(p.sub, p.tenant, list(p.groups), secret, ttl_s=300)}"
        }

    def unreachable(what: str, exc: Exception) -> HTTPException:
        return HTTPException(502, f"{what} is not answering ({type(exc).__name__})")

    def api_search(sub: str, query: str, mode: str, k: int) -> tuple[int, dict]:
        try:
            r = http.post(
                f"{API_URL}/search",
                json={"query": query, "mode": mode, "k": k},
                headers=auth(sub),
            )
        except httpx.HTTPError as exc:
            raise unreachable(f"the query API on {API_URL} (run make api)", exc) from None
        return r.status_code, r.json()

    def need_pool():
        if pool is None:
            raise HTTPException(503, "no Postgres connection")
        return pool

    @app.get("/", include_in_schema=False)
    def index() -> FileResponse:
        return FileResponse(STATIC / "index.html")

    @app.get("/api/people")
    def people() -> dict:
        tenants: dict[str, list[dict]] = {}
        for r in readers.values():
            p = r.person
            tenants.setdefault(p.tenant, []).append(
                {"sub": p.sub, "groups": list(p.groups), "ask": r.ask, "search": r.search}
            )
        return {
            "default": default,
            "tenants": [{"tenant": t, "readers": rs} for t, rs in sorted(tenants.items())],
        }

    @app.post("/api/search")
    def search(req: SearchIn) -> JSONResponse:
        started = time.perf_counter()
        status, body = api_search(req.reader, req.query, req.mode, req.k)
        body["elapsed_ms"] = round((time.perf_counter() - started) * 1000)
        return JSONResponse(body, status_code=status)

    @app.post("/api/answer")
    def answer(req: AskIn):
        """The API's server-sent events, relayed as they arrive."""
        request = http.build_request(
            "POST",
            f"{API_URL}/answer",
            json={"query": req.query, "stream": True},
            headers=auth(req.reader),
            timeout=httpx.Timeout(120, connect=3),
        )
        try:
            resp = http.send(request, stream=True)
        except httpx.HTTPError as exc:
            raise unreachable(f"the query API on {API_URL} (run make api)", exc) from None
        if resp.status_code != 200:
            body = resp.read()
            resp.close()
            try:
                detail = json.loads(body)
            except ValueError:
                detail = {"detail": body.decode(errors="replace")[:300]}
            return JSONResponse(detail, status_code=resp.status_code)

        def relay():
            try:
                yield from resp.iter_raw()
            finally:
                resp.close()

        return StreamingResponse(
            relay(), media_type="text/event-stream", headers={"Cache-Control": "no-store"}
        )

    @app.get("/api/health")
    def health() -> JSONResponse:
        try:
            r = http.get(f"{API_URL}/healthz", timeout=3)
        except httpx.HTTPError:
            return JSONResponse({"up": False, "serving": False, "reason": "query API not running"})
        return JSONResponse({"up": True, **r.json()})

    @app.get("/api/status")
    def status() -> dict:
        def rows():
            with need_pool().connection() as conn:
                n, tenants = conn.execute(
                    "SELECT count(*), count(DISTINCT tenant_id) FROM documents WHERE tenant_id <> %s",
                    (canary.TENANT,),
                ).fetchone()
            return {"rows": n, "tenants": tenants}

        def connector():
            s = http.get(f"{CONNECT_URL}/connectors/{CONNECTOR}/status", timeout=3).json()
            return {"state": s["connector"]["state"], "tasks": [t["state"] for t in s["tasks"]]}

        def chunks():
            url = f"{settings.opensearch_url}/{settings.chunks_index}/_count"
            return {"chunks": http.get(url, timeout=3).json()["count"]}

        def vectors():
            url = f"{settings.qdrant_url}/collections/{settings.qdrant_collection}"
            result = http.get(url, timeout=3).json()["result"]
            return {
                "points": result["points_count"],
                "dims": result["config"]["params"]["vectors"]["size"],
            }

        def offsets():
            if "view" not in kafka:
                kafka["view"] = KafkaView()
            return kafka["view"].summary()

        def traffic():
            r = http.get(f"{API_URL}/metrics", timeout=3, follow_redirects=True)
            return parse_metrics(r.text)

        llm = []
        for model in settings.llm_models:
            var = PROVIDER_KEYS.get(model.split("/", 1)[0])
            llm.append(
                {
                    "model": model,
                    "key": var,
                    "key_set": bool(var and os.environ.get(var, "").strip()),
                }
            )
        return {
            "api": json.loads(health().body),
            "postgres": probe(rows),
            "connector": probe(connector),
            "kafka": probe(offsets),
            "opensearch": probe(chunks),
            "qdrant": probe(vectors),
            "traffic": probe(traffic),
            "models": {
                "embedding": settings.embedding_model,
                "reranker": settings.reranker_model if settings.rerank_enabled else None,
                "llm": llm,
            },
        }

    # ------------------------------------------------------------------------ live change

    def written(doc_id: int) -> Write:
        if (w := writes.get(doc_id)) is None:
            raise HTTPException(404, "not a note written by this console")
        return w

    @app.post("/api/live/note")
    def note(req: NoteIn) -> dict:
        person = reader_of(req.reader).person
        marker = f"{random.choice(MARKER_WORDS)}-{random.randint(1000, 9999)}"
        acl = [f"group:{person.groups[0]}"]
        with need_pool().connection() as conn:
            doc_id = conn.execute(
                "INSERT INTO documents (tenant_id, title, body, acl_principals, source_type, "
                "source_id) VALUES (%s, %s, %s, %s, %s, %s) RETURNING id",
                (
                    person.tenant,
                    f"Live note {marker}",
                    f"{marker}: {req.text}",
                    acl,
                    SOURCE_TYPE,
                    marker,
                ),
            ).fetchone()[0]
        with lock:
            writes[doc_id] = Write(req.reader, marker, acl, time.monotonic(), "insert")
        log.info("demo note doc %d written", doc_id)
        return {"doc_id": doc_id, "marker": marker, "tenant": person.tenant, "acl": acl}

    @app.post("/api/live/{doc_id}/acl")
    def change_acl(doc_id: int, req: AclIn) -> dict:
        w = written(doc_id)
        group = readers[w.reader].person.groups[0]
        acl = [REVOKED] if req.action == "revoke" else [f"group:{group}"]
        with need_pool().connection() as conn:
            found = conn.execute(
                "UPDATE documents SET acl_principals = %s WHERE id = %s AND source_type = %s "
                "RETURNING id",
                (acl, doc_id, SOURCE_TYPE),
            ).fetchone()
        if found is None:
            raise HTTPException(404, "the note is gone")
        with lock:
            w.acl, w.at, w.op = acl, time.monotonic(), req.action
        return {"doc_id": doc_id, "acl": acl}

    @app.delete("/api/live/{doc_id}")
    def delete(doc_id: int) -> dict:
        w = written(doc_id)
        with need_pool().connection() as conn:
            conn.execute(
                "DELETE FROM documents WHERE id = %s AND source_type = %s", (doc_id, SOURCE_TYPE)
            )
        with lock:
            w.at, w.op = time.monotonic(), "delete"
        return {"doc_id": doc_id}

    @app.get("/api/live/{doc_id}/state")
    def state(doc_id: int) -> dict:
        """Where the note's last change has reached: Postgres, the API (as its writer), and each
        index. ACLs and counts only."""
        w = written(doc_id)
        since_ms = round((time.monotonic() - w.at) * 1000)
        with need_pool().connection() as conn:
            row = conn.execute(
                "SELECT acl_principals FROM documents WHERE id = %s", (doc_id,)
            ).fetchone()
        code, body = api_search(w.reader, w.marker, "hybrid", 10)
        visible = any(r["doc_id"] == doc_id for r in body.get("results", []))
        try:
            hits = http.post(
                f"{settings.opensearch_url}/{settings.chunks_index}/_search",
                json={"size": 20, "query": {"term": {"doc_id": doc_id}}, "_source": ["acl"]},
                timeout=3,
            ).json()["hits"]["hits"]
            points = http.post(
                f"{settings.qdrant_url}/collections/{settings.qdrant_collection}/points/scroll",
                json={
                    "filter": {"must": [{"key": "doc_id", "match": {"value": doc_id}}]},
                    "limit": 20,
                    "with_payload": ["acl"],
                    "with_vector": False,
                },
                timeout=3,
            ).json()["result"]["points"]
        except httpx.HTTPError as exc:
            raise unreachable("a search store", exc) from None
        return {
            "since_ms": since_ms,
            "op": w.op,
            "expected_acl": w.acl,
            "postgres": {"exists": row is not None, "acl": row[0] if row else None},
            "api": {"status": code, "visible": visible},
            "opensearch": {
                "count": len(hits),
                "acl": hits[0]["_source"]["acl"] if hits else None,
            },
            "qdrant": {
                "count": len(points),
                "acl": points[0]["payload"]["acl"] if points else None,
            },
        }

    return app


def build() -> FastAPI:
    """The real console: HERB readers, the dev secret, a small Postgres pool. Deletes demo rows
    left by an earlier run."""
    from psycopg_pool import ConnectionPool

    people = load()
    readers = featured(people, DATA_DIR)
    default = PREFERRED_READER if PREFERRED_READER in readers else next(iter(readers))
    pool = ConnectionPool(
        settings.postgres_dsn, min_size=1, max_size=4, kwargs={"autocommit": True}, open=True
    )
    with pool.connection() as conn:
        left = conn.execute(
            "DELETE FROM documents WHERE source_type = %s RETURNING id", (SOURCE_TYPE,)
        ).fetchall()
    if left:
        log.info("deleted %d demo note(s) left by an earlier run", len(left))
    readers = with_exact_ids(readers, pool)
    log.warning("demo console: minting dev tokens for %d HERB readers", len(readers))
    return create_app(readers, default, dev_secret(), pool)
