"""The query API (make api): POST /search, GET /healthz, GET /metrics.

Identity comes only from `Authorization: Bearer <JWT>` (common/auth.py). The request body has
no tenant or principal fields and rejects unknown ones, and no header or query parameter is
read for identity, so a caller can't name another tenant. The query text travels in the body,
not the URL, so access logs never contain it; application logs carry doc ids only.

Dev tokens are signed with a shared secret, so in dev mode the API also answers only callers
on this machine (`loopback_only`), however it is launched.

`create_app` takes its dependencies so tests can run it with fakes; `build` wires the real
stores (`uvicorn --factory services.query_api.app:build`, or `python -m services.query_api`).
"""

import logging
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass
from functools import partial
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import Counter, Histogram, make_asgi_app
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from common import auth
from common.auth import AuthError, Caller
from common.config import settings
from services.query_api.retrieval import StoreUnavailable
from services.query_api.search import SearchService

log = logging.getLogger("query_api")

REQUESTS = Counter("query_requests_total", "Query API requests", ["endpoint", "mode", "status"])
LATENCY = Histogram("query_latency_seconds", "Query API request latency", ["endpoint", "mode"])
CHALLENGE = {"WWW-Authenticate": "Bearer"}
LOOPBACK = {"127.0.0.1", "::1"}


class SearchRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")  # a "tenant" or "acl" field is a 422

    query: str = Field(min_length=1, max_length=1000)
    mode: Literal["hybrid", "bm25", "vector"] = "hybrid"
    k: int = Field(10, ge=1, le=50)
    since: AwareDatetime | None = None  # updated_at window [since, until)
    until: AwareDatetime | None = None

    @model_validator(mode="after")
    def window_in_order(self):
        if self.since and self.until and self.since >= self.until:
            raise ValueError("since must be before until")
        if not self.query.strip():
            raise ValueError("query is blank")
        return self


class SearchResult(BaseModel):
    rank: int
    chunk_id: str
    doc_id: int
    title: str
    snippet: str
    source_type: str | None
    source_id: str | None
    updated_at: str
    bm25_rank: int | None
    vector_rank: int | None


class SearchResponse(BaseModel):
    mode: str
    results: list[SearchResult]


@dataclass
class Deps:
    search: SearchService
    status: Callable[[], dict]  # the health gate's status
    verify: Callable[[str], Caller]  # token -> caller, raises AuthError


def create_app(deps: Deps, loopback_only: bool = False) -> FastAPI:
    app = FastAPI(title="CDC hybrid RAG query API", version="0.3.0")
    app.mount("/metrics", make_asgi_app())
    bearer = HTTPBearer(auto_error=False)

    if loopback_only:

        @app.middleware("http")
        async def local_callers_only(request: Request, call_next):
            if request.client is None or request.client.host not in LOOPBACK:
                return JSONResponse({"detail": "dev mode answers local callers only"}, 403)
            return await call_next(request)

    def caller(
        creds: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)],
    ) -> Caller:
        if creds is None:
            raise HTTPException(401, "missing bearer token", headers=CHALLENGE)
        try:
            return deps.verify(creds.credentials)
        except AuthError as exc:
            log.info("refused a token: %s", exc)
            raise HTTPException(401, "invalid token", headers=CHALLENGE) from None

    @app.post("/search", response_model=SearchResponse)
    def search(req: SearchRequest, who: Annotated[Caller, Depends(caller)]) -> SearchResponse:
        started, status = time.perf_counter(), "200"
        try:
            results = deps.search.search(
                who, req.query, req.mode, req.k, since=req.since, until=req.until
            )
            return SearchResponse(
                mode=req.mode, results=[SearchResult(**asdict(r)) for r in results]
            )
        except StoreUnavailable as exc:
            status = "503"
            log.warning("search refused: %s", exc)
            raise HTTPException(503, f"search unavailable: {exc}") from None
        except Exception:
            status = "500"
            raise
        finally:
            REQUESTS.labels("search", req.mode, status).inc()
            LATENCY.labels("search", req.mode).observe(time.perf_counter() - started)

    @app.get("/healthz")
    def healthz() -> JSONResponse:
        state = deps.status()
        return JSONResponse(state, status_code=200 if state["serving"] else 503)

    return app


def build() -> FastAPI:
    """The real app: refuses to start without dev auth, keyword fields or matching vectors."""
    if not settings.auth_dev_mode:
        raise SystemExit(
            "refusing to start: the only token verifier is the HS256 dev one; "
            "set AUTH_DEV_MODE=1 for local use (make api does)"
        )
    secret = auth.dev_secret()
    if len(secret) < 32:
        raise SystemExit("refusing to start: AUTH_SECRET must be at least 32 characters")
    if not settings.auth_audience.strip() or not settings.auth_issuer.strip():
        raise SystemExit("refusing to start: AUTH_AUDIENCE and AUTH_ISSUER must be set")

    from opensearchpy import OpenSearch
    from qdrant_client import QdrantClient

    from services.indexer.embedder import Embedder
    from services.query_api.health import Gate
    from services.query_api.recheck import PostgresRecheck, make_pool
    from services.query_api.retrieval import QueryEmbedder, Retriever
    from services.query_api.stores import KeywordIndex, VectorIndex

    qdrant = QdrantClient(url=settings.qdrant_url, timeout=10)
    keyword = KeywordIndex(OpenSearch(settings.opensearch_url, timeout=10), settings.chunks_index)
    vector = VectorIndex(qdrant, settings.qdrant_collection)
    try:
        for store in (keyword, vector):
            store.check_fields()
    except StoreUnavailable as exc:
        raise SystemExit(f"refusing to start: {exc}") from None
    embedder = Embedder()
    dims = qdrant.get_collection(settings.qdrant_collection).config.params.vectors.size
    if dims != embedder.dims:
        raise SystemExit(
            f"refusing to start: {settings.embedding_model} makes {embedder.dims}-dim vectors "
            f"but Qdrant holds {dims}-dim ones"
        )
    recheck = PostgresRecheck(make_pool(settings.postgres_dsn))
    retriever = Retriever(
        keyword,
        vector,
        QueryEmbedder(embedder.embed, settings.query_instruction),
        settings.retrieve_top_n,
        settings.rrf_k,
        settings.bm25_min_ratio,
    )
    gate = Gate({"opensearch": keyword, "qdrant": vector}, recheck.now, settings.revocation_sla_s)
    verify = partial(
        auth.verify,
        secret=secret,
        audience=settings.auth_audience,
        issuer=settings.auth_issuer,
        max_ttl_s=settings.auth_max_ttl_s,
    )
    log.warning("dev auth: accepting HS256 tokens from scripts/mint_token.py")
    deps = Deps(SearchService(retriever, recheck, gate), gate.status, verify)
    return create_app(deps, loopback_only=True)
