"""The query API (make api): POST /search, POST /answer, GET /healthz, GET /metrics.

Identity comes only from `Authorization: Bearer <JWT>` (common/auth.py). The request body has
no tenant or principal fields and rejects unknown ones, and no header or query parameter is
read for identity, so a caller can't name another tenant. The query text travels in the body,
not the URL, so access logs never contain it; application logs carry doc ids only.

Dev tokens are signed with a shared secret, so in dev mode the API also answers only callers
on this machine (`loopback_only`), however it is launched.

`create_app` takes its dependencies so tests can run it with fakes; `build` wires the real
stores (`uvicorn --factory services.query_api.app:build`, or `python -m services.query_api`).
"""

import json
import logging
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import asdict, dataclass
from functools import partial
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import JSONResponse, StreamingResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from prometheus_client import REGISTRY, Counter, Histogram, make_asgi_app
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, model_validator

from common import auth
from common.auth import AuthError, Caller
from common.config import settings
from services.query_api.answer import Answer, AnswerService, citation
from services.query_api.health import GateCollector
from services.query_api.llm import LLMRateLimited, LLMUnavailable, build_llm, configured_callbacks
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


class AnswerRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")  # no tenant, acl, mode or k from the caller

    query: str = Field(min_length=1, max_length=1000)
    stream: bool = False  # true: text/event-stream (context, token..., done)
    since: AwareDatetime | None = None
    until: AwareDatetime | None = None

    @model_validator(mode="after")
    def window_in_order(self):
        if self.since and self.until and self.since >= self.until:
            raise ValueError("since must be before until")
        if not self.query.strip():
            raise ValueError("query is blank")
        return self


class CitationOut(BaseModel):
    n: int  # the [n] marker in the answer text
    chunk_id: str
    doc_id: int
    title: str
    snippet: str
    source_type: str | None
    source_id: str | None
    updated_at: str


class AnswerResponse(BaseModel):
    status: Literal["answered", "not_found"]
    answer: str | None
    citations: list[CitationOut]
    model: str | None  # the model that answered (None: none was called)


@dataclass
class Deps:
    search: SearchService
    status: Callable[[], dict]  # the health gate's status
    verify: Callable[[str], Caller]  # token -> caller, raises AuthError
    answer: AnswerService | None = None  # None: /answer answers 503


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

    def answer_service() -> AnswerService:
        if deps.answer is None:
            raise HTTPException(503, "answers are not configured")
        return deps.answer

    def answer_out(a: Answer) -> dict:
        return {
            "status": a.status,
            "answer": a.answer,
            "citations": [asdict(c) for c in a.citations],
            "model": a.model,
        }

    def sse(event: str, data: dict) -> str:
        return f"event: {event}\ndata: {json.dumps(data)}\n\n"

    @app.post("/answer", response_model=AnswerResponse)
    def answer(req: AnswerRequest, who: Annotated[Caller, Depends(caller)]):
        """A cited answer from passages the caller may see (the same filtered, Postgres-checked
        candidates as /search). `stream: true` sends server-sent events: `context` (the
        numbered passages), `token` (text), then `done` (the checked answer and citations,
        which replace the streamed text)."""
        svc, started, status = answer_service(), time.perf_counter(), "200"
        try:
            context = svc.prepare(who, req.query, req.since, req.until)
            if not req.stream:
                return answer_out(svc.answer(req.query, context))
            stream = svc.start_stream(req.query, context)
        except StoreUnavailable as exc:
            status = "503"
            log.warning("answer refused: %s", exc)
            raise HTTPException(503, f"search unavailable: {exc}") from None
        except LLMRateLimited as exc:
            status = "429"
            raise HTTPException(429, str(exc), headers={"Retry-After": "30"}) from None
        except LLMUnavailable as exc:
            status = "503"
            raise HTTPException(503, str(exc)) from None
        except Exception:
            status = "500"
            raise
        finally:
            if not req.stream or status != "200":
                REQUESTS.labels("answer", "hybrid", status).inc()
                LATENCY.labels("answer", "hybrid").observe(time.perf_counter() - started)

        def events() -> Iterator[str]:
            outcome = "200"
            try:
                shown = [asdict(citation(n, c)) for n, c in enumerate(context, start=1)]
                model = stream.model if stream else None
                yield sse("context", {"citations": shown, "model": model})
                if stream is None:
                    yield sse("done", answer_out(svc.finish("", context, None)))
                    return
                text, guard = [], svc.guard(context)
                for piece in stream.deltas:
                    text.append(piece)
                    if safe := guard.feed(piece):  # links are removed before they leave
                        yield sse("token", {"text": safe})
                if tail := guard.flush():
                    yield sse("token", {"text": tail})
                yield sse("done", answer_out(svc.finish("".join(text), context, model)))
            except LLMUnavailable as exc:
                outcome = "502"
                yield sse("error", {"detail": str(exc)})
            except Exception as exc:  # noqa: BLE001 - the stream has started: end it cleanly
                outcome = "500"
                log.error("answer stream failed: %s", type(exc).__name__)
                yield sse("error", {"detail": "the answer could not be completed"})
            finally:
                if close := getattr(stream and stream.deltas, "close", None):
                    close()
                REQUESTS.labels("answer", "hybrid", outcome).inc()
                LATENCY.labels("answer", "hybrid").observe(time.perf_counter() - started)

        return StreamingResponse(
            events(), media_type="text/event-stream", headers={"Cache-Control": "no-store"}
        )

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
    from services.query_api.rerank import Reranker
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
        QueryEmbedder(embedder.embed_queries),
        settings.retrieve_top_n,
        settings.rrf_k,
        settings.bm25_min_ratio,
    )
    gate = Gate({"opensearch": keyword, "qdrant": vector}, recheck.now, settings.revocation_sla_s)
    REGISTRY.register(GateCollector(gate))
    verify = partial(
        auth.verify,
        secret=secret,
        audience=settings.auth_audience,
        issuer=settings.auth_issuer,
        max_ttl_s=settings.auth_max_ttl_s,
    )
    search = SearchService(retriever, recheck, gate)
    if os.getenv("LLM_MODEL"):
        log.warning(
            "LLM_MODEL is no longer used: set LLM_MODELS (an ordered, comma-separated list)"
        )
    if callbacks := configured_callbacks():
        raise SystemExit(f"refusing to start: LiteLLM callbacks would receive prompts: {callbacks}")
    llm = build_llm(
        list(settings.llm_models),
        settings.llm_timeout_s,
        settings.llm_max_tokens,
        settings.llm_cooldown_s,
    )
    log.warning("llm fallback chain: %s", llm.status())
    if not llm.models:
        log.warning("/answer will answer 503 until a key is set: %s", llm.skipped)
    answers = AnswerService(
        search,
        Reranker() if settings.rerank_enabled else None,
        llm,
        settings.rerank_pool,
        settings.answer_context_k,
    )
    log.warning("dev auth: accepting HS256 tokens from scripts/mint_token.py")
    deps = Deps(search, gate.status, verify, answers)
    return create_app(deps, loopback_only=True)
