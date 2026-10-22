"""Compare LLMs on real grounded questions: how the default LLM_MODELS order was chosen.

Builds each prompt exactly as /answer does (real retrieval, rerank and `build_messages`, as a
member of the product's team) and sends the identical prompt to every model, so the only
difference is the model. For each answer it records whether the model cited valid passages,
refused (NOT_FOUND) or failed, and how long it took. HERB questions come from the answerable
"content" ones (ground truth printed to read the answers against) plus one unanswerable one.

Needs the stack, `make indexer`, `make canary` (the health gate) and the keys of the providers
you probe: `set -a; source .env; set +a`. Loads the embedder and reranker in this process, so
stop `make api` first on a machine short of memory. Spends free-tier quota (models x questions).

Usage: python -m eval.model_probe [-n 4] [--models groq/openai/gpt-oss-120b gemini/...]
Default models: LLM_MODELS plus the other candidates tried so far.
Small sample, no human grading: it shows which models are usable and how they differ, not a
ranking. Quality evaluation is Phase 6.
"""

import argparse
import json
import time
from collections import defaultdict
from pathlib import Path

from opensearchpy import OpenSearch
from qdrant_client import QdrantClient

from common.auth import Caller
from common.config import settings
from eval.directory import load
from services.indexer.embedder import Embedder
from services.query_api.answer import NOT_FOUND, build_messages, check_citations
from services.query_api.health import Gate
from services.query_api.llm import LLM, LLMUnavailable
from services.query_api.recheck import PostgresRecheck, make_pool
from services.query_api.rerank import Reranker
from services.query_api.retrieval import QueryEmbedder, Retriever
from services.query_api.search import SearchService
from services.query_api.stores import KeywordIndex, VectorIndex

PRODUCTS = Path(__file__).resolve().parent.parent / "data" / "herb" / "products"
CANDIDATES = [  # beyond LLM_MODELS: models worth knowing about (some need paid quota)
    "gemini/gemini-3.7-flash",
    "gemini/gemini-pro-latest",
    "groq/openai/gpt-oss-20b",
]


def build_search():
    kw = KeywordIndex(OpenSearch(settings.opensearch_url, timeout=10), settings.chunks_index)
    vec = VectorIndex(QdrantClient(url=settings.qdrant_url, timeout=10), settings.qdrant_collection)
    recheck = PostgresRecheck(make_pool(settings.postgres_dsn))
    gate = Gate({"opensearch": kw, "qdrant": vec}, recheck.now, settings.revocation_sla_s)
    retriever = Retriever(
        kw,
        vec,
        QueryEmbedder(Embedder().embed_queries),
        settings.retrieve_top_n,
        settings.rrf_k,
        settings.bm25_min_ratio,
    )
    return SearchService(retriever, recheck, gate)


def cases(n: int, people):
    out = []
    for f in sorted(PRODUCTS.glob("*.json"))[:n]:
        d = json.loads(f.read_text())
        q = next(q for q in d["answerable_questions"] if q["type"] == "content")
        who = people[d["team"][0]]
        out.append((q["question"], q["ground_truth"], Caller(who.sub, who.tenant, who.groups)))
    d = json.loads(min(PRODUCTS.glob("*.json")).read_text())
    who = people[d["team"][0]]
    out.append(
        (
            d["unanswerable_questions"][0],
            "(unanswerable: NOT_FOUND expected)",
            Caller(who.sub, who.tenant, who.groups),
        )
    )
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("-n", type=int, default=4, help="answerable questions")
    ap.add_argument(
        "--models", nargs="*", help="LiteLLM model strings (default: LLM_MODELS + candidates)"
    )
    ap.add_argument(
        "--pause", type=float, default=2.0, help="seconds between calls (free-tier rate limits)"
    )
    args = ap.parse_args()
    models = args.models or list(dict.fromkeys([*settings.llm_models, *CANDIDATES]))

    search, rerank = build_search(), Reranker()
    people = load()
    tally = defaultdict(lambda: defaultdict(int))
    seconds = defaultdict(list)
    for qi, (question, truth, caller) in enumerate(cases(args.n, people), start=1):
        context = rerank(
            question, search.candidates(caller, question, "hybrid")[: settings.rerank_pool]
        )
        context = context[: settings.answer_context_k]
        messages = build_messages(question, context)
        print(f"\nQ{qi}: {question[:100]}\n    truth: {truth[:110]!r}")
        for name in models:
            t0 = time.perf_counter()
            try:
                raw = (
                    LLM(name, timeout_s=45, max_tokens=settings.llm_max_tokens)
                    .complete(messages)
                    .text
                )
            except LLMUnavailable as exc:
                outcome, shown = "failed", str(exc)[:80]
            else:
                clean, used = check_citations(raw, len(context))
                refused = raw.strip().rstrip(".").upper() == NOT_FOUND
                outcome = "refused" if refused else "cited" if used else "uncited"
                shown = f"cites={used} {clean.strip()[:110]!r}"
            dt = time.perf_counter() - t0
            tally[name][outcome] += 1
            if outcome in ("cited", "refused"):
                seconds[name].append(dt)
            print(f"  {name:36s} {dt:4.1f}s {outcome:8s} {shown}")
            time.sleep(args.pause)

    print("\nsummary (cited = answered with a valid citation; failed = rate limit/outage/404)")
    for name in models:
        t = tally[name]
        avg = sum(seconds[name]) / len(seconds[name]) if seconds[name] else 0.0
        print(
            f"  {name:36s} cited {t['cited']}  refused {t['refused']}  uncited {t['uncited']}  "
            f"failed {t['failed']}  avg {avg:.1f}s"
        )


if __name__ == "__main__":
    main()
