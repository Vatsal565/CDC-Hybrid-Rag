"""Embedding-model bake-off on this project's data (implementation_plan.md open question #2).

Each model embeds every indexed chunk (the same title + chunk text the indexer embeds, read
from the OpenSearch `chunks` index), and queries are searched exactly (cosine, numpy) under
the visibility the API applies: the caller's tenant and ACL. Per model it reports:
  paraphrase  eval/search_check.json paraphrases: found in the top 10 (vector, hybrid)
  exact id    eval/search_check.json ids: found in the top 10 (vector, hybrid)
  herb        HERB content and PR questions asked by a member of the product's team,
              relevant = the cited artifacts: hit@10, MRR@10, P@10 (vector, hybrid)
  cost        dimensions, corpus throughput on this machine, single-query latency
Hybrid fuses the live BM25 top 50 (same filter, same score cut) with the model's top 50 by
RRF, as the API does. Vector search here is exact; Qdrant's HNSW may differ slightly.

Embeddings are cached in data/embed_cache/ (gitignored): re-runs embed only what's new.
Models that need trust_remote_code are left out; gated models are skipped if inaccessible.

Usage: python -m eval.embed_bakeoff [--models bge-small,bge-base] [--batch 32]
"""

import argparse
import gc
import hashlib
import json
import statistics
import time
from dataclasses import dataclass
from pathlib import Path

import numpy as np
import psycopg
from opensearchpy import OpenSearch, helpers

from common.auth import Caller
from common.config import settings
from common.filters import build
from eval.directory import load
from services.indexer.chunking import embedding_input
from services.query_api.retrieval import Hit, rrf
from services.query_api.stores import KeywordIndex

ROOT = Path(__file__).resolve().parent.parent
CACHE = ROOT / "data" / "embed_cache"
BGE_QUERY = "Represent this sentence for searching relevant passages: "
TOP_N, K = 50, 10


@dataclass(frozen=True)
class Spec:
    model_id: str
    query_prefix: str = ""
    doc_prefix: str = ""
    prompts: bool = False  # use the model's own query/document prompts


MODELS = {
    "bge-small": Spec("BAAI/bge-small-en-v1.5", BGE_QUERY),
    "bge-base": Spec("BAAI/bge-base-en-v1.5", BGE_QUERY),
    "arctic-m": Spec("Snowflake/snowflake-arctic-embed-m-v1.5", BGE_QUERY),
    "gte-modernbert": Spec("Alibaba-NLP/gte-modernbert-base"),
    "embeddinggemma": Spec("google/embeddinggemma-300m", prompts=True),
    "bge-large": Spec("BAAI/bge-large-en-v1.5", BGE_QUERY),
    "mxbai-large": Spec("mixedbread-ai/mxbai-embed-large-v1", BGE_QUERY),
    "qwen3-0.6b": Spec("Qwen/Qwen3-Embedding-0.6B", prompts=True),
}


@dataclass
class Corpus:
    ids: list[str]
    doc_ids: np.ndarray
    tenants: np.ndarray
    acls: list[set[str]]
    texts: list[str]

    @property
    def digest(self) -> str:
        h = hashlib.sha256()
        for i, t in zip(self.ids, self.texts, strict=True):
            h.update(i.encode())
            h.update(t.encode())
        return h.hexdigest()[:16]


def load_corpus(os_client: OpenSearch) -> Corpus:
    rows = [
        h["_source"]
        for h in helpers.scan(os_client, index=settings.chunks_index, size=2000)
        if not h["_source"]["tenant_id"].startswith("__")
    ]
    rows.sort(key=lambda r: (r["doc_id"], r["chunk_no"]))
    return Corpus(
        ids=[f"{r['doc_id']}:{r['chunk_no']}" for r in rows],
        doc_ids=np.array([r["doc_id"] for r in rows]),
        tenants=np.array([r["tenant_id"] for r in rows]),
        acls=[set(r["acl"]) for r in rows],
        texts=[embedding_input(r["title"], r["text"]) for r in rows],
    )


def visible(corpus: Corpus, caller: Caller, cache: dict) -> np.ndarray:
    if caller.sub not in cache:
        principals = set(caller.principals)
        mask = (corpus.tenants == caller.tenant) & np.array(
            [bool(a & principals) for a in corpus.acls]
        )
        cache[caller.sub] = np.flatnonzero(mask)
    return cache[caller.sub]


@dataclass
class Case:
    kind: str  # paraphrase | exact_id | herb
    query: str
    caller: Caller
    relevant: set[int]


def cases(conn) -> list[Case]:
    people = load()

    def member(product: str) -> Caller:
        p = min((x for x in people.values() if product in x.groups), key=lambda x: x.sub)
        return Caller(p.sub, p.tenant, p.groups)

    out = []
    check = json.loads((ROOT / "eval" / "search_check.json").read_text())
    for c in check["paraphrase"]:
        row = conn.execute("SELECT id FROM documents WHERE source_id = %s", (c["target"],))
        out.append(
            Case("paraphrase", c["query"], member(c["target"].split("/")[0]), {row.fetchone()[0]})
        )
    for c in check["exact_id"]:
        q = c["query"]
        src = conn.execute(
            "SELECT source_id FROM documents WHERE position(%s in body) > 0 ORDER BY id LIMIT 1",
            (q,),
        ).fetchone()[0]
        caller = member(src.split("/")[0])
        rel = conn.execute(
            "SELECT id FROM documents WHERE position(%s in body) > 0 AND tenant_id = %s "
            "AND acl_principals && %s::text[]",
            (q, caller.tenant, caller.principals),
        ).fetchall()
        out.append(Case("exact_id", q, caller, {r[0] for r in rel}))
    for f in sorted((ROOT / "data" / "herb" / "products").glob("*.json")):
        for q in json.loads(f.read_text()).get("answerable_questions", []):
            if q["type"] not in ("content", "pr"):
                continue
            src = [f"{f.stem}/{c}" for c in q["citations"]]
            rel = conn.execute("SELECT id FROM documents WHERE source_id = ANY(%s)", (src,))
            out.append(Case("herb", q["question"], member(f.stem), {r[0] for r in rel}))
    return out


def scores(top_docs: list[int], relevant: set[int]) -> dict:
    top = top_docs[:K]
    first = next((i for i, d in enumerate(top, 1) if d in relevant), None)
    return {
        "hit": first is not None,
        "rr": 1 / first if first else 0.0,
        "p": sum(d in relevant for d in top) / K,
    }


def embed_corpus(
    model, spec: Spec, corpus: Corpus, batch: int, key: str
) -> tuple[np.ndarray, float]:
    path, meta_path = CACHE / f"{key}.npy", CACHE / f"{key}.json"
    if path.exists() and meta_path.exists():
        meta = json.loads(meta_path.read_text())
        if meta["digest"] == corpus.digest:
            return np.load(path), meta["chunks_per_s"]
    texts = [spec.doc_prefix + t for t in corpus.texts]
    parts, started = [], time.perf_counter()
    step = 4096
    for i in range(0, len(texts), step):
        part = texts[i : i + step]
        if spec.prompts:
            v = model.encode_document(part, batch_size=batch, normalize_embeddings=True)
        else:
            v = model.encode(part, batch_size=batch, normalize_embeddings=True)
        parts.append(np.asarray(v, dtype=np.float32))
        done = i + len(part)
        rate = done / (time.perf_counter() - started)
        print(
            f"    {key}: {done}/{len(texts)} chunks, {rate:.0f}/s, "
            f"~{(len(texts) - done) / rate:.0f}s left",
            flush=True,
        )
    vectors = np.vstack(parts)
    rate = len(texts) / (time.perf_counter() - started)
    CACHE.mkdir(parents=True, exist_ok=True)
    np.save(path, vectors)
    meta_path.write_text(json.dumps({"digest": corpus.digest, "chunks_per_s": rate}))
    return vectors, rate


def embed_query(model, spec: Spec, query: str) -> np.ndarray:
    if spec.prompts:
        v = model.encode_query([query], normalize_embeddings=True)
    else:
        v = model.encode([spec.query_prefix + query], normalize_embeddings=True)
    return np.asarray(v, dtype=np.float32)[0]


def run_model(key, spec, corpus, the_cases, bm25, vis_cache, batch, device) -> dict:
    import torch
    from sentence_transformers import SentenceTransformer

    try:
        model = SentenceTransformer(spec.model_id, device=device, trust_remote_code=False)
    except (OSError, ValueError, ImportError, KeyError, RuntimeError) as exc:  # gated, missing
        return {"model": spec.model_id, "skipped": f"{type(exc).__name__}: {str(exc)[:120]}"}
    model.max_seq_length = min(model.max_seq_length or 512, 512)
    vectors, rate = embed_corpus(model, spec, corpus, batch, key)
    latencies, per_kind = [], {}
    for case in the_cases:
        t0 = time.perf_counter()
        q = embed_query(model, spec, case.query)
        latencies.append((time.perf_counter() - t0) * 1000)
        idx = visible(corpus, case.caller, vis_cache)
        sims = vectors[idx] @ q
        top = idx[np.argsort(-sims)[:TOP_N]]
        vec_hits = [
            Hit(corpus.ids[i], int(corpus.doc_ids[i]), "", "", "", None, None, "", float(s))
            for i, s in zip(top, np.sort(sims)[::-1][:TOP_N], strict=True)
        ]
        kw = bm25[(case.caller.sub, case.query)]
        if kw:
            floor = settings.bm25_min_ratio * kw[0].score
            kw = [h for h in kw if h.score >= floor]
        fused = [c.hit.doc_id for c in rrf({"bm25": kw, "vector": vec_hits}, settings.rrf_k)]
        for mode, docs in (("vector", [h.doc_id for h in vec_hits]), ("hybrid", fused)):
            per_kind.setdefault((case.kind, mode), []).append(scores(docs, case.relevant))
    result = {
        "model": spec.model_id,
        "dims": int(vectors.shape[1]),
        "chunks_per_s": round(rate, 1),
        "query_ms_p50": round(statistics.median(latencies[:200]), 1),
    }
    for (kind, mode), rows in per_kind.items():
        n = len(rows)
        result[f"{kind}.{mode}"] = {
            "n": n,
            "found": sum(r["hit"] for r in rows),
            "hit@10": round(sum(r["hit"] for r in rows) / n, 3),
            "mrr@10": round(sum(r["rr"] for r in rows) / n, 3),
            "p@10": round(sum(r["p"] for r in rows) / n, 3),
        }
    del model
    gc.collect()
    if torch.backends.mps.is_available():
        torch.mps.empty_cache()
    return result


def bm25_lists(os_client, the_cases) -> dict:
    keyword = KeywordIndex(os_client, settings.chunks_index)
    return {
        (c.caller.sub, c.query): keyword.search(c.query, build(c.caller), TOP_N) for c in the_cases
    }


def table(results: dict) -> str:
    head = (
        "| model | dims | chunks/s | query ms | paraphrase vec/hyb (of 6) | exact id vec/hyb "
        "(of 6) | HERB vec hit@10 / MRR / P@10 | HERB hybrid hit@10 / MRR / P@10 |\n"
        "|---|---|---|---|---|---|---|---|"
    )
    lines = [head]
    for key, r in results.items():
        if "skipped" in r:
            lines.append(f"| {key} | skipped: {r['skipped']} |||||||")
            continue

        def m(name, field, r=r):
            return r[name][field]

        lines.append(
            f"| {key} | {r['dims']} | {r['chunks_per_s']:.0f} | {r['query_ms_p50']} | "
            f"{m('paraphrase.vector', 'found')} / {m('paraphrase.hybrid', 'found')} | "
            f"{m('exact_id.vector', 'found')} / {m('exact_id.hybrid', 'found')} | "
            f"{m('herb.vector', 'hit@10')} / {m('herb.vector', 'mrr@10')} / "
            f"{m('herb.vector', 'p@10')} | {m('herb.hybrid', 'hit@10')} / "
            f"{m('herb.hybrid', 'mrr@10')} / {m('herb.hybrid', 'p@10')} |"
        )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--models", default=",".join(MODELS))
    parser.add_argument("--batch", type=int, default=32)
    parser.add_argument("--device", default=None, help="default: mps if available, else cpu")
    args = parser.parse_args()

    import torch

    device = args.device or ("mps" if torch.backends.mps.is_available() else "cpu")
    os_client = OpenSearch(settings.opensearch_url, timeout=60)
    corpus = load_corpus(os_client)
    with psycopg.connect(settings.postgres_dsn) as conn:
        the_cases = cases(conn)
    kinds = {k: sum(c.kind == k for c in the_cases) for k in ("paraphrase", "exact_id", "herb")}
    print(f"corpus: {len(corpus.ids)} chunks; cases: {kinds}; device {device}", flush=True)
    bm25 = bm25_lists(os_client, the_cases)

    results_path = CACHE / "results.json"
    results = json.loads(results_path.read_text()) if results_path.exists() else {}
    vis_cache: dict = {}
    for key in args.models.split(","):
        print(f"== {key} ({MODELS[key].model_id})", flush=True)
        results[key] = run_model(
            key, MODELS[key], corpus, the_cases, bm25, vis_cache, args.batch, device
        )
        CACHE.mkdir(parents=True, exist_ok=True)
        results_path.write_text(json.dumps(results, indent=2))
        print(table({key: results[key]}).splitlines()[-1], flush=True)
    print()
    print(table({k: results[k] for k in args.models.split(",") if k in results}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
