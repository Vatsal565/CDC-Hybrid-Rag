"""Recall of the running search API against HERB's own questions (the golden set).

Every answerable HERB question is a query, asked as a member of the product's team, in each
retrieval mode. HERB lists the artifacts that answer each question (`citations`, 11-18 per
question); the matching document rows are the relevant set (`source_id = <Product>/<id>`).
The rule was fixed before the first run and isn't tuned afterwards:

  hit@k     a query succeeds at k when any relevant document is among the top k results
            (chunks, in rank order). This is what the dashboard calls recall@k: with 11-18
            relevant documents per question a strict "share of all relevant found" would be
            capped well below 1 at k=5 and says little about whether search finds the answer.
  coverage  the share of a question's relevant documents found in the top k (printed only)
  MRR       mean reciprocal rank of the first relevant result within the top 20 (printed only)

Needs the stack, `make indexer`, `make canary` and `make api`. Spends no LLM quota.
Usage: python -m eval.recall [--api http://127.0.0.1:8000] [--limit N] [--push]
  --limit N keeps every Nth question per type (a quick, even sample); --push sends the hit
  rates to the Pushgateway as suite=golden for the Grafana dashboard.
"""

import argparse
import json
import sys
import time
from collections import defaultdict
from pathlib import Path

KS = (5, 10, 20)
MODES = ("bm25", "vector", "hybrid")
PRODUCTS = Path(__file__).resolve().parent.parent / "data" / "herb" / "products"


def first_hit(doc_ids: list[int], relevant: set[int]) -> int | None:
    """1-based rank of the first relevant result, or None."""
    return next((i for i, d in enumerate(doc_ids, start=1) if d in relevant), None)


def hit_rates(first_hits: list[int | None], ks=KS) -> dict[int, float]:
    """Share of queries whose first relevant result ranks within each k."""
    n = len(first_hits)
    return {k: sum(r is not None and r <= k for r in first_hits) / n if n else 0.0 for k in ks}


def coverage(doc_ids: list[int], relevant: set[int], k: int) -> float:
    return len(relevant & set(doc_ids[:k])) / len(relevant) if relevant else 0.0


def mrr(first_hits: list[int | None]) -> float:
    return sum(1 / r for r in first_hits if r) / len(first_hits) if first_hits else 0.0


def questions(products: Path = PRODUCTS, every: int = 1) -> list[dict]:
    """The golden set: (product, type, question, cited artifact ids), in a fixed order. With
    every=N, each type keeps every Nth question."""
    seen: dict[str, int] = defaultdict(int)
    out = []
    for f in sorted(products.glob("*.json")):
        for q in json.loads(f.read_text())["answerable_questions"]:
            seen[q["type"]] += 1
            if (seen[q["type"]] - 1) % every == 0:
                out.append(
                    {
                        "product": f.stem,
                        "type": q["type"],
                        "question": q["question"],
                        "cited": q["citations"],
                    }
                )
    return out


def table(title: str, by_mode: dict[str, list[int | None]]) -> None:
    n = len(next(iter(by_mode.values())))
    print(f"\n{title} ({n} queries)")
    print(f"  {'':8}" + "".join(f"{f'hit@{k}':>9}" for k in KS) + f"{'MRR@20':>9}")
    for mode, hits in by_mode.items():
        rates = hit_rates(hits)
        print(f"  {mode:8}" + "".join(f"{rates[k]:>9.1%}" for k in KS) + f"{mrr(hits):>9.3f}")


def main() -> int:
    import httpx
    import psycopg

    from common.auth import dev_secret, mint
    from common.config import settings
    from eval.directory import load

    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("--limit", type=int, default=1, metavar="N", help="keep every Nth question")
    ap.add_argument("--push", action="store_true", help="send hit rates to the Pushgateway")
    args = ap.parse_args()

    people, qs = load(), questions(every=max(1, args.limit))
    members: dict[str, str] = {}
    for sub, p in sorted(people.items()):
        for g in p.groups:
            members.setdefault(g, sub)  # the first (lowest id) member of each product's team
    secret = dev_secret()
    tokens: dict[str, dict] = {}

    def headers(sub: str) -> dict:
        if sub not in tokens:
            p = people[sub]
            token = mint(p.sub, p.tenant, list(p.groups), secret, ttl_s=3000)
            tokens[sub] = {"Authorization": f"Bearer {token}"}
        return tokens[sub]

    first: dict[str, dict[str, list]] = {m: defaultdict(list) for m in MODES}
    covered: dict[str, list[float]] = {m: [] for m in MODES}
    started = time.perf_counter()
    with psycopg.connect(settings.postgres_dsn) as conn, httpx.Client(base_url=args.api) as api:
        for i, q in enumerate(qs, start=1):
            ids = [
                r[0]
                for r in conn.execute(
                    "SELECT id FROM documents WHERE source_id = ANY(%s)",
                    ([f"{q['product']}/{c}" for c in q["cited"]],),
                )
            ]
            relevant = set(ids)
            if not relevant:
                raise SystemExit(f"no indexed row for {q['product']}: {q['cited'][:3]}")
            for mode in MODES:
                resp = api.post(
                    "/search",
                    json={"query": q["question"], "mode": mode, "k": max(KS)},
                    headers=headers(members[q["product"]]),
                    timeout=120,
                )
                if resp.status_code != 200:
                    raise SystemExit(f"/search returned {resp.status_code}: {resp.text[:200]}")
                docs = [r["doc_id"] for r in resp.json()["results"]]
                rank = first_hit(docs, relevant)
                first[mode]["all"].append(rank)
                first[mode][q["type"]].append(rank)
                covered[mode].append(coverage(docs, relevant, 10))
            if i % 100 == 0:
                print(f"  {i}/{len(qs)} questions ({time.perf_counter() - started:.0f}s)")

    table("all questions", {m: first[m]["all"] for m in MODES})
    for kind in sorted(first["hybrid"]):
        if kind != "all":
            table(f"type: {kind}", {m: first[m][kind] for m in MODES})
    print("\nshare of a question's relevant documents found in the top 10 (mean):")
    print("  " + "  ".join(f"{m} {sum(v) / len(v):.1%}" for m, v in covered.items()))

    if args.push:
        from eval.publish import push_recall

        recall = {(m, k): r for m in MODES for k, r in hit_rates(first[m]["all"]).items()}
        try:
            push_recall("golden", recall, len(qs))
        except OSError as exc:
            print(f"\ncould not push to the Pushgateway ({type(exc).__name__}): is it running?")
            return 1
        print(f"\npushed hit@k for {len(qs)} queries to the Pushgateway (suite=golden)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
