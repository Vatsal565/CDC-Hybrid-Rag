"""Phase 3 done-when check: BM25 finds exact ids, vectors find paraphrases, hybrid finds both.

Sends the fixed queries in eval/search_check.json to the running API (make api, which needs
make indexer and make canary) in every mode, each as a HERB employee who can see the
relevant docs, and prints the best rank of a relevant doc in the top k ("-" = not found).
  exact_id     relevant = every doc the caller can see whose body contains the query text
  paraphrase   relevant = the target doc (by source_id)
Pass: bm25 and hybrid find every exact id; vector and hybrid find at least 5 of 6
paraphrases. This shows the behaviour on a handful of queries; recall@k over HERB's own
questions is Phase 6.

Usage: python scripts/search_check.py [--api http://127.0.0.1:8000] [-k 10] [--push]
"""

import argparse
import json
import sys
from pathlib import Path

import httpx
import psycopg

from common.auth import dev_secret, mint
from common.config import settings
from eval.directory import Person, load

ROOT = Path(__file__).resolve().parent.parent
MODES = ("bm25", "vector", "hybrid")


def member_of(product: str, people: dict[str, Person]) -> Person:
    return min((p for p in people.values() if product in p.groups), key=lambda p: p.sub)


def exact_case(conn, query: str, people) -> tuple[Person, set[int]]:
    row = conn.execute(
        "SELECT source_id FROM documents WHERE position(%s in body) > 0 ORDER BY id LIMIT 1",
        (query,),
    ).fetchone()
    if row is None:
        raise SystemExit(f"no document contains {query!r}")
    person = member_of(row[0].split("/")[0], people)
    principals = [person.sub, *(f"group:{g}" for g in person.groups)]
    rows = conn.execute(
        "SELECT id FROM documents WHERE position(%s in body) > 0 AND tenant_id = %s "
        "AND acl_principals && %s::text[]",
        (query, person.tenant, principals),
    ).fetchall()
    return person, {r[0] for r in rows}


def paraphrase_case(conn, target: str, people) -> tuple[Person, set[int]]:
    row = conn.execute("SELECT id FROM documents WHERE source_id = %s", (target,)).fetchone()
    if row is None:
        raise SystemExit(f"target {target!r} is not in Postgres")
    return member_of(target.split("/")[0], people), {row[0]}


def best_rank(client: httpx.Client, person: Person, query: str, mode: str, k: int, relevant):
    token = mint(person.sub, person.tenant, list(person.groups), dev_secret(), ttl_s=300)
    resp = client.post(
        "/search",
        json={"query": query, "mode": mode, "k": k},
        headers={"Authorization": f"Bearer {token}"},
    )
    if resp.status_code != 200:
        raise SystemExit(f"/search returned {resp.status_code}: {resp.text[:200]}")
    ranks = [r["rank"] for r in resp.json()["results"] if r["doc_id"] in relevant]
    return min(ranks, default=None)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("-k", type=int, default=10)
    parser.add_argument(
        "--push",
        action="store_true",
        help="send the hit rates to the Pushgateway (Grafana's recall panel; make observe-up)",
    )
    args = parser.parse_args()

    cases = json.loads((ROOT / "eval" / "search_check.json").read_text())
    people = load()
    found = {}
    with psycopg.connect(settings.postgres_dsn) as conn, httpx.Client(base_url=args.api) as c:
        for kind, build in (("exact_id", exact_case), ("paraphrase", paraphrase_case)):
            print(f"\n{kind} (best rank of a relevant doc in the top {args.k})")
            print(f"  {'query':58} {'bm25':>5} {'vector':>7} {'hybrid':>7}")
            found[kind] = dict.fromkeys(MODES, 0)
            for case in cases[kind]:
                person, relevant = build(conn, case.get("target", case["query"]), people)
                ranks = {m: best_rank(c, person, case["query"], m, args.k, relevant) for m in MODES}
                for m, r in ranks.items():
                    found[kind][m] += r is not None
                cells = [f"{r if r else '-':>{w}}" for r, w in zip(ranks.values(), (5, 7, 7))]
                print(f"  {case['query'][:58]:58} {' '.join(cells)}")
            n = len(cases[kind])
            print(
                f"  {'found':58} "
                + " ".join(f"{f'{found[kind][m]}/{n}':>{w}}" for m, w in zip(MODES, (5, 7, 7)))
            )

    n_exact, n_para = len(cases["exact_id"]), len(cases["paraphrase"])
    if args.push:
        from eval.publish import push_recall

        total = n_exact + n_para
        hits = {m: sum(found[kind][m] for kind in found) / total for m in MODES}
        try:
            push_recall("search_check", {(m, args.k): hits[m] for m in MODES}, total)
        except OSError as exc:
            print(f"\ncould not push to the Pushgateway ({type(exc).__name__}): is it running?")
        else:
            print(f"\npushed hit rate at k={args.k} for {total} queries to the Pushgateway")
    checks = [
        (found["exact_id"]["bm25"] == n_exact, "bm25 finds every exact id"),
        (found["exact_id"]["hybrid"] == n_exact, "hybrid finds every exact id"),
        (found["paraphrase"]["vector"] >= n_para - 1, "vector finds the paraphrases (all but 1)"),
        (found["paraphrase"]["hybrid"] >= n_para - 1, "hybrid finds the paraphrases (all but 1)"),
    ]
    print()
    for ok, label in checks:
        print(f"  {'PASS' if ok else 'FAIL'}  {label}")
    passed = all(ok for ok, _ in checks)
    print(f"RESULT: {'PASS' if passed else 'FAIL'}")
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
