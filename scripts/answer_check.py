"""Phase 4 done-when check: /answer cites chunks that map back to source rows the caller may see.

Sends HERB questions to the running API (make api, which needs make indexer and make canary,
plus a key for at least one model in LLM_MODELS) as HERB employees, with real models, and
checks against Postgres, the source of truth:
  - every citation names a document that exists, in the caller's tenant, whose ACL names the
    caller (so an answer can only cite what the caller could have searched for)
  - every citation number appears in the answer text, and answers carry at least one
  - questions HERB marks unanswerable are reported (how many come back "not_found"); this is
    answer quality, not a guarantee: a model can cite real passages and still assert something
    they don't say (seen live: a role attribution), and it varies run to run. Phase 6.
  - a caller from another organization asking the same question only ever cites their own docs
  - the streaming form (SSE) ends with a "done" event carrying the same kind of citations, and
    no URL in the streamed text that isn't in the passages it was given
  - no token is a 401 and an identity field in the body is a 422
Models answer differently from run to run, so the pass bar is on the guarantees, not on how many
questions get answered; the answered count and the model that answered are printed.

Usage: python scripts/answer_check.py [--api http://127.0.0.1:8000] [-n 3]
Exit 0 pass, 1 fail, 2 inconclusive (every model rate limited or no key).
"""

import argparse
import json
import sys
import time
from pathlib import Path

import httpx
import psycopg

from common.auth import dev_secret, mint
from common.config import settings
from eval.directory import Person, load
from services.query_api.answer import TRAILING, URL

PRODUCTS = Path(__file__).resolve().parent.parent / "data" / "herb" / "products"
FAILED: list[str] = []


def check(ok: bool, label: str) -> None:
    print(f"  {'PASS' if ok else 'FAIL'}  {label}")
    if not ok:
        FAILED.append(label)


def token(person: Person) -> dict:
    t = mint(person.sub, person.tenant, list(person.groups), dev_secret(), ttl_s=600)
    return {"Authorization": f"Bearer {t}"}


def cases(n: int, people: dict[str, Person]):
    """(caller, answerable question, unanswerable question) from the first products."""
    out = []
    for f in sorted(PRODUCTS.glob("*.json"))[:n]:
        d = json.loads(f.read_text())
        question = next(q["question"] for q in d["answerable_questions"] if q["type"] == "content")
        out.append((people[d["team"][0]], question, d["unanswerable_questions"][0]))
    return out


def ask(client: httpx.Client, person: Person, query: str, **body) -> httpx.Response:
    return client.post("/answer", json={"query": query, **body}, headers=token(person))


def inconclusive(resp: httpx.Response) -> None:
    if resp.status_code in (429, 503):
        print(f"  /answer returned {resp.status_code}: {resp.json().get('detail', '')[:200]}")
        print("RESULT: INCONCLUSIVE (no model could answer right now; retry shortly)")
        sys.exit(2)


def citations_are_sound(conn, person: Person, body: dict) -> bool:
    cites = body["citations"]
    if not cites:
        return False
    principals = [person.sub, *(f"group:{g}" for g in person.groups)]
    ids = [c["doc_id"] for c in cites]
    rows = conn.execute(
        "SELECT id FROM documents WHERE id = ANY(%s) AND tenant_id = %s "
        "AND acl_principals && %s::text[]",
        (ids, person.tenant, principals),
    ).fetchall()
    visible = {r[0] for r in rows}
    in_text = all(f"[{c['n']}]" in body["answer"] for c in cites)
    return visible >= set(ids) and in_text


def events(text: str) -> list[tuple[str, dict]]:
    out = []
    for block in text.strip().split("\n\n"):
        name, data = block.split("\n", 1)
        out.append((name.removeprefix("event: "), json.loads(data.removeprefix("data: "))))
    return out


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--api", default="http://127.0.0.1:8000")
    ap.add_argument("-n", type=int, default=3, help="answerable questions to ask")
    args = ap.parse_args()

    people = load()
    client = httpx.Client(base_url=args.api, timeout=120)
    health = client.get("/healthz")
    if health.status_code != 200:
        raise SystemExit(f"API not serving ({health.status_code}): {health.text[:200]}")
    conn = psycopg.connect(settings.postgres_dsn)
    work = cases(args.n, people)

    print("answerable questions (each asked as a member of the product's team)")
    answered, first = 0, None
    for person, question, _ in work:
        t0 = time.perf_counter()
        resp = ask(client, person, question)
        inconclusive(resp)
        body = resp.json()
        label = f"{question[:60]!r}"
        print(
            f"  {resp.status_code} {time.perf_counter() - t0:4.1f}s {body['status']:9} {body['model']}"
        )
        check(resp.status_code == 200, f"{label}: 200")
        if body["status"] == "answered":
            answered += 1
            first = first or (person, question, body)
            check(
                citations_are_sound(conn, person, body),
                f"{label}: citations map to rows the caller may see",
            )
        else:
            check(
                body["citations"] == [] and body["answer"] is None,
                f"{label}: not_found carries no citations",
            )
    check(answered >= 1, f"at least one question was answered ({answered} of {len(work)})")

    print("unanswerable questions (reported, not a pass/fail guarantee)")
    refused = 0
    for person, _, unanswerable in work:
        body = ask(client, person, unanswerable).json()
        refused += body["status"] == "not_found"
        print(f"  INFO  {unanswerable[:70]!r}: {body['status']}")
    print(f"  INFO  {refused} of {len(work)} unanswerable questions refused")

    print("another organization asking the same question")
    if first:
        person, question, mine = first
        other = next(p for p in people.values() if p.tenant != person.tenant)
        theirs = ask(client, other, question).json()
        cited = {c["doc_id"] for c in theirs["citations"]}
        check(
            theirs["status"] == "not_found" or citations_are_sound(conn, other, theirs),
            f"{other.tenant} only cites documents of {other.tenant}",
        )
        check(
            not (cited & {c["doc_id"] for c in mine["citations"]}),
            "no cited document is shared across tenants",
        )

    print("streaming")
    if first:
        person, question, _ = first
        resp = ask(client, person, question, stream=True)
        inconclusive(resp)
        seen = events(resp.text)
        names = [n for n, _ in seen]
        check(
            names[0] == "context" and names[-1] == "done",
            f"events run context ... done ({len(names)} events)",
        )
        done = seen[-1][1]
        context_ids = [c["doc_id"] for c in seen[0][1]["citations"]]
        streamed = "".join(d["text"] for n, d in seen if n == "token")
        rows = conn.execute(
            "SELECT body, title FROM documents WHERE id = ANY(%s)", (context_ids,)
        ).fetchall()
        allowed = {u.rstrip(TRAILING) for b, t in rows for u in URL.findall(b + " " + t)}
        links = {u.rstrip(TRAILING) for u in URL.findall(streamed)}
        check(links <= allowed, f"every URL in the streamed text is in the passages ({len(links)})")
        check(
            done["status"] == "not_found" or citations_are_sound(conn, person, done),
            f"done event's citations map to rows the caller may see ({done['status']})",
        )

    print("boundary")
    check(client.post("/answer", json={"query": "q"}).status_code == 401, "no token is a 401")
    spoof = client.post(
        "/answer", json={"query": "q", "tenant": "tableau"}, headers=token(work[0][0])
    )
    check(spoof.status_code == 422, "a tenant field in the body is a 422")

    print(f"RESULT: {'FAIL' if FAILED else 'PASS'}")
    sys.exit(1 if FAILED else 0)


if __name__ == "__main__":
    main()
