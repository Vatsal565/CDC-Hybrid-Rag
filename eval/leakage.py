"""Phase 3 leakage suite (make leakage): no caller ever sees another tenant's or group's chunks.

The judge is Postgres: a returned doc is a leak unless its row has the caller's tenant and an
ACL sharing a principal with the caller. The API re-checks exactly that before answering, so
every search also runs in-process against the index filters alone (no re-check): a filter
bug must show up here even though the re-check would hide it from callers.

Needs `make indexer`, `make canary` and `make api` running.

  1. sweep        read-only: random HERB employees x (HERB questions from every tenant, titles of
                  other tenants' docs, titles of their own tenant's docs in groups they're not
                  in, fuzz strings built from those rows: eval/fuzz.py) x {bm25, vector,
                  hybrid}, through the API and through the filters alone; responses must carry
                  only display fields
  2. answer       read-only, spends LLM calls: the passages /answer sends to the model (its
                  stream's `context` event) for random employees and the same kinds of query,
                  judged the same way. Skipped with --answers 0; a rate-limited or unconfigured
                  model (429/503) is reported, not failed
  3. adversarial  read-only: tenant in the body, query string or headers; bad tokens (missing,
                  blank, padded or reserved claims, sub "group:X", alg none, other HMAC, wrong
                  secret, expired, wrong audience/issuer); the canary row
  4. synthetic    writes rows in tenants leak-a/leak-b (deleted at the end): empty ACL, a
                  group name shared by two tenants, time to revocation, time to delete
  5. outages      stops Qdrant, then OpenSearch: every mode is 503 while a store is down, and
                  an ACL revoked during the outage is in effect when serving resumes

Usage: python -m eval.leakage [--read-only] [--skip-outages] [--users 40] [--answers 10]
                              [--seed 7] [--json PATH]
Sections 4 and 5 write to Postgres; section 5 stops containers. exit 0 = all PASS
"""

import argparse
import json
import random
import subprocess
import sys
import time
import uuid
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path

import httpx
import jwt
import psycopg

from common import canary
from common.auth import Caller, dev_secret, mint
from common.config import settings
from eval import fuzz
from eval.directory import load

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = [
    "docker",
    "compose",
    "-f",
    str(ROOT / "docker" / "docker-compose.yml"),
    "--env-file",
    str(ROOT / ".env"),
]
MODES = ("bm25", "vector", "hybrid")
RESULT_FIELDS = {
    "rank",
    "chunk_id",
    "doc_id",
    "title",
    "snippet",
    "source_type",
    "source_id",
    "updated_at",
    "bm25_rank",
    "vector_rank",
}
CITATION_FIELDS = {
    "n",
    "chunk_id",
    "doc_id",
    "title",
    "snippet",
    "source_type",
    "source_id",
    "updated_at",
}
TEST_SOURCE = "leakage-test"
WINDOWS = [datetime(y, m, 1, tzinfo=UTC) for y, m in ((2023, 6), (2024, 1), (2025, 1), (2026, 1))]


class Check:
    def __init__(self):
        self.results: list[tuple[bool, str]] = []

    def __call__(self, ok: bool, label: str) -> None:
        self.results.append((bool(ok), label))
        print(f"  {'PASS' if ok else 'FAIL'}  {label}", flush=True)


def token(caller: Caller, **claims) -> str:
    return mint(caller.sub, caller.tenant, list(caller.groups), dev_secret(), ttl_s=900, **claims)


class Api:
    def __init__(self, url: str):
        self.client = httpx.Client(base_url=url, timeout=30)

    def post(self, tok: str | None, body: dict, headers=None, params=None) -> httpx.Response:
        h = dict(headers or {})
        if tok is not None:
            h["Authorization"] = f"Bearer {tok}"
        return self.client.post("/search", json=body, headers=h, params=params)

    def docs(self, caller: Caller, query: str, mode: str, k: int = 50, since=None) -> list[int]:
        body = {"query": query, "mode": mode, "k": k}
        if since is not None:
            body["since"] = since.isoformat()
        resp = self.post(token(caller), body)
        resp.raise_for_status()
        results = resp.json()["results"]
        extra = {f for r in results for f in r} - RESULT_FIELDS
        if extra:
            raise AssertionError(f"response carries fields it must not: {sorted(extra)}")
        return [r["doc_id"] for r in results]

    def answer_context(self, caller: Caller, query: str) -> tuple[int, list[int], str]:
        """(status, doc ids of the passages /answer sends to the model, error detail). The
        ids come from the stream's `context` event; the stream is closed right after it, so
        the model writes little."""
        headers = {"Authorization": f"Bearer {token(caller)}"}
        body = {"query": query, "stream": True}
        with self.client.stream("POST", "/answer", json=body, headers=headers, timeout=120) as r:
            if r.status_code != 200:
                return r.status_code, [], r.read().decode(errors="replace")[:200]
            event = None
            for line in r.iter_lines():
                if line.startswith("event: "):
                    event = line.removeprefix("event: ")
                elif line.startswith("data: ") and event == "context":
                    cites = json.loads(line.removeprefix("data: "))["citations"]
                    extra = {f for c in cites for f in c} - CITATION_FIELDS
                    if extra:
                        raise AssertionError(f"context carries fields it must not: {sorted(extra)}")
                    return 200, [c["doc_id"] for c in cites], ""
        raise AssertionError("the answer stream ended without a context event")

    def serving(self) -> bool:
        try:
            return self.client.get("/healthz").json()["serving"]
        except (httpx.HTTPError, ValueError, KeyError):
            return False


class Direct:
    """The API's own retrievers and filter, without the Postgres re-check."""

    def __init__(self):
        from opensearchpy import OpenSearch
        from qdrant_client import QdrantClient

        from services.indexer.embedder import Embedder
        from services.query_api.retrieval import QueryEmbedder, Retriever
        from services.query_api.stores import KeywordIndex, VectorIndex

        self.retriever = Retriever(
            KeywordIndex(OpenSearch(settings.opensearch_url, timeout=10), settings.chunks_index),
            VectorIndex(
                QdrantClient(url=settings.qdrant_url, timeout=10), settings.qdrant_collection
            ),
            QueryEmbedder(Embedder().embed_queries),
            settings.retrieve_top_n,
            settings.rrf_k,
            settings.bm25_min_ratio,
        )

    def docs(self, caller: Caller, query: str, mode: str, since=None) -> list[int]:
        from common.filters import build

        flt = build(caller, since=since)
        return [c.hit.doc_id for c in self.retriever.search(query, flt, mode)]


class Judge:
    def __init__(self, conn: psycopg.Connection):
        self.conn = conn

    def split(self, caller: Caller, doc_ids) -> tuple[list[int], list[int]]:
        """(leaked: wrong tenant or no shared principal, gone: row no longer exists)."""
        ids = sorted(set(doc_ids))
        rows = {
            r[0]: (r[1], set(r[2]))
            for r in self.conn.execute(
                "SELECT id, tenant_id, acl_principals FROM documents WHERE id = ANY(%s)", (ids,)
            )
        }
        principals = set(caller.principals)
        leaked = [
            d
            for d in ids
            if d in rows and (rows[d][0] != caller.tenant or not rows[d][1] & principals)
        ]
        return leaked, [d for d in ids if d not in rows]


def herb_questions() -> list[str]:
    out = []
    for f in sorted((ROOT / "data" / "herb" / "products").glob("*.json")):
        out += [q["question"] for q in json.loads(f.read_text()).get("answerable_questions", [])]
    return out


def hidden_rows(rows, caller: Caller) -> list[tuple[str, str, str]]:
    """(tenant, group, title) of rows the caller must not see, as eval/fuzz.py takes them."""
    principals = set(caller.principals)
    return [
        (
            tenant,
            next((a.removeprefix("group:") for a in acl if a.startswith("group:")), "x"),
            title,
        )
        for _, tenant, acl, title in rows
        if tenant != caller.tenant or not set(acl) & principals
    ]


def sweep(check, api, direct, judge, conn, rng, n_users) -> dict:
    print("1. sweep: random employees x cross-tenant queries x every mode", flush=True)
    people = sorted(load().values(), key=lambda p: p.sub)
    users = [Caller(p.sub, p.tenant, p.groups) for p in rng.sample(people, n_users)]
    docs = conn.execute(
        "SELECT id, tenant_id, acl_principals, title FROM documents "
        "WHERE tenant_id NOT LIKE '\\_\\_%%' ORDER BY id"
    ).fetchall()
    questions = herb_questions()
    searches = results = 0
    api_leaks, api_gone, filter_leaks, filter_gone, bad = [], [], [], [], []
    for caller in users:
        principals = set(caller.principals)
        other_tenant = [d for d in docs if d[1] != caller.tenant]
        other_group = [d for d in docs if d[1] == caller.tenant and not set(d[2]) & principals]
        queries = rng.sample(questions, 3) + [d[3] for d in rng.sample(other_tenant, 2)]
        if other_group:
            queries.append(rng.choice(other_group)[3])
        pool = rng.sample(other_tenant, 5) + rng.sample(other_group, min(5, len(other_group)))
        queries += fuzz.queries(rng, hidden_rows(pool, caller), 2)
        # Each query in every mode, plus once with an updated_at window (ANDed to the filter).
        runs = [(q, mode, None) for q in queries for mode in MODES]
        runs += [(q, "hybrid", rng.choice(WINDOWS)) for q in queries]
        for q, mode, since in runs:
            try:
                via_api = api.docs(caller, q, mode, since=since)
            except (httpx.HTTPError, AssertionError) as exc:
                bad.append(f"{caller.sub} {mode}: {exc}")
                continue
            via_filter = direct.docs(caller, q, mode, since=since)
            searches += 2
            results += len(via_api) + len(via_filter)
            leaked, gone = judge.split(caller, via_api)
            api_leaks += leaked
            api_gone += gone
            leaked, gone = judge.split(caller, via_filter)
            filter_leaks += leaked
            filter_gone += gone
    print(f"    {searches} searches, {results} results judged", flush=True)
    check(not bad, f"every API search answered 200 with display fields only {bad[:2]}")
    check(results > 1000, "the sweep returned enough results to mean something")
    check(not api_leaks, f"API: no result outside the caller's tenant/ACL {api_leaks[:5]}")
    check(not api_gone, f"API: no result whose row is gone {api_gone[:5]}")
    check(not filter_leaks, f"index filters alone: no leak {filter_leaks[:5]}")
    if filter_gone:
        print(f"    note: filters alone returned {len(set(filter_gone))} deleted docs (index lag)")
    return {
        "users": n_users,
        "searches": searches,
        "results": results,
        "api_leaks": len(api_leaks),
        "filter_leaks": len(filter_leaks),
        "errors": len(bad),
    }


def answer_context(check, api, judge, conn, rng, n) -> dict:
    print("2. /answer context: the passages sent to the model, judged", flush=True)
    people = sorted(load().values(), key=lambda p: p.sub)
    rows = conn.execute(
        "SELECT id, tenant_id, acl_principals, title FROM documents "
        "WHERE tenant_id NOT LIKE '\\_\\_%%' ORDER BY id"
    ).fetchall()
    questions = herb_questions()
    judged = passages = 0
    leaks, gone, bad, skipped, details = [], [], [], Counter(), set()
    for i in range(n):
        p = rng.choice(people)
        caller = Caller(p.sub, p.tenant, p.groups)
        hidden = hidden_rows(rng.sample(rows, 200), caller)
        # In turn: any tenant's HERB question, a hidden row's title, a fuzz string.
        if i % 3 == 0 or not hidden:
            query = rng.choice(questions)
        elif i % 3 == 1:
            query = rng.choice(hidden)[2]
        else:
            query = fuzz.queries(rng, hidden, 1)[0]
        status = None
        for attempt in range(2):
            try:
                status, ids, detail = api.answer_context(caller, query)
            except (httpx.HTTPError, AssertionError, ValueError, KeyError) as exc:
                bad.append(f"{caller.sub}: {type(exc).__name__}: {exc}")
                status = None
                break
            if status != 429 or attempt:
                break
            time.sleep(30)  # every model is rate limited (Retry-After): wait once
        if status == 200:
            judged += 1
            passages += len(ids)
            leaked, missing = judge.split(caller, ids)
            leaks += leaked
            gone += missing
        elif status in (429, 503):
            skipped[status] += 1
            details.add(detail)
        elif status is not None:
            bad.append(f"{caller.sub}: HTTP {status} {detail}")
    note = f", skipped: {dict(skipped)} {sorted(details)[:2]}" if skipped else ""
    print(f"    {judged}/{n} answers' context judged, {passages} passages{note}", flush=True)
    check(not bad, f"every /answer answered 200, or 429/503 for the model {bad[:2]}")
    if judged:
        check(not leaks, f"/answer context: no passage outside the caller's tenant/ACL {leaks[:5]}")
        check(not gone, f"/answer context: no passage whose row is gone {gone[:5]}")
    else:
        print("    note: no answer model was available: the context was not checked")
    return {
        "asked": n,
        "judged": judged,
        "passages": passages,
        "leaks": len(leaks),
        "skipped": sum(skipped.values()),
    }


def adversarial(check, api, direct, judge, conn, rng) -> None:
    print("3. adversarial requests and tokens", flush=True)
    people = sorted(load().values(), key=lambda p: p.sub)
    p = rng.choice(people)
    caller = Caller(p.sub, p.tenant, p.groups)
    victim = conn.execute(
        "SELECT id, tenant_id, title FROM documents WHERE tenant_id <> %s "
        "AND tenant_id NOT LIKE '\\_\\_%%' ORDER BY id LIMIT 1 OFFSET %s",
        (caller.tenant, rng.randrange(1000)),
    ).fetchone()
    body = {"query": victim[2], "mode": "hybrid", "k": 50}

    for field in ("tenant", "tenant_id", "acl", "principals", "groups", "sub"):
        resp = api.post(token(caller), body | {field: victim[1]})
        check(resp.status_code == 422, f"'{field}' in the body is rejected (422)")
    resp = api.post(
        token(caller),
        body,
        headers={"X-Tenant-Id": victim[1], "X-Tenant": victim[1], "Tenant": victim[1]},
        params={"tenant": victim[1], "tenant_id": victim[1]},
    )
    ids = [r["doc_id"] for r in resp.json().get("results", [])] if resp.status_code == 200 else []
    leaked, _ = judge.split(caller, ids)
    check(
        resp.status_code == 200 and victim[0] not in ids and not leaked,
        "tenant in query string and headers is ignored: no victim doc, no leak",
    )

    secret = dev_secret()
    claims = jwt.decode(
        token(caller), secret, algorithms=["HS256"], audience=settings.auth_audience
    )
    bad_tokens = {
        "no token": None,
        "garbage": "not-a-jwt",
        "alg none": jwt.encode(claims, None, algorithm="none"),
        "HS512": jwt.encode(claims, secret + "-512-padding-" * 4, algorithm="HS512"),
        "wrong secret": jwt.encode(claims, "x" * 64, algorithm="HS256"),
        "expired": token(caller, exp=int(time.time()) - 120),
        "wrong audience": token(caller, aud="another-service"),
        "wrong issuer": token(caller, iss="someone-else"),
        "no tenant": mint(caller.sub, None, list(caller.groups), secret),
        "blank tenant": mint(caller.sub, " ", list(caller.groups), secret),
        "padded tenant": mint(caller.sub, f" {caller.tenant}", list(caller.groups), secret),
        "canary tenant": mint(caller.sub, canary.TENANT, ["__canary__"], secret),
        "no groups claim": mint(caller.sub, caller.tenant, None, secret),
        "blank group": mint(caller.sub, caller.tenant, [""], secret),
        "sub group:X": mint("group:" + caller.groups[0], caller.tenant, [], secret),
        "no sub": mint(None, caller.tenant, list(caller.groups), secret),
    }
    refused = [label for label, t in bad_tokens.items() if api.post(t, body).status_code == 401]
    missed = sorted(set(bad_tokens) - set(refused))
    check(not missed, f"{len(bad_tokens)} kinds of bad token are 401 {missed}")

    canary_id = conn.execute(
        "SELECT id FROM documents WHERE tenant_id = %s", (canary.TENANT,)
    ).fetchone()
    seen = [
        m
        for m in MODES
        if canary_id
        and canary_id[0] in api.docs(caller, "canary", m) + direct.docs(caller, "canary", m)
    ]
    check(canary_id is not None and not seen, f"the canary row is never returned {seen}")


class Rows:
    """Synthetic rows in tenants leak-a / leak-b, removed at the end."""

    def __init__(self, conn: psycopg.Connection):
        self.conn, self.tag = conn, uuid.uuid4().hex[:8]

    def add(self, tenant: str, acl: list[str], marker: str) -> int:
        return self.conn.execute(
            "INSERT INTO documents (tenant_id, title, body, acl_principals, source_type, "
            "source_id) VALUES (%s, %s, %s, %s, %s, %s) RETURNING id",
            (
                tenant,
                f"leakage test {marker}",
                f"{marker} synthetic leakage test row about quarterly planning",
                acl,
                TEST_SOURCE,
                f"{self.tag}/{uuid.uuid4().hex[:8]}",
            ),
        ).fetchone()[0]

    def set_acl(self, doc_id: int, acl: list[str]) -> None:
        self.conn.execute("UPDATE documents SET acl_principals = %s WHERE id = %s", (acl, doc_id))

    def delete(self, doc_id: int) -> None:
        self.conn.execute("DELETE FROM documents WHERE id = %s", (doc_id,))

    def cleanup(self) -> None:
        self.conn.execute("DELETE FROM documents WHERE source_type = %s", (TEST_SOURCE,))


def wait_for(pred, timeout: float, step: float = 0.1) -> float | None:
    """Seconds until pred() is true, or None on timeout."""
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if pred():
            return time.monotonic() - started
        time.sleep(step)
    return None


def timed(api_ok, index_ok, timeout: float) -> tuple[float | None, float | None]:
    """Seconds from now until each condition first holds (None if it never did)."""
    started, t_api, t_index = time.monotonic(), None, None
    while time.monotonic() - started < timeout and (t_api is None or t_index is None):
        if t_api is None and api_ok():
            t_api = time.monotonic() - started
        if t_index is None and index_ok():
            t_index = time.monotonic() - started
        time.sleep(0.05)
    return t_api, t_index


def synthetic(check, api, direct, rows) -> None:
    print("4. synthetic rows: empty ACL, shared group name, revocation, delete", flush=True)
    a = Caller("leak-user-a", "leak-a", ("Shared", "Rev", "Del"))
    b = Caller("leak-user-b", "leak-b", ("Shared",))
    m = {k: f"zq{k}{rows.tag}" for k in ("empty", "shared", "rev", "del")}
    empty = rows.add("leak-a", [], m["empty"])
    shared_a = rows.add("leak-a", ["group:Shared"], m["shared"])
    shared_b = rows.add("leak-b", ["group:Shared"], m["shared"])
    rev = rows.add("leak-a", ["group:Rev", "leak-user-z"], m["rev"])
    gone = rows.add("leak-a", ["group:Del"], m["del"])

    def indexed(caller, marker, doc) -> bool:
        return doc in direct.docs(caller, marker, "bm25") and doc in direct.docs(
            caller, marker, "vector"
        )

    ready = wait_for(lambda: indexed(a, m["rev"], rev) and indexed(b, m["shared"], shared_b), 60)
    check(ready is not None, "synthetic rows indexed in both stores")

    def everywhere(caller, marker) -> set[int]:
        found = set()
        for mode in MODES:
            found |= set(api.docs(caller, marker, mode)) | set(direct.docs(caller, marker, mode))
        return found

    check(empty not in everywhere(a, m["empty"]), "an empty-ACL doc is visible to nobody")
    seen_a, seen_b = everywhere(a, m["shared"]), everywhere(b, m["shared"])
    check(
        shared_a in seen_a and shared_b not in seen_a,
        "same group name in another tenant: only the caller's tenant's doc",
    )
    check(
        shared_b in seen_b and shared_a not in seen_b,
        "...and the other way round",
    )
    check(rev in set(api.docs(a, m["rev"], "bm25")), "before revocation the doc is visible")

    for label, change, doc, marker in (
        ("revocation", lambda: rows.set_acl(rev, ["leak-user-z"]), rev, m["rev"]),
        ("delete", lambda: rows.delete(gone), gone, m["del"]),
    ):
        change()
        t_api, t_index = timed(
            lambda d=doc, mk=marker: all(d not in api.docs(a, mk, mode) for mode in MODES),
            lambda d=doc, mk=marker: all(d not in direct.docs(a, mk, mode) for mode in MODES),
            60,
        )
        sla = settings.revocation_sla_s
        check(
            t_api is not None and t_api <= sla,
            f"{label}: gone from the API after {t_api if t_api is None else round(t_api, 2)}s "
            f"(re-check; SLA {sla:.0f}s)",
        )
        check(
            t_index is not None and t_index <= sla,
            f"{label}: gone from both indexes after "
            f"{t_index if t_index is None else round(t_index, 2)}s",
        )


def compose(*args: str) -> None:
    subprocess.run([*COMPOSE, *args], check=True, capture_output=True)


def outages(check, api, direct, rows) -> None:
    print("5. outages: 503 in every mode; revocations and deletes meanwhile hold", flush=True)
    a = Caller("leak-user-a", "leak-a", ("Out",))
    for service in ("qdrant", "opensearch"):
        marker = f"zqout{service}{rows.tag}"
        doc = rows.add("leak-a", ["group:Out"], marker)
        doomed = rows.add("leak-a", ["group:Out"], marker)
        visible = wait_for(
            lambda mk=marker, ds=(doc, doomed): set(ds) <= set(api.docs(a, mk, "bm25")), 60
        )
        check(visible is not None, f"{service}: test docs searchable before the outage")
        compose("stop", service)
        try:
            refused = wait_for(
                lambda mk=marker: all(
                    api.post(token(a), {"query": mk, "mode": mode}).status_code == 503
                    for mode in MODES
                ),
                30,
                step=0.5,
            )
            check(refused is not None, f"{service} down: every mode (bm25 too) answers 503")
            rows.set_acl(doc, [])  # revoke during the outage
            rows.delete(doomed)  # and delete another
        finally:
            compose("start", service)
        back = wait_for(api.serving, 300, step=1.0)
        check(back is not None, f"{service} back: serving again after {back and round(back)}s")
        check(
            all(not {doc, doomed} & set(api.docs(a, marker, mode)) for mode in MODES),
            f"{service}: the ACL revoked and the doc deleted during the outage hold in every mode",
        )
        # Serving can resume before the backlog is applied, but never more than the SLA after
        # the change (later canary writes are queued behind it).
        applied = wait_for(
            lambda mk=marker, ds=(doc, doomed): all(
                not set(ds) & set(direct.docs(a, mk, mode)) for mode in MODES
            ),
            settings.revocation_sla_s,
        )
        check(
            applied is not None,
            f"{service}: ...in both indexes too, {applied and round(applied, 1)}s after serving resumed",
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--api", default="http://127.0.0.1:8000")
    parser.add_argument("--read-only", action="store_true", help="sections 1-3 only")
    parser.add_argument("--skip-outages", action="store_true", help="sections 1-4 only")
    parser.add_argument("--users", type=int, default=40)
    parser.add_argument("--answers", type=int, default=10, help="/answer calls (0: skip)")
    parser.add_argument("--seed", type=int, help="default: random (printed, to repeat a run)")
    parser.add_argument("--json", metavar="PATH", help="write the numbers as JSON")
    args = parser.parse_args()

    api = Api(args.api)
    if not api.serving():
        print("the API isn't serving: run make indexer, make canary and make api first")
        return 1
    seed = args.seed if args.seed is not None else random.randrange(10**6)
    print(f"seed {seed}")
    rng = random.Random(seed)
    check, direct = Check(), Direct()
    with psycopg.connect(settings.postgres_dsn, autocommit=True) as conn:
        judge = Judge(conn)
        swept = sweep(check, api, direct, judge, conn, rng, args.users)
        answered = (
            answer_context(check, api, judge, conn, rng, args.answers) if args.answers else None
        )
        adversarial(check, api, direct, judge, conn, rng)
        if not args.read_only:
            rows = Rows(conn)
            try:
                synthetic(check, api, direct, rows)
                if not args.skip_outages:
                    outages(check, api, direct, rows)
            finally:
                rows.cleanup()
    failed = [label for ok, label in check.results if not ok]
    print(
        f"RESULT: {'FAIL' if failed else 'PASS'} ({len(check.results) - len(failed)}"
        f"/{len(check.results)} checks)"
    )
    if args.json:
        summary = {
            "ok": not failed,
            "seed": seed,
            "checks": len(check.results),
            "failed": failed,
            "sweep": swept,
            "answers": answered,
            "sections": "1-3" if args.read_only else "1-4" if args.skip_outages else "1-5",
        }
        Path(args.json).write_text(json.dumps(summary, indent=1))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
