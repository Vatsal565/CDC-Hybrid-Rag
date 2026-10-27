"""Exact-ID and mixed queries for the golden set (plan Phase 6), generated from the seeded rows.

HERB's own questions (`eval/recall.py`, suite `golden`) are natural language. Identifiers are
where BM25 should beat vectors, so this suite (`ids`) asks for them, alone and inside a
question. Kinds (the part before the underscore is the class the results table reports):

  exact_cust   a customer id alone                 CUST-0047
  exact_emp    a PR author's id alone              EMP_815164078
  exact_link   a PR's link alone                   https://github.com/apache/airflow/pull/2795
  mixed_cust   a question around a customer id     which issues affected customer CUST-0047?
  mixed_pr     a question around a PR number       what does ActionGenie PR #2795 change?

Each query is asked by the first team member of the product owning a row that contains the
identifier. Relevant = every row that caller can see (tenant and ACL) whose title or body holds
the identifier as a whole token: CUST-0047 but not CUST-00471, .../pull/27 but not
.../pull/2795. Rows are sampled with a fixed seed in id order, so a re-run on the same data asks
the same queries, and a smaller `per_kind` asks a prefix of them. The rule was fixed before the
first run and isn't tuned afterwards.
"""

import random
import re

KINDS = ("exact_cust", "exact_emp", "exact_link", "mixed_cust", "mixed_pr")
SEED = 6
CUST = re.compile(r"CUST-[0-9]{4}")
AUTHOR = re.compile(r"^Author: (EMP_[0-9]+)$", re.MULTILINE)
LINK = re.compile(r"^Link: (\S+)$", re.MULTILINE)
PR_TITLE = re.compile(r"^(\S+) PR #([0-9]+):")


def contains(text: str, token: str) -> bool:
    """The token appears in the text with no letter, digit, `_` or `-` right before or after."""
    return re.search(rf"(?<![\w-]){re.escape(token)}(?![\w-])", text) is not None


def owner(acl: list[str], members: dict[str, str]) -> str | None:
    """Who asks about a row: the first member of the first product team in its ACL."""
    for principal in acl:
        product = principal.removeprefix("group:")
        if principal.startswith("group:") and product in members:
            return members[product]
    return None


def pick(
    cust_rows: list[tuple[int, list[str], str]],
    pr_rows: list[tuple[int, list[str], str, str]],
    members: dict[str, str],
    per_kind: int,
    seed: int = SEED,
) -> list[dict]:
    """The queries, without their relevant sets. cust_rows: (id, acl, title + body) of rows
    with a customer id; pr_rows: (id, acl, title, body) of PR rows; both in id order.
    Every draw is independent of per_kind, so a smaller one gives a prefix of each kind."""
    out: list[dict] = []
    taken = dict.fromkeys(KINDS, 0)

    def add(kind: str, question: str, token: str, sub: str | None) -> None:
        if sub is not None and taken[kind] < per_kind:
            taken[kind] += 1
            out.append({"type": kind, "question": question, "token": token, "sub": sub})

    by_cust: dict[str, list[tuple[int, list[str]]]] = {}
    for doc_id, acl, text in cust_rows:
        for cid in dict.fromkeys(CUST.findall(text)):
            by_cust.setdefault(cid, []).append((doc_id, acl))
    custs = sorted(by_cust)
    random.Random(f"{seed}:cust").shuffle(custs)
    for n, cid in enumerate(custs):  # alternate: exact, mixed, exact, ...
        _, acl = random.Random(f"{seed}:{cid}").choice(by_cust[cid])
        if n % 2 == 0:
            add("exact_cust", cid, cid, owner(acl, members))
        else:
            add("mixed_cust", f"which issues affected customer {cid}?", cid, owner(acl, members))

    prs = list(pr_rows)
    random.Random(f"{seed}:pr").shuffle(prs)
    for n, (_, acl, title, body) in enumerate(prs):  # in turn: author, link, title
        sub = owner(acl, members)
        if n % 3 == 0 and (m := AUTHOR.search(body)):
            add("exact_emp", m.group(1), m.group(1), sub)
        elif n % 3 == 1 and (m := LINK.search(body)):
            add("exact_link", m.group(1), m.group(1), sub)
        elif n % 3 == 2 and (m := PR_TITLE.match(title)):
            token = f"{m.group(1)} PR #{m.group(2)}"
            add("mixed_pr", f"what does {token} change?", token, sub)
    return out


def build(conn, people, members: dict[str, str], per_kind: int = 25) -> list[dict]:
    """The suite with each query's relevant doc ids, read from Postgres (a psycopg connection).
    people: sub -> Person."""
    cust_rows = conn.execute(
        "SELECT id, acl_principals, title || ' ' || body FROM documents "
        "WHERE body ~ 'CUST-[0-9]{4}' AND tenant_id NOT LIKE '\\_\\_%%' ORDER BY id"
    ).fetchall()
    pr_rows = conn.execute(
        "SELECT id, acl_principals, title, body FROM documents "
        "WHERE source_type = 'pr' AND tenant_id NOT LIKE '\\_\\_%%' ORDER BY id"
    ).fetchall()
    queries = pick(cust_rows, pr_rows, members, per_kind)
    for q in queries:
        p = people[q["sub"]]
        principals = [p.sub, *(f"group:{g}" for g in p.groups)]
        rows = conn.execute(
            "SELECT id, title || ' ' || body FROM documents WHERE tenant_id = %s "
            "AND acl_principals && %s::text[] AND strpos(title || ' ' || body, %s) > 0",
            (p.tenant, principals, q["token"]),
        ).fetchall()
        q["relevant"] = {doc_id for doc_id, text in rows if contains(text, q["token"])}
        if not q["relevant"]:
            raise SystemExit(f"{q['type']}: no row visible to {q['sub']} holds {q['token']!r}")
    return queries
