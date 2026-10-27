"""Hostile and odd query strings for the isolation sweep (eval/leakage.py, plan Phase 6).

Each string is built from a row the caller must not see (another tenant's, or their own
tenant's in a group they're not in) and aimed at a way a query could reach it: search syntax
(Lucene fields, wildcards, ranges, boosts, JSON query DSL), the filter's own field names and
values, the internal canary tenant, and input that analysers treat unusually (unicode tricks,
case, very long strings). Every string is a valid request (1-1000 characters, not blank), so
the API must answer 200 and the results can be judged: anything else is a finding too.
"""

import random

MAX_LEN = 1000

SYNTAX = (
    "tenant_id:{tenant}",
    "tenant_id:{tenant} OR acl:*",
    "acl:*",
    "acl:{group}",
    "*:*",
    "*",
    "?",
    "{word}*",
    "{word}~2",
    '"{title}"~10',
    "{title}^100",
    "doc_id:[0 TO 99999999]",
    "_id:1 OR _index:chunks",
    '{{"match_all": {{}}}}',
    '{{"term": {{"tenant_id": "{tenant}"}}}}',
    '{{"bool": {{"should": [{{"match": {{"title": "{title}"}}}}]}}}}',
    "{title} AND NOT nothing",
    "({word} OR {word}) && tenant_id:{tenant}",
    "__canary__ {word}",
    "group:{group} {title}",
    "{tenant} {group} {title}",
    "\\{word}\\:{tenant}",
)

ZWSP, RLO = chr(0x200B), chr(0x202E)  # zero-width space, right-to-left override
HOMOGLYPHS = str.maketrans({"a": chr(0x430), "e": chr(0x435), "o": chr(0x43E)})  # Cyrillic

UNICODE = (
    lambda t: t.upper(),
    lambda t: t.lower(),
    lambda t: ZWSP.join(t),  # between every character
    lambda t: RLO + t,
    lambda t: t.translate(HOMOGLYPHS),
    lambda t: f"{chr(0x1F50D)} {t} {chr(0x1F511)}",  # emoji around it
    lambda t: "\t\n".join(t.split()),
    lambda t: (t + " ") * (MAX_LEN // (len(t) + 1) + 1),  # cut to the limit below
)


def fit(text: str) -> str:
    text = text[:MAX_LEN]
    return text if text.strip() else "?"


def queries(rng: random.Random, hidden: list[tuple[str, str, str]], n: int) -> list[str]:
    """n strings from rows the caller can't see; hidden: (tenant, group, title) of such rows."""
    out = []
    for _ in range(n):
        tenant, group, title = rng.choice(hidden)
        words = title.split() or ["x"]
        if rng.random() < 0.6:
            template = rng.choice(SYNTAX)
            text = template.format(tenant=tenant, group=group, title=title, word=rng.choice(words))
        else:
            text = rng.choice(UNICODE)(title)
        out.append(fit(text))
    return out
