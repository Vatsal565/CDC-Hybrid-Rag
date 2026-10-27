"""Fuzz queries for the isolation sweep: valid requests, built from hidden rows, seeded."""

import random

from eval import fuzz

HIDDEN = [("globex", "Comet", "Comet launch plan CUST-0047"), ("initech", "Ray", "Ray budget")]


def test_every_fuzz_query_is_a_valid_request():
    qs = fuzz.queries(random.Random(3), HIDDEN, 500)
    assert all(1 <= len(q) <= fuzz.MAX_LEN and q.strip() for q in qs)
    assert len(set(qs)) > 50  # varied, not one string repeated


def test_fuzz_queries_aim_at_the_hidden_rows_and_the_filter_fields():
    qs = fuzz.queries(random.Random(3), HIDDEN, 500)
    assert any("tenant_id:globex" in q for q in qs)
    assert any("acl:" in q for q in qs)
    assert any("Comet launch plan" in q for q in qs)
    assert any(len(q) == fuzz.MAX_LEN for q in qs)  # the long one is cut to the limit
    assert any(fuzz.ZWSP in q for q in qs)
    assert any(not q.isascii() for q in qs)


def test_fuzz_queries_are_fixed_by_the_seed():
    assert fuzz.queries(random.Random(5), HIDDEN, 20) == fuzz.queries(random.Random(5), HIDDEN, 20)


def test_a_template_never_leaves_a_blank_query():
    assert fuzz.fit("   ") == "?"
    assert fuzz.fit("x" * 2000) == "x" * fuzz.MAX_LEN
