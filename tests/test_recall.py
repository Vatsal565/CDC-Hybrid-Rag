import json

import pytest

from eval import recall


def test_the_first_relevant_result_decides_the_rank():
    assert recall.first_hit([9, 8, 7, 6], {7, 6}) == 3
    assert recall.first_hit([9, 8], {1}) is None
    assert recall.first_hit([], {1}) is None


def test_hit_rate_counts_queries_whose_first_hit_is_within_k():
    ranks = [1, 4, 5, 6, 12, None]
    assert recall.hit_rates(ranks, ks=(5, 10, 20)) == {
        5: pytest.approx(3 / 6),
        10: pytest.approx(4 / 6),
        20: pytest.approx(5 / 6),
    }
    assert recall.hit_rates([], ks=(5,)) == {5: 0.0}


def test_coverage_is_the_share_of_relevant_documents_in_the_top_k():
    assert recall.coverage([1, 2, 3, 4], {2, 4, 9, 10}, k=2) == 0.25
    assert recall.coverage([1, 2, 3, 4], {2, 4, 9, 10}, k=4) == 0.5
    assert recall.coverage([1], set(), k=5) == 0.0


def test_mrr_is_the_mean_reciprocal_rank_with_misses_as_zero():
    assert recall.mrr([1, 2, None, 4]) == pytest.approx((1 + 0.5 + 0 + 0.25) / 4)


def test_the_golden_set_is_every_answerable_question_in_a_fixed_order(tmp_path):
    for product, kinds in {"B": ["pr", "content"], "A": ["content", "content", "pr"]}.items():
        qs = [
            {"question": f"{product}{i}", "type": t, "citations": [f"c{i}"]}
            for i, t in enumerate(kinds)
        ]
        (tmp_path / f"{product}.json").write_text(
            json.dumps({"answerable_questions": qs, "unanswerable_questions": ["never asked"]})
        )
    full = recall.questions(tmp_path)
    assert [q["question"] for q in full] == ["A0", "A1", "A2", "B0", "B1"]  # sorted by product
    assert full[0] == {"product": "A", "type": "content", "question": "A0", "cited": ["c0"]}
    every_other = recall.questions(tmp_path, every=2)  # every 2nd question of each type
    assert [q["question"] for q in every_other] == ["A0", "A2", "B1"]


def test_identifier_kinds_also_count_toward_their_class():
    assert recall.groups("content") == ["all", "content"]
    assert recall.groups("exact_cust") == ["all", "exact_cust", "exact"]
    assert recall.groups("mixed_pr") == ["all", "mixed_pr", "mixed"]


def test_the_summary_has_hit_rates_and_mrr_per_group_and_mode():
    first = {
        "bm25": {"all": [1, None], "pr": [1, None]},
        "hybrid": {"all": [3, 12], "pr": [3, 12]},
    }
    got = recall.summary(first)
    assert set(got) == {"all", "pr"}
    assert got["all"]["queries"] == 2
    assert got["all"]["bm25"] == {"hit@5": 0.5, "hit@10": 0.5, "hit@20": 0.5, "mrr": 0.5}
    assert got["pr"]["hybrid"]["hit@5"] == 0.5 and got["pr"]["hybrid"]["hit@20"] == 1.0
