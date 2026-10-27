"""The exact-ID and mixed golden queries: whole-token matching, who asks, and a sample that is
fixed by its seed and shrinks to a prefix. No stack needed."""

from eval import golden_ids


def test_identifiers_match_only_as_whole_tokens():
    assert golden_ids.contains("impacting customer CUST-0047.", "CUST-0047")
    assert not golden_ids.contains("customer CUST-00471", "CUST-0047")
    assert not golden_ids.contains("XCUST-0047", "CUST-0047")
    link = "https://github.com/apache/airflow/pull/27"
    assert golden_ids.contains(f"Link: {link}\n", link)
    assert golden_ids.contains(f"see ({link})", link)
    assert not golden_ids.contains(f"Link: {link}95\n", link)
    assert golden_ids.contains("ActionGenie PR #27: Fix", "ActionGenie PR #27")
    assert not golden_ids.contains("ActionGenie PR #2795: Fix", "ActionGenie PR #27")
    assert golden_ids.contains("a+b (x) [y]", "(x)")  # regex characters are literal


def test_a_rows_question_is_asked_by_the_first_member_of_its_team():
    members = {"Rocket": "eid_a", "Comet": "eid_c"}
    assert golden_ids.owner(["group:Rocket"], members) == "eid_a"
    assert golden_ids.owner(["eid_z", "group:Gone", "group:Comet"], members) == "eid_c"
    assert golden_ids.owner(["eid_z"], members) is None


def rows():
    custs = [
        (i, ["group:Rocket"], f"ticket for CUST-{i:04d} and CUST-{i + 100:04d}") for i in range(30)
    ]
    prs = [
        (
            1000 + i,
            ["group:Rocket"],
            f"Rocket PR #{i}: change {i}",
            f"Author: EMP_{i}\nState: closed\nLink: https://github.com/x/y/pull/{i}\n\nbody",
        )
        for i in range(60)
    ]
    return custs, prs


def test_the_sample_has_each_kind_and_is_fixed_by_its_seed():
    custs, prs = rows()
    qs = golden_ids.pick(custs, prs, {"Rocket": "eid_a"}, per_kind=4)
    assert qs == golden_ids.pick(custs, prs, {"Rocket": "eid_a"}, per_kind=4)
    assert sorted({q["type"] for q in qs}) == sorted(golden_ids.KINDS)
    assert all(sum(q["type"] == k for q in qs) == 4 for k in golden_ids.KINDS)
    by_kind = {k: [q for q in qs if q["type"] == k] for k in golden_ids.KINDS}
    assert all(
        q["question"] == q["token"]
        for k in ("exact_cust", "exact_emp", "exact_link")
        for q in by_kind[k]
    )
    assert by_kind["exact_emp"][0]["token"].startswith("EMP_")
    assert by_kind["exact_link"][0]["token"].startswith("https://github.com/x/y/pull/")
    mixed = by_kind["mixed_pr"][0]
    assert mixed["question"] == f"what does {mixed['token']} change?"
    assert mixed["token"].startswith("Rocket PR #")
    exact_ids = {q["token"] for q in by_kind["exact_cust"]}
    assert not exact_ids & {q["token"] for q in by_kind["mixed_cust"]}  # different customers
    assert {q["sub"] for q in qs} == {"eid_a"}
    other_seed = golden_ids.pick(custs, prs, {"Rocket": "eid_a"}, per_kind=4, seed=99)
    assert other_seed != qs


def test_a_smaller_sample_is_a_prefix_of_each_kind():
    custs, prs = rows()
    big = golden_ids.pick(custs, prs, {"Rocket": "eid_a"}, per_kind=6)
    small = golden_ids.pick(custs, prs, {"Rocket": "eid_a"}, per_kind=3)
    for kind in golden_ids.KINDS:
        assert [q for q in small if q["type"] == kind] == [q for q in big if q["type"] == kind][:3]


def test_rows_nobody_can_ask_about_are_skipped():
    custs, prs = rows()
    assert golden_ids.pick(custs, prs, {"Other": "eid_x"}, per_kind=3) == []
