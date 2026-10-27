"""make eval's runner: which commands each kind of run uses, and the results table built from
the steps' JSON summaries. No stack needed."""

from argparse import Namespace
from pathlib import Path

from eval import run


def args(**kw):
    return Namespace(**({"quick": False, "full": False, "push": False, "answers": 10} | kw))


def scores(hit10: float) -> dict:
    return {m: {"hit@5": 0.6, "hit@10": hit10, "hit@20": 0.9, "mrr": 0.5} for m in run.MODES}


RESULTS = {
    "freshness": {
        "ok": True,
        "rows": 200,
        "rate": 10.0,
        "missing": 0,
        "searchable": {"n": 200, "p50": 0.62, "p95": 0.91, "p99": 1.2, "max": 1.3},
    },
    "recall": {
        "golden": {"all": {"queries": 815, **scores(0.832)}},
        "ids": {"exact": {"queries": 75, **scores(0.7)}, "mixed": {"queries": 50, **scores(0.8)}},
    },
    "isolation": {
        "ok": True,
        "checks": 20,
        "failed": [],
        "sweep": {"results": 31000, "searches": 2560, "api_leaks": 0, "filter_leaks": 0},
        "answers": {"asked": 10, "judged": 9, "passages": 45, "leaks": 0, "skipped": 1},
    },
    "dlq": {"ok": True, "checks": 21, "passed": 21, "failed": [], "outages": False},
}


def test_a_standard_run_stops_nothing_and_full_adds_the_outages():
    std = run.commands(args(), Path("/tmp/x"))
    assert "--skip-outages" in std["isolation"]
    assert {"--skip-outages", "--skip-schema-change"} <= set(std["dlq"])
    assert std["recall"][-2:] == ["--json", "/tmp/x/recall.json"]
    full = run.commands(args(full=True), Path("/tmp/x"))
    assert "--skip-outages" not in full["isolation"] + full["dlq"]
    assert "--skip-schema-change" not in full["dlq"]


def test_quick_asks_less_and_push_and_answers_are_passed_on():
    quick = run.commands(args(quick=True, push=True, answers=0), Path("/tmp/x"))
    assert quick["recall"][quick["recall"].index("--limit") + 1] == "5"
    assert "--push" in quick["recall"]
    assert quick["isolation"][quick["isolation"].index("--answers") + 1] == "0"
    assert "--rows" in quick["freshness"]


def test_every_goal_gets_a_verdict_from_its_summary():
    rows = {step: (goal, result) for step, goal, _, _, result in run.verdicts(RESULTS, {})}
    assert rows == {
        "freshness": ("freshness", "PASS"),
        "recall": ("recall@k", "PASS"),
        "isolation": ("tenant isolation", "PASS"),
        "dlq": ("DLQ recovery", "PASS"),
    }


def test_low_recall_failed_checks_and_crashed_steps_show_in_the_verdicts():
    bad = RESULTS | {
        "recall": {"golden": {"all": {"queries": 815, **scores(0.70)}}},
        "isolation": RESULTS["isolation"] | {"ok": False, "failed": ["API: leak"]},
    }
    del bad["dlq"]
    rows = {step: result for step, *_, result in run.verdicts(bad, {"dlq": 1})}
    assert rows["recall"] == "LOW" and rows["isolation"] == "FAIL"
    assert rows["dlq"] == "ERROR (exit 1, no summary)"
    rows = {step: result for step, *_, result in run.verdicts({}, {})}
    assert set(rows.values()) == {"not run"}


def test_the_table_shows_measurements_targets_and_the_recall_classes():
    text = run.render(RESULTS, {}, "Phase 6 evaluation")
    assert "p95 0.91s" in text and "target: p95 commit -> searchable < 5s" in text
    assert "0 leaks in 31,000 results" in text and "45 /answer passages (9/10)" in text
    assert "21/21 checks (scenarios 1-4: DLT)" in text
    for label in ("semantic: HERB (815)", "exact-ID (75)", "mixed (50)"):
        assert label in text
    assert "83.2%" in text
    assert max(len(line) for line in text.splitlines()) <= 110  # fits a terminal
