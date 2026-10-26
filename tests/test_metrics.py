"""The dashboard and the alert rules may only query metrics the code exports (plan Phase 5).

A renamed metric would otherwise leave a panel empty or an alert silent, and nothing fails.
"""

import json
import re
import subprocess
import sys
from pathlib import Path

import pytest
from prometheus_client import REGISTRY

from eval.publish import PUSHED
from services.indexer import dlt, loop, processor, telemetry  # noqa: F401
from services.indexer import metrics as indexer_metrics
from services.query_api import app, llm  # noqa: F401 - importing registers their metrics
from services.query_api import metrics as query_metrics
from services.query_api.health import GateCollector

ROOT = Path(__file__).resolve().parent.parent
DASHBOARD = ROOT / "docker" / "grafana" / "dashboards" / "pipeline.json"
ALERTS = ROOT / "docker" / "prometheus" / "alerts.yml"
OURS = re.compile(r"\b(?:indexer|query|llm|retrieval)_[a-z0-9_]+\b")
SUFFIXES = {
    "counter": ("_total", "_created"),
    "histogram": ("_bucket", "_sum", "_count", "_created"),
    "gauge": ("",),
}


def exported() -> set[str]:
    names = set(PUSHED)
    families = list(REGISTRY.collect())
    families += list(GateCollector(type("G", (), {"status": lambda s: {
        "serving": True, "canary_age_s": {"x": 1.0}}})()).collect())  # fmt: skip
    for family in families:
        for suffix in SUFFIXES.get(family.type, ("",)):
            names.add(family.name + suffix)
    return names


def used(text: str) -> set[str]:
    text = re.sub(r'job=~?\\?"[^"\\]*\\?"', "", text)  # a job name such as query_api isn't a metric
    return set(OURS.findall(text))


@pytest.mark.parametrize("path", [DASHBOARD, ALERTS], ids=lambda p: p.name)
def test_every_metric_the_file_queries_is_exported_by_the_code(path):
    missing = used(path.read_text()) - exported()
    assert not missing, f"{path.name} queries metrics nothing exports: {sorted(missing)}"


def test_the_dashboard_shows_all_four_goals():
    expressions = " ".join(
        t["expr"] for p in json.loads(DASHBOARD.read_text())["panels"] for t in p.get("targets", [])
    )
    for goal, metric in {
        "lag": "indexer_consumer_lag_messages",
        "freshness": "indexer_freshness_seconds_bucket",
        "latency": "query_latency_seconds_bucket",
        "recall": "retrieval_recall_at_k",
    }.items():
        assert metric in expressions, f"no panel for {goal}"


def test_the_committed_dashboard_is_what_the_generator_writes():
    sys.path.insert(0, str(ROOT / "scripts"))
    try:
        from build_dashboard import render
    finally:
        sys.path.pop(0)
    assert DASHBOARD.read_text() == render(), "run `make dashboard` and commit pipeline.json"


def test_metric_labels_never_carry_identities_or_content():
    forbidden = {"tenant", "tenant_id", "user", "sub", "doc_id", "query", "text", "principal"}
    for family in REGISTRY.collect():
        if re.match(r"^(indexer|query|llm|retrieval)_", family.name):
            labels = {k for s in family.samples for k in s.labels}
            assert not labels & forbidden, f"{family.name} has labels {sorted(labels & forbidden)}"
    for name, labelnames in {
        "indexer_consumer_lag_messages": indexer_metrics.LAG,
        "indexer_stage_seconds": indexer_metrics.STAGE_SECONDS,
        "indexer_parked_total": indexer_metrics.PARKED,
        "indexer_events_total": indexer_metrics.EVENTS,
        "query_stage_seconds": query_metrics.STAGE,
    }.items():
        assert not set(labelnames._labelnames) & forbidden, name


def test_each_process_exports_only_its_own_metrics():
    """The services share nothing but this contract: an API that exported the indexer's
    gauges at zero would show a healthy indexer when it is down."""
    probe = (
        "import sys; from prometheus_client import REGISTRY\n"
        "import {mod}\n"
        "names = {{f.name for f in REGISTRY.collect()}}\n"
        "sys.exit(1 if any(n.startswith('{other}') for n in names) else 0)"
    )
    for mod, other in (("services.query_api.app", "indexer_"), ("services.indexer.loop", "query_")):
        done = subprocess.run(
            [sys.executable, "-c", probe.format(mod=mod, other=other)], cwd=ROOT, check=False
        )
        assert done.returncode == 0, f"{mod} registers {other}* metrics"
