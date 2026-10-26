"""Query-side metrics: stage timings, index/Postgres disagreement, and the gate's view."""

from datetime import UTC, datetime, timedelta

from prometheus_client import REGISTRY

from services.query_api.health import Gate, GateCollector
from tests.test_search import CALLER, service
from tests.test_telemetry import Counted

NOW = datetime(2026, 10, 13, 12, 0, tzinfo=UTC)


def stages(*names):
    return {n: Counted("query_stage_seconds_count", stage=n) for n in names}


def test_a_hybrid_search_times_each_stage_once():
    seen = stages("gate", "embed", "bm25", "vector", "recheck")
    svc, *_ = service()
    svc.search(CALLER, "q", "hybrid", k=5)
    assert {n: c.now() for n, c in seen.items()} == dict.fromkeys(seen, 1)


def test_a_bm25_search_does_not_embed_or_touch_the_vector_store():
    seen = stages("embed", "bm25", "vector")
    svc, *_ = service()
    svc.search(CALLER, "q", "bm25", k=5)
    assert {n: c.now() for n, c in seen.items()} == {"embed": 0, "bm25": 1, "vector": 0}


def test_documents_postgres_rejects_are_counted():
    dropped = Counted("query_recheck_dropped_total")
    svc, *_ = service(allowed=(2, 4))  # the index offers 1, 2, 3, 4
    svc.search(CALLER, "q", "hybrid", k=10)
    assert dropped.now() == 2


class Store:
    def __init__(self, age_s):
        self.age_s = age_s

    def check_fields(self):
        pass

    def canary_updated_at(self):
        return NOW - timedelta(seconds=self.age_s)


def collected(gate):
    out = {}
    for family in GateCollector(gate).collect():
        for sample in family.samples:
            out[(sample.name, tuple(sorted(sample.labels.items())))] = sample.value
    return out


def test_the_gate_reports_canary_age_per_store_and_whether_it_is_serving():
    gate = Gate({"opensearch": Store(3), "qdrant": Store(40)}, lambda: NOW, sla_s=30)
    got = collected(gate)
    assert got[("query_canary_age_seconds", (("store", "opensearch"),))] == 3
    assert got[("query_canary_age_seconds", (("store", "qdrant"),))] == 40
    assert got[("query_gate_serving", ())] == 0  # qdrant is past the SLA


def test_a_healthy_gate_serves():
    gate = Gate({"opensearch": Store(1), "qdrant": Store(2)}, lambda: NOW, sla_s=30)
    assert collected(gate)[("query_gate_serving", ())] == 1


def test_a_broken_probe_reports_not_serving_instead_of_breaking_metrics():
    class Broken:
        def status(self):
            raise RuntimeError("boom")

    assert collected(Broken())[("query_gate_serving", ())] == 0


def test_the_gate_collector_is_not_registered_until_the_api_is_built():
    assert REGISTRY.get_sample_value("query_gate_serving") is None
