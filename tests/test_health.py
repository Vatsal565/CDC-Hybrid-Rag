from datetime import UTC, datetime, timedelta

import pytest

from services.query_api.health import Gate
from services.query_api.retrieval import StoreUnavailable

NOW = datetime(2026, 10, 13, 12, 0, tzinfo=UTC)


class Store:
    def __init__(self, age_s=5.0, fields_ok=True, down=False, empty=False):
        self.age_s, self.fields_ok, self.down, self.empty = age_s, fields_ok, down, empty
        self.field_checks = self.probes = 0

    def check_fields(self):
        self.field_checks += 1
        if not self.fields_ok:
            raise StoreUnavailable("opensearch: chunks.acl is 'text', not keyword")

    def canary_updated_at(self):
        self.probes += 1
        if self.down:
            raise StoreUnavailable("qdrant: ResponseHandlingException")
        return None if self.empty else NOW - timedelta(seconds=self.age_s)


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def gate(**stores):
    clock = Clock()
    stores = {"opensearch": Store(), "qdrant": Store()} | stores
    return Gate(stores, lambda: NOW, sla_s=30, monotonic=clock), stores, clock


def test_fresh_stores_serve():
    g, *_ = gate()
    g.check()
    assert g.status() == {
        "serving": True,
        "reason": None,
        "canary_age_s": {"opensearch": 5.0, "qdrant": 5.0},
        "revocation_sla_s": 30,
    }


@pytest.mark.parametrize(
    "store, match",
    [
        (Store(age_s=31), "qdrant 31s exceeds the 30s"),
        (Store(down=True), "qdrant: ResponseHandlingException"),
        (Store(empty=True), "no canary row"),
        (Store(fields_ok=False), "not keyword"),
    ],
)
def test_any_unhealthy_store_closes_the_gate(store, match):
    g, *_ = gate(qdrant=store)
    with pytest.raises(StoreUnavailable, match=match):
        g.check()
    assert g.status()["serving"] is False


def test_a_canary_from_the_future_closes_the_gate():
    g, *_ = gate(opensearch=Store(age_s=-60))
    with pytest.raises(StoreUnavailable, match="future"):
        g.check()
    g, *_ = gate(opensearch=Store(age_s=-1))  # within clock tolerance
    g.check()


def test_postgres_clock_unreachable_closes_the_gate():
    def no_clock():
        raise StoreUnavailable("postgres: OperationalError")

    g = Gate({"opensearch": Store()}, no_clock, sla_s=30)
    with pytest.raises(StoreUnavailable, match="postgres"):
        g.check()


def test_probes_are_reused_within_the_ttl_and_fields_checked_less_often():
    g, stores, clock = gate()
    g.check()
    g.check()
    assert stores["opensearch"].probes == 1
    clock.t = 1.0
    g.check()
    assert stores["opensearch"].probes == 2
    assert stores["opensearch"].field_checks == 1
    clock.t = 31.0
    g.check()
    assert stores["opensearch"].field_checks == 2


def test_the_gate_reopens_once_the_store_catches_up():
    g, stores, clock = gate(qdrant=Store(age_s=45))
    with pytest.raises(StoreUnavailable):
        g.check()
    stores["qdrant"].age_s = 3
    clock.t = 1.0
    g.check()


def test_failed_field_checks_are_retried_on_the_next_probe():
    g, stores, clock = gate(opensearch=Store(fields_ok=False))
    with pytest.raises(StoreUnavailable):
        g.check()
    stores["opensearch"].fields_ok = True
    clock.t = 1.0
    g.check()
