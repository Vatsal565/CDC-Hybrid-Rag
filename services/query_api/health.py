"""Indexer-health gate: serve only while both stores are provably fresh.

When the indexer is stopped, paused by an outage or parking events, changes stop reaching one
or both stores, and an ACL revocation would not take effect. The canary row
(services/canary) is updated every few seconds; each check measures its age in every store
on Postgres's clock. If any copy is older than the revocation SLA, any store or Postgres is
unreachable, or `tenant_id`/`acl` aren't keyword fields, searches get a 503 in every mode:
a bm25-only search during a Qdrant outage is refused too, since the paused indexer keeps
OpenSearch from moving on as well.

Probes run at most once per `ttl_s` (results, good or bad, are reused until then); field
checks at most every `fields_every_s`.
"""

import logging
import threading
import time
from collections.abc import Callable
from datetime import datetime
from typing import Protocol

from prometheus_client.core import GaugeMetricFamily

from services.query_api.retrieval import StoreUnavailable

log = logging.getLogger("query_api")

FUTURE_TOLERANCE_S = 2.0  # a canary dated later than this can't vouch for anything


class Probed(Protocol):
    def check_fields(self) -> None: ...
    def canary_updated_at(self) -> datetime | None: ...


class Gate:
    def __init__(
        self,
        stores: dict[str, Probed],
        now: Callable[[], datetime],
        sla_s: float,
        ttl_s: float = 1.0,
        fields_every_s: float = 30.0,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.stores, self.now, self.sla_s = stores, now, sla_s
        self.ttl_s, self.fields_every_s, self.monotonic = ttl_s, fields_every_s, monotonic
        self.lock = threading.Lock()
        self.probed_at: float | None = None
        self.fields_at: float | None = None
        self.reason: str | None = "not checked yet"
        self.ages: dict[str, float] = {}

    def check(self) -> None:
        """Raise StoreUnavailable (a 503) unless every store is fresh."""
        with self.lock:
            t = self.monotonic()
            if self.probed_at is None or t - self.probed_at >= self.ttl_s:
                self.reason = self._probe(t)
                self.probed_at = t
            if self.reason:
                raise StoreUnavailable(self.reason)

    def status(self) -> dict:
        try:
            self.check()
        except StoreUnavailable:
            pass
        with self.lock:
            return {
                "serving": self.reason is None,
                "reason": self.reason,
                "canary_age_s": {name: round(age, 1) for name, age in self.ages.items()},
                "revocation_sla_s": self.sla_s,
            }

    def _probe(self, t: float) -> str | None:
        self.ages = {}
        try:
            if self.fields_at is None or t - self.fields_at >= self.fields_every_s:
                for store in self.stores.values():
                    store.check_fields()
                self.fields_at = t
            now = self.now()
            for name, store in self.stores.items():
                at = store.canary_updated_at()
                if at is None:
                    return f"{name}: no canary row indexed; run `make canary` and `make indexer`"
                self.ages[name] = (now - at).total_seconds()
        except StoreUnavailable as exc:
            return str(exc)
        future = [name for name, age in self.ages.items() if age < -FUTURE_TOLERANCE_S]
        if future:
            return f"canary dated in the future in {', '.join(future)}; check the canary row"
        stale = {name: age for name, age in self.ages.items() if age > self.sla_s}
        if stale:
            ages = ", ".join(f"{name} {age:.0f}s" for name, age in stale.items())
            return (
                f"index behind: canary age {ages} exceeds the {self.sla_s:.0f}s revocation SLA; "
                "check `make indexer` and `make canary`"
            )
        return None


class GateCollector:
    """The gate's view as metrics, probed when Prometheus scrapes (the gate reuses a probe for
    `ttl_s`, so this costs one probe per scrape and stays live with no traffic):
    `query_canary_age_seconds{store}` and `query_gate_serving` (1 = serving, 0 = refusing)."""

    def __init__(self, gate: Gate):
        self.gate = gate

    def collect(self):
        age = GaugeMetricFamily(
            "query_canary_age_seconds",
            "Age of the canary row in each store, on Postgres's clock (the freshness probe)",
            labels=["store"],
        )
        serving = GaugeMetricFamily(
            "query_gate_serving",
            "1 while the health gate lets searches through, 0 while it refuses",
        )
        try:
            state = self.gate.status()
        except Exception as exc:  # noqa: BLE001 - a broken probe must not break /metrics
            log.warning("gate metrics unavailable: %s", type(exc).__name__)
            state = {"serving": False, "canary_age_s": {}}
        for store, seconds in state["canary_age_s"].items():
            age.add_metric([store], seconds)
        serving.add_metric([], 1.0 if state["serving"] else 0.0)
        yield age
        yield serving
