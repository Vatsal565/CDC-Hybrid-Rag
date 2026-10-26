"""Push evaluation results to the Pushgateway so the Grafana dashboard can show them (Phase 5).

Recall comes from a job that runs and exits, so Prometheus can't scrape it: the job pushes its
numbers under the grouping key `suite`, and a later run of the same suite replaces them. The
gateway keeps them until replaced, so the dashboard also shows when the suite last ran.
Numbers only: no queries, document ids or caller identities.
"""

import time

from common.config import settings

# The names this module pushes: tests/test_metrics.py checks the dashboard and alert rules
# against them (and against what the services export).
PUSHED = {
    "retrieval_recall_at_k",  # mode, k; grouping key: suite
    "retrieval_eval_queries",  # number of queries behind the recall numbers
    "retrieval_eval_timestamp_seconds",  # when the evaluation last ran
}


def push_recall(
    suite: str,
    recall: dict[tuple[str, int], float],
    queries: int,
    url: str | None = None,
) -> None:
    """recall: (mode, k) -> fraction of the suite's queries that found a relevant doc in the
    top k. Raises if the gateway isn't reachable, so a caller can say so."""
    from prometheus_client import CollectorRegistry, Gauge, push_to_gateway

    registry = CollectorRegistry()
    gauge = Gauge(
        "retrieval_recall_at_k",
        "Share of evaluation queries with a relevant document in the top k results",
        ["mode", "k"],
        registry=registry,
    )
    for (mode, k), value in recall.items():
        gauge.labels(mode, str(k)).set(value)
    Gauge("retrieval_eval_queries", "Queries behind the recall numbers", registry=registry).set(
        queries
    )
    Gauge(
        "retrieval_eval_timestamp_seconds", "When the evaluation last ran", registry=registry
    ).set(time.time())
    push_to_gateway(
        url or settings.pushgateway_url,
        job="eval",
        grouping_key={"suite": suite},
        registry=registry,
        timeout=10,
    )
