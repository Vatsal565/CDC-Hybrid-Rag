"""The query API's Prometheus metrics, served on /metrics (plan Phase 5).

Same contract as services/indexer/metrics.py: names are queried by the dashboard and the alert
rules, labels never carry a tenant, user, document id or query. The request counters and
latency histogram live in app.py, the LLM call counter in llm.py, and the gate's canary-age and
serving gauges are produced by health.GateCollector.
"""

from prometheus_client import Counter, Histogram

STAGE = Histogram(
    "query_stage_seconds",
    "Seconds per query stage: gate, embed, bm25, vector, recheck, rerank, llm "
    "(llm: until the model's answer, or its first token when streaming)",
    ["stage"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
RECHECK_DROPPED = Counter(
    "query_recheck_dropped_total",
    "Documents the index offered that Postgres says the caller can't see (index out of date)",
)
