"""The indexer's Prometheus metrics, served on INDEXER_METRICS_PORT (plan Phase 5).

The names are a contract: the Grafana dashboard (docker/grafana/dashboards) and the alert
rules (docker/prometheus/alerts.yml) query them, and tests/test_metrics.py fails if either
mentions a metric nothing exports. Labels are low-cardinality and content-free: never a
tenant, user, document id, query or row content. Kept apart from the query API's metrics
(services/query_api/metrics.py) so each process exports only its own.
"""

from prometheus_client import Counter, Gauge, Histogram

# Commit in Postgres -> written to both stores, per event. Excludes snapshot reads and DLT
# replays, whose timestamps aren't the time of the change. A change is searchable up to ~1s
# later still (OpenSearch's refresh interval).
FRESHNESS = Histogram(
    "indexer_freshness_seconds",
    "Seconds from the commit in Postgres until the change was written to both stores",
    buckets=(0.1, 0.25, 0.5, 1, 2, 3, 5, 10, 30, 60, 300, 1800),
)
LAG = Gauge(
    "indexer_consumer_lag_messages",
    "CDC messages produced but not yet committed by the indexer",
    ["partition"],
)
EVENTS = Counter(
    "indexer_events_total",
    "Change events by result: applied, or skipped as stale/duplicate (version check)",
    ["result"],
)
DELETES = Counter("indexer_deletes_total", "Applied events that were deletes (op=d)")
CHUNKS = Counter("indexer_chunks_total", "Chunks written to the stores")
BATCH_SECONDS = Histogram(
    "indexer_batch_seconds",
    "Seconds to apply and commit one batch",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60),
)
STAGE_SECONDS = Histogram(
    "indexer_stage_seconds",
    "Seconds per write-path stage of a batch: embed, opensearch, qdrant, versions",
    ["stage"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30),
)
PARKED = Counter(
    "indexer_parked_total",
    "Events sent to the dead-letter topic; hidden=true: the doc was removed from the stores",
    ["hidden"],
)
PARKED_REASONS = Counter(
    "indexer_parked_reasons_total",
    "Parked events by the error's type (never its message)",
    ["reason"],
)
DLT_PENDING = Gauge(
    "indexer_dlt_pending_records",
    "Parked records not yet replayed (past the dlt-replayer group's committed offset)",
)
RETRIES = Counter("indexer_retries_total", "Retries of a batch or commit during an outage")
PAUSED = Gauge(
    "indexer_paused_seconds",
    "How long the indexer has been paused by an outage right now (0 when running)",
)

# A counter that first appears with the value 1 has no earlier sample, so Prometheus's
# increase() reports 0 for it and an alert on "any parked event" would miss the first one
# (found by scripts/alerts_drill.py). Start every series the alerts use at 0.
for _hidden in ("true", "false"):
    PARKED.labels(_hidden)
for _result in ("applied", "skipped"):
    EVENTS.labels(_result)
