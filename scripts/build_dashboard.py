"""Write the Grafana dashboard (plan Phase 5) to docker/grafana/dashboards/pipeline.json.

One dashboard shows the four goals side by side: consumer lag, freshness (commit -> indexed),
query latency and recall, plus the dead-letter and error signals from the Phase 2 reviews.
The JSON is generated so panel positions and datasource ids stay consistent; edit this file and
run `make dashboard`, not the JSON (Grafana loads it read-only). tests/test_metrics.py checks
that every metric a query uses is one the code exports, and that the JSON is up to date.
"""

import json
from pathlib import Path

# 5xx share of requests; `or vector(0)` so a healthy API (no 5xx series yet) reads 0, not no data.
ERROR_RATE = (
    '(sum(rate(query_requests_total{status=~"5.."}[5m])) or vector(0))'
    " / sum(rate(query_requests_total[5m]))"
)
OUT = Path(__file__).resolve().parent.parent / "docker" / "grafana" / "dashboards" / "pipeline.json"
DS = {"type": "prometheus", "uid": "prometheus"}
COLORS = {"green": "green", "yellow": "yellow", "red": "red"}


def quantile(q: float, metric: str, by: str = "", window: str = "5m", select: str = "") -> str:
    group = f"le, {by}" if by else "le"
    # With no observations in the window the quantile is NaN; the guard turns that into "no data".
    return (
        f"histogram_quantile({q}, sum by ({group}) (rate({metric}_bucket{select}[{window}]))) "
        f"and on() (sum(rate({metric}_count{select}[{window}])) > 0)"
    )


def steps(*pairs: tuple[str, float | None]) -> dict:
    return {
        "mode": "absolute",
        "steps": [{"color": c, "value": v} for c, v in pairs],
    }


class Board:
    def __init__(self):
        self.panels: list[dict] = []
        self.next_id = 1
        self.y = 0

    def _base(self, kind: str, title: str, x: int, w: int, h: int, description: str = "") -> dict:
        panel = {
            "id": self.next_id,
            "type": kind,
            "title": title,
            "description": description,
            "datasource": DS,
            "gridPos": {"x": x, "y": self.y, "w": w, "h": h},
        }
        self.next_id += 1
        return panel

    def row(self, title: str) -> None:
        self.panels.append(
            {
                "id": self.next_id,
                "type": "row",
                "title": title,
                "collapsed": False,
                "gridPos": {"x": 0, "y": self.y, "w": 24, "h": 1},
                "panels": [],
            }
        )
        self.next_id += 1
        self.y += 1

    def advance(self, h: int) -> None:
        self.y += h

    @staticmethod
    def targets(queries: list[tuple[str, str]], instant: bool = False) -> list[dict]:
        return [
            {
                "refId": chr(ord("A") + i),
                "datasource": DS,
                "expr": expr,
                "legendFormat": legend,
                "instant": instant,
                "range": not instant,
            }
            for i, (expr, legend) in enumerate(queries)
        ]

    def stat(self, title, expr, x, w=4, h=4, unit="short", thresholds=None, mappings=None, **kw):
        p = self._base("stat", title, x, w, h, kw.get("description", ""))
        p["targets"] = self.targets([(expr, kw.get("legend", ""))], instant=True)
        p["fieldConfig"] = {
            "defaults": {
                "unit": unit,
                "decimals": kw.get("decimals"),
                "thresholds": thresholds or steps(("green", None)),
                "mappings": mappings or [],
                "noValue": kw.get("no_value", "no data"),
            },
            "overrides": [],
        }
        p["options"] = {
            "colorMode": "background",
            "graphMode": "none",
            "textMode": "value",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        }
        self.panels.append(p)

    def series(
        self,
        title,
        queries,
        x,
        w,
        h=8,
        unit="short",
        threshold=None,
        stack=False,
        soft_max=None,
        **kw,
    ) -> None:
        """A time series. `threshold` draws a dashed red line at that value."""
        p = self._base("timeseries", title, x, w, h, kw.get("description", ""))
        p["targets"] = self.targets(queries)
        defaults = {
            "unit": unit,
            "min": 0,
            "noValue": kw.get("no_value", "no data"),
            "custom": {
                "lineWidth": 2,
                "fillOpacity": 12 if stack else 0,
                "showPoints": "never",
                "spanNulls": False,
                "stacking": {"mode": "normal" if stack else "none"},
                "thresholdsStyle": {"mode": "line" if threshold is not None else "off"},
                # an all-zero series would otherwise get a 0-100 axis (10000% as a ratio)
                **({"axisSoftMax": soft_max} if soft_max is not None else {}),
            },
            "thresholds": steps(("green", None), ("red", threshold))
            if threshold is not None
            else steps(("green", None)),
        }
        p["fieldConfig"] = {"defaults": defaults, "overrides": []}
        p["options"] = {
            "legend": {"displayMode": "list", "placement": "bottom", "showLegend": True},
            "tooltip": {"mode": "multi", "sort": "desc"},
        }
        self.panels.append(p)

    def text(self, title, markdown, x, w, h=8) -> None:
        p = self._base("text", title, x, w, h)
        del p["datasource"]
        p["options"] = {"mode": "markdown", "content": markdown}
        self.panels.append(p)

    def bars(self, title, expr, legend, x, w, h=8, **kw) -> None:
        p = self._base("bargauge", title, x, w, h, kw.get("description", ""))
        p["targets"] = self.targets([(expr, legend)], instant=True)
        p["fieldConfig"] = {
            "defaults": {
                "unit": "percentunit",
                "min": 0,
                "max": 1,
                "thresholds": steps(("red", None), ("yellow", 0.75), ("green", 0.9)),
                "noValue": "no evaluation has been pushed yet (make search-check ARGS=--push)",
            },
            "overrides": [],
        }
        p["options"] = {
            "displayMode": "gradient",
            "orientation": "horizontal",
            "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
            "showUnfilled": True,
        }
        self.panels.append(p)

    def dashboard(self) -> dict:
        return {
            "uid": "cdc-hybrid-rag",
            "title": "CDC hybrid RAG - lag, freshness, latency, recall",
            "tags": ["cdc-hybrid-rag"],
            "timezone": "browser",
            "schemaVersion": 39,
            "version": 1,
            "editable": False,
            "refresh": "5s",
            "time": {"from": "now-30m", "to": "now"},
            "panels": self.panels,
        }


def build() -> dict:
    b = Board()
    LAT = "query_latency_seconds"
    FRESH = "indexer_freshness_seconds"

    b.row("At a glance")
    b.stat(
        "Query gate",
        "min(query_gate_serving) or vector(0)",
        0,
        thresholds=steps(("red", None), ("green", 1)),
        mappings=[
            {
                "type": "value",
                "options": {
                    "0": {"text": "REFUSING", "color": "red"},
                    "1": {"text": "SERVING", "color": "green"},
                },
            }
        ],
        description="Whether /search and /answer are being served: the canary must be fresh in both stores.",
    )
    b.stat(
        "Consumer lag",
        "sum(indexer_consumer_lag_messages)",
        4,
        unit="short",
        thresholds=steps(("green", None), ("yellow", 100), ("red", 500)),
        description="CDC messages the indexer has not committed yet.",
    )
    b.stat(
        "Freshness p95",
        quantile(0.95, FRESH),
        8,
        unit="s",
        decimals=2,
        thresholds=steps(("green", None), ("red", 5)),
        description="Commit in Postgres -> written to both stores. Goal: p95 under 5s.",
    )
    b.stat(
        "Search p95",
        quantile(0.95, LAT, select='{endpoint="search"}'),
        12,
        unit="s",
        decimals=3,
        thresholds=steps(("green", None), ("yellow", 1), ("red", 2)),
    )
    b.stat(
        "Hybrid recall@10 (golden set)",
        'max(retrieval_recall_at_k{suite="golden", mode="hybrid", k="10"})',
        16,
        unit="percentunit",
        thresholds=steps(("red", None), ("yellow", 0.75), ("green", 0.9)),
        # nothing pushed yet is not a bad recall: show it in neutral grey, not threshold red
        mappings=[
            {
                "type": "special",
                "options": {
                    "match": "null",
                    "result": {"text": "not evaluated yet", "color": "text"},
                },
            }
        ],
        description="Share of the 815 HERB questions with a relevant document in the top 10 "
        "(python -m eval.recall --push).",
    )
    b.stat(
        "Parked, not replayed",
        "max(indexer_dlt_pending_records)",
        20,
        thresholds=steps(("green", None), ("red", 1)),
        description="Events in the dead-letter topic. Each is a hidden doc or an unapplied change.",
    )
    b.advance(4)

    b.row("Dead-letter topic and reliability")
    b.stat(
        "Parked, not replayed",
        "max(indexer_dlt_pending_records)",
        0,
        thresholds=steps(("green", None), ("red", 1)),
        description="Records in the dead-letter topic past the replayer's committed offset.",
    )
    b.stat(
        "Parked (last hour)",
        "sum(increase(indexer_parked_total[1h])) or vector(0)",
        4,
        decimals=0,
        thresholds=steps(("green", None), ("red", 1)),
        description="Events the indexer parked in the last hour (counts restart with the indexer).",
    )
    b.stat(
        "Docs hidden (last hour)",
        'sum(increase(indexer_parked_total{hidden="true"}[1h])) or vector(0)',
        8,
        decimals=0,
        thresholds=steps(("green", None), ("red", 1)),
        description="Parked events whose document was removed from both stores until a replay or a newer change.",
    )
    b.stat(
        "Retries (last hour)",
        "sum(increase(indexer_retries_total[1h])) or vector(0)",
        12,
        decimals=0,
        thresholds=steps(("green", None), ("yellow", 1), ("red", 10)),
        description="Batch or commit retries during store, Kafka or registry outages.",
    )
    b.stat(
        "Paused now",
        "max(indexer_paused_seconds)",
        16,
        unit="s",
        decimals=0,
        thresholds=steps(("green", None), ("yellow", 1), ("red", 30)),
        description="How long the indexer has been paused by an outage. Past 30s an ACL change may be late.",
    )
    b.stat(
        "Services up",
        'min(up{job=~"indexer|query_api"}) or vector(0)',
        20,
        thresholds=steps(("red", None), ("green", 1)),
        mappings=[
            {
                "type": "value",
                "options": {
                    "0": {"text": "DOWN", "color": "red"},
                    "1": {"text": "UP", "color": "green"},
                },
            }
        ],
        description="Whether Prometheus can scrape both the indexer and the query API.",
    )
    b.advance(4)
    b.series(
        "Parked events by reason (since the indexer started)",
        [("sum by (reason) (indexer_parked_reasons_total)", "{{reason}}")],
        0,
        8,
        stack=True,
        description="Running count by the error's type (never its message); resets when the indexer restarts.",
        no_value="nothing parked",
    )
    b.series(
        "Parked records waiting for a replay",
        [("max(indexer_dlt_pending_records)", "pending")],
        8,
        8,
        threshold=1,
        description="Drops to 0 once `make dlt-replay` has replayed them.",
    )
    b.text(
        "What to do about a parked event",
        "**Each parked event is a hidden document or a change that was not applied.**\n\n"
        "1. `make dlt-list` shows every parked event: document, error, whether it is hidden.\n"
        "2. Fix the cause (data, code or config).\n"
        "3. `make dlt-replay` sends them back; the indexer applies what is still newer.\n\n"
        "The topic holds full row images, so this dashboard shows counts and error types only.",
        16,
        8,
    )
    b.advance(8)

    b.row("Lag")
    b.series(
        "Consumer lag by partition",
        [("indexer_consumer_lag_messages", "partition {{partition}}")],
        0,
        8,
        description="Messages produced to the CDC topic but not yet committed by the indexer.",
    )
    b.series(
        "Events per second",
        [("sum by (result) (rate(indexer_events_total[1m]))", "{{result}}")],
        8,
        8,
        stack=True,
        description="applied = written; skipped = stale or duplicate (the version check).",
    )
    b.series(
        "Write throughput",
        [
            ("rate(indexer_chunks_total[1m])", "chunks/s"),
            ("rate(indexer_deletes_total[1m])", "deletes/s"),
        ],
        16,
        8,
        stack=True,
        description="Chunks written to both stores and documents deleted.",
    )
    b.advance(8)

    b.row("Freshness")
    b.series(
        "Commit -> indexed",
        [
            (quantile(0.50, FRESH), "p50"),
            (quantile(0.95, FRESH), "p95"),
            (quantile(0.99, FRESH), "p99"),
        ],
        0,
        12,
        unit="s",
        threshold=5,
        description="Excludes snapshot reads and DLT replays. The line is the 5s goal.",
    )
    b.series(
        "Canary age per store",
        [("query_canary_age_seconds", "{{store}}")],
        12,
        12,
        unit="s",
        threshold=30,
        description="The canary row's age in each store. The API refuses to serve past the 30s revocation SLA.",
    )
    b.advance(8)

    b.row("Latency")
    b.series(
        "Request latency",
        [
            (quantile(0.50, LAT, by="endpoint, mode"), "p50 {{endpoint}} {{mode}}"),
            (quantile(0.95, LAT, by="endpoint, mode"), "p95 {{endpoint}} {{mode}}"),
        ],
        0,
        8,
        unit="s",
        description="/answer includes the LLM call, so it is slower than /search by design.",
    )
    b.series(
        "Query stages p95",
        [(quantile(0.95, "query_stage_seconds", by="stage"), "{{stage}}")],
        8,
        8,
        unit="s",
        description="gate, embed, bm25, vector, recheck, rerank, llm (to the first token when streaming).",
    )
    b.series(
        "Indexer write stages p95",
        [(quantile(0.95, "indexer_stage_seconds", by="stage"), "{{stage}}")],
        16,
        8,
        unit="s",
        description="Per batch: embed, opensearch, qdrant, versions.",
    )
    b.advance(8)

    b.row("Recall")
    b.bars(
        "Recall@k by suite and mode",
        "retrieval_recall_at_k",
        "{{suite}} {{mode}} @{{k}}",
        0,
        14,
        h=12,
        description="Share of evaluation queries with a relevant doc in the top k. "
        "suite=golden: every answerable HERB question (make recall); "
        "suite=search_check: the 12 fixed queries of make search-check.",
    )
    b.stat(
        "Last evaluation",
        "time() - retrieval_eval_timestamp_seconds",
        14,
        w=5,
        h=12,
        unit="s",
        legend="{{suite}}",
        decimals=0,
        thresholds=steps(("green", None), ("yellow", 86400), ("red", 604800)),
        description="Time since each suite last pushed its numbers.",
    )
    b.stat(
        "Queries evaluated",
        "retrieval_eval_queries",
        19,
        w=5,
        h=12,
        legend="{{suite}}",
        thresholds=steps(("green", None)),
    )
    b.advance(12)

    b.row("Errors and dependencies")
    b.series(
        "Query error rate",
        [
            (
                ERROR_RATE,
                "5xx share",
            )
        ],
        0,
        8,
        unit="percentunit",
        soft_max=0.1,
        description="503 includes the health gate refusing; 429 (every LLM rate limited) is not an error here.",
    )
    b.series(
        "LLM calls",
        [("sum by (model, outcome) (rate(llm_calls_total[5m]))", "{{model}} {{outcome}}")],
        8,
        8,
        unit="ops",
        stack=True,
        description="ok / rate_limited / unavailable per model in the fallback chain.",
    )
    b.series(
        "Indexer paused and retries",
        [
            ("max(indexer_paused_seconds)", "paused for (s)"),
            ("increase(indexer_retries_total[1m])", "retries in 1m"),
        ],
        16,
        8,
        threshold=30,
        description="Paused past the 30s revocation SLA is an alert.",
    )
    b.advance(8)
    return b.dashboard()


def render() -> str:
    return json.dumps(build(), indent=2) + "\n"


if __name__ == "__main__":
    OUT.write_text(render())
    print(f"wrote {OUT.relative_to(OUT.parents[3])}")
