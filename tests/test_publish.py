import pytest

from eval import publish


def test_recall_is_pushed_under_the_suite_with_the_run_time(monkeypatch):
    pushed = {}

    def fake_push(url, job, grouping_key, registry, timeout):
        pushed.update(url=url, job=job, key=grouping_key)
        pushed["samples"] = {
            (s.name, tuple(sorted(s.labels.items()))): s.value
            for family in registry.collect()
            for s in family.samples
        }

    monkeypatch.setattr("prometheus_client.push_to_gateway", fake_push)
    publish.push_recall(
        "search_check",
        {("hybrid", 10): 11 / 12, ("bm25", 10): 0.5},
        queries=12,
        url="http://gw:9091",
    )
    assert pushed["url"] == "http://gw:9091"
    assert (pushed["job"], pushed["key"]) == ("eval", {"suite": "search_check"})
    samples = pushed["samples"]
    assert samples[("retrieval_recall_at_k", (("k", "10"), ("mode", "hybrid")))] == pytest.approx(
        11 / 12
    )
    assert samples[("retrieval_eval_queries", ())] == 12
    assert samples[("retrieval_eval_timestamp_seconds", ())] > 1_700_000_000
    assert {name for name, _ in samples} <= {
        "retrieval_recall_at_k",
        "retrieval_eval_queries",
        "retrieval_eval_timestamp_seconds",
    }


def test_an_unreachable_gateway_raises_so_the_caller_can_say_so():
    with pytest.raises(OSError):
        publish.push_recall("s", {("hybrid", 10): 1.0}, 1, url="http://127.0.0.1:9")
