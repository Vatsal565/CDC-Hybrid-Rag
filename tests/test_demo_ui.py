"""The demo console's own logic: readers and examples, metrics parsing, and the request
boundary (unknown readers, no Postgres, non-loopback callers). No stack needed."""

import json

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from eval.directory import Person
from services.demo_ui.app import Reader, create_app, featured, parse_metrics

SECRET = "s" * 40


def herb(tmp_path):
    (tmp_path / "metadata").mkdir()
    (tmp_path / "products").mkdir()
    employees = {"eid_a": {"org": "acme"}, "eid_b": {"org": "acme"}, "eid_c": {"org": "globex"}}
    (tmp_path / "metadata" / "employee.json").write_text(json.dumps(employees))
    product = {
        "team": ["eid_a", "eid_b"],
        "answerable_questions": [
            {"question": "Who wrote the spec?", "type": "person"},
            {"question": "What does Rocket add?", "type": "content"},
        ],
        "prs": [{"number": 12, "title": "Add launch checks"}],
    }
    (tmp_path / "products" / "Rocket.json").write_text(json.dumps(product))
    return tmp_path


def test_featured_readers_get_content_questions_and_pr_titles(tmp_path):
    people = {
        "eid_a": Person("eid_a", "acme", ("Rocket",)),
        "eid_c": Person("eid_c", "globex", ("Other",)),
    }
    readers = featured(people, herb(tmp_path))
    assert set(readers) == {"eid_a", "eid_c"}
    assert readers["eid_a"].ask == ["What does Rocket add?"]  # content questions only
    assert readers["eid_a"].search[0] == "Add launch checks"
    assert readers["eid_c"].ask == [] and readers["eid_c"].search == []  # no product file


def test_parse_metrics_reads_request_and_llm_counters():
    lines = [
        "# HELP query_requests_total Query API requests",
        'query_requests_total{endpoint="search",mode="hybrid",status="200"} 12.0',
        'query_requests_total_created{endpoint="search",mode="hybrid",status="200"} 1.7e9',
        'llm_calls_total{model="groq/openai/gpt-oss-120b",outcome="ok"} 3.0',
        'query_latency_seconds_bucket{endpoint="search",mode="hybrid",le="0.1"} 9.0',
    ]
    got = parse_metrics("\n".join(lines))
    assert got["requests"] == [
        {"endpoint": "search", "mode": "hybrid", "status": "200", "count": 12}
    ]
    assert got["llm"] == [{"model": "groq/openai/gpt-oss-120b", "outcome": "ok", "count": 3}]


def client(loopback_only=False):
    readers = {
        "eid_a": Reader(Person("eid_a", "acme", ("Rocket",)), ["q?"], ["CUST-0001"]),
        "eid_c": Reader(Person("eid_c", "globex", ("Other",)), [], []),
    }
    app = create_app(readers, "eid_a", SECRET, pool=None, loopback_only=loopback_only)
    return TestClient(app)


def test_people_lists_readers_by_tenant_without_secrets():
    body = client().get("/api/people").json()
    assert body["default"] == "eid_a"
    assert [t["tenant"] for t in body["tenants"]] == ["acme", "globex"]
    assert body["tenants"][0]["readers"][0] == {
        "sub": "eid_a",
        "groups": ["Rocket"],
        "ask": ["q?"],
        "search": ["CUST-0001"],
    }
    assert SECRET not in json.dumps(body)


def test_unknown_reader_is_404_before_any_api_call():
    c = client()
    assert c.post("/api/search", json={"reader": "eid_zz", "query": "x"}).status_code == 404
    assert c.post("/api/answer", json={"reader": "eid_zz", "query": "x"}).status_code == 404


def test_identity_fields_in_the_body_are_rejected():
    r = client().post("/api/search", json={"reader": "eid_a", "query": "x", "tenant": "globex"})
    assert r.status_code == 422


def test_live_change_needs_postgres_and_only_touches_its_own_notes():
    c = client()
    assert c.post("/api/live/note", json={"reader": "eid_a", "text": "hi"}).status_code == 503
    assert c.get("/api/live/7/state").status_code == 404  # not written by this console
    assert c.post("/api/live/7/acl", json={"action": "revoke"}).status_code == 404
    assert c.delete("/api/live/7").status_code == 404


def test_non_loopback_callers_are_refused():
    # TestClient connects as host "testclient", which is not a loopback address.
    assert client(loopback_only=True).get("/api/people").status_code == 403
