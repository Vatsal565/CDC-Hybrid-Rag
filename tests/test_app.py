"""The HTTP boundary: identity only from the token, strict request bodies, safe responses."""

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from common.auth import Caller, mint, verify
from services.query_api.app import Deps, create_app
from services.query_api.retrieval import StoreUnavailable
from services.query_api.search import Result

SECRET = "app-test-secret-" + "z" * 60
AUD, ISS = "cdc-hybrid-rag", "cdc-hybrid-rag-dev"
RESULT_FIELDS = {
    "rank",
    "chunk_id",
    "doc_id",
    "title",
    "snippet",
    "source_type",
    "source_id",
    "updated_at",
    "bm25_rank",
    "vector_rank",
}


class FakeSearch:
    def __init__(self, fail=None):
        self.fail, self.calls = fail, []

    def search(self, caller, query, mode, k, since=None, until=None):
        self.calls.append({"caller": caller, "mode": mode, "k": k, "since": since})
        if self.fail:
            raise StoreUnavailable(self.fail)
        return [Result(1, "7:0", 7, "PR #2796", "alerts", "pr", "AG/7", "2024-01-06", 2, None)]


@pytest.fixture
def api():
    search = FakeSearch()
    state = {"serving": True, "reason": None, "canary_age_s": {}, "revocation_sla_s": 30}
    deps = Deps(search, lambda: state, lambda t: verify(t, SECRET, AUD, ISS))
    return TestClient(create_app(deps)), search, state


def bearer(tenant="slack", **claims) -> dict:
    token = mint(claims.pop("sub", "eid_1"), tenant, ["ActionGenie"], SECRET, AUD, ISS, **claims)
    return {"Authorization": f"Bearer {token}"}


def test_search_uses_the_tokens_identity_and_returns_only_display_fields(api):
    client, search, _ = api
    resp = client.post("/search", json={"query": "alerts", "mode": "bm25"}, headers=bearer())
    assert resp.status_code == 200
    assert search.calls[0]["caller"] == Caller("eid_1", "slack", ("ActionGenie",))
    body = resp.json()
    assert body["mode"] == "bm25"
    assert set(body["results"][0]) == RESULT_FIELDS


@pytest.mark.parametrize(
    "headers",
    [
        {},
        {"Authorization": "Bearer"},
        {"Authorization": "Basic ZWlkXzE6cHc="},
        {"Authorization": "Bearer not-a-token"},
    ],
)
def test_missing_or_bad_tokens_are_401_and_reach_nothing(api, headers):
    client, search, _ = api
    resp = client.post("/search", json={"query": "alerts"}, headers=headers)
    assert resp.status_code == 401
    assert resp.headers["www-authenticate"] == "Bearer"
    assert search.calls == []


@pytest.mark.parametrize(
    "token_headers",
    [
        bearer(tenant="__canary__"),
        bearer(sub="group:ActionGenie"),
        bearer(tenant=None),
        bearer(exp=1),
    ],
)
def test_tokens_with_bad_claims_are_401(api, token_headers):
    client, search, _ = api
    assert client.post("/search", json={"query": "a"}, headers=token_headers).status_code == 401
    assert search.calls == []


@pytest.mark.parametrize("field", ["tenant", "tenant_id", "acl", "principals", "groups", "sub"])
def test_identity_fields_in_the_body_are_rejected(api, field):
    client, search, _ = api
    body = {"query": "alerts", field: "tableau"}
    assert client.post("/search", json=body, headers=bearer()).status_code == 422
    assert search.calls == []


def test_tenant_in_query_string_or_headers_is_ignored(api):
    client, search, _ = api
    headers = bearer() | {"X-Tenant-Id": "tableau", "X-Tenant": "tableau"}
    resp = client.post("/search?tenant=tableau", json={"query": "a"}, headers=headers)
    assert resp.status_code == 200
    assert search.calls[0]["caller"].tenant == "slack"


@pytest.mark.parametrize(
    "body",
    [
        {"query": ""},
        {"query": "   "},
        {"query": "x" * 1001},
        {"query": "a", "mode": "keyword"},
        {"query": "a", "k": 0},
        {"query": "a", "k": 51},
        {"query": "a", "since": "2024-01-01T00:00:00"},  # no timezone
        {"query": "a", "since": "2024-02-01T00:00:00Z", "until": "2024-01-01T00:00:00Z"},
    ],
)
def test_bad_requests_are_422(api, body):
    client, search, _ = api
    assert client.post("/search", json=body, headers=bearer()).status_code == 422
    assert search.calls == []


def test_date_window_reaches_the_search(api):
    client, search, _ = api
    body = {"query": "a", "since": "2024-01-01T00:00:00Z"}
    assert client.post("/search", json=body, headers=bearer()).status_code == 200
    assert search.calls[0]["since"].isoformat() == "2024-01-01T00:00:00+00:00"


def test_unavailable_stores_are_503_with_the_reason():
    search = FakeSearch(fail="index behind: canary age qdrant 45s")
    state = {"serving": False, "reason": "x", "canary_age_s": {}, "revocation_sla_s": 30}
    client = TestClient(
        create_app(Deps(search, lambda: state, lambda t: verify(t, SECRET, AUD, ISS)))
    )
    resp = client.post("/search", json={"query": "a"}, headers=bearer())
    assert resp.status_code == 503
    assert "qdrant 45s" in resp.json()["detail"]
    assert client.get("/healthz").status_code == 503


def test_healthz_and_metrics(api):
    client, _, _ = api
    resp = client.get("/healthz")
    assert resp.status_code == 200 and resp.json()["serving"] is True
    client.post("/search", json={"query": "a"}, headers=bearer())
    metrics = client.get("/metrics/")
    assert metrics.status_code == 200
    assert 'query_requests_total{endpoint="search",mode="hybrid",status="200"}' in metrics.text


def test_dev_mode_answers_local_callers_only():
    deps = Deps(FakeSearch(), lambda: {"serving": True}, lambda t: verify(t, SECRET, AUD, ISS))
    remote = TestClient(create_app(deps, loopback_only=True))  # client host "testclient"
    assert remote.post("/search", json={"query": "a"}, headers=bearer()).status_code == 403
    assert remote.get("/healthz").status_code == 403
    local = TestClient(create_app(deps, loopback_only=True), client=("127.0.0.1", 50000))
    assert local.post("/search", json={"query": "a"}, headers=bearer()).status_code == 200


def test_unexpected_errors_are_counted_as_500():
    class Broken(FakeSearch):
        def search(self, *a, **kw):
            raise RuntimeError("bug")

    deps = Deps(Broken(), lambda: {"serving": True}, lambda t: verify(t, SECRET, AUD, ISS))
    client = TestClient(create_app(deps), raise_server_exceptions=False)
    body = {"query": "a", "mode": "vector"}
    assert client.post("/search", json=body, headers=bearer()).status_code == 500
    metrics = client.get("/metrics/").text
    assert 'query_requests_total{endpoint="search",mode="vector",status="500"}' in metrics
