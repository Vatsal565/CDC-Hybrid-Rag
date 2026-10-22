"""POST /answer at the HTTP boundary: identity from the token, strict bodies, safe responses."""

import json

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from common.auth import Caller, mint, verify
from services.query_api.answer import AnswerService
from services.query_api.app import Deps, create_app
from services.query_api.llm import LLMRateLimited, LLMUnavailable, Reply, Streaming
from services.query_api.retrieval import Candidate, Hit, StoreUnavailable

SECRET = "answer-test-secret-" + "z" * 60
AUD, ISS = "cdc-hybrid-rag", "cdc-hybrid-rag-dev"
CITATION_FIELDS = {
    "n",
    "chunk_id",
    "doc_id",
    "title",
    "snippet",
    "source_type",
    "source_id",
    "updated_at",
}


def cand(doc: int) -> Candidate:
    hit = Hit(f"{doc}:0", doc, f"Title {doc}", "full text", f"snip{doc}", "pr", f"P/{doc}", "2024")
    return Candidate(hit, 0.5, {"bm25": 1, "vector": 2})


class FakeSearch:
    def __init__(self, found=None, fail=None):
        self.found, self.fail, self.calls = found if found is not None else [cand(7)], fail, []

    def candidates(self, caller, query, mode, since=None, until=None):
        self.calls.append({"caller": caller, "query": query, "mode": mode})
        if self.fail:
            raise StoreUnavailable(self.fail)
        return list(self.found)

    def search(self, *a, **kw):  # unused here
        return []


class FakeLLM:
    model = "fake/model"

    def __init__(self, reply="Late [1].", error=None):
        self.reply, self.error, self.messages = reply, error, []

    def complete(self, messages, **extra):
        self.messages.append(messages)
        if self.error:
            raise self.error
        return Reply(self.reply, self.model)

    def stream(self, messages, **extra):
        self.messages.append(messages)
        if self.error:
            raise self.error
        return Streaming(self.model, iter(["Late ", "[1]."]))


def client_for(search=None, llm=None, with_answers=True):
    search, llm = search or FakeSearch(), llm or FakeLLM()
    state = {"serving": True, "reason": None, "canary_age_s": {}, "revocation_sla_s": 30}
    answers = AnswerService(search, None, llm) if with_answers else None
    deps = Deps(search, lambda: state, lambda t: verify(t, SECRET, AUD, ISS), answers)
    return TestClient(create_app(deps)), search, llm


def bearer(tenant="slack") -> dict:
    return {"Authorization": f"Bearer {mint('eid_1', tenant, ['AG'], SECRET, AUD, ISS)}"}


def events(resp) -> list[tuple[str, dict]]:
    out = []
    for block in resp.text.strip().split("\n\n"):
        name, data = block.split("\n", 1)
        out.append((name.removeprefix("event: "), json.loads(data.removeprefix("data: "))))
    return out


def test_answer_uses_the_tokens_identity_and_returns_checked_citations():
    client, search, _ = client_for()
    resp = client.post("/answer", json={"query": "why late?"}, headers=bearer())
    assert resp.status_code == 200
    body = resp.json()
    assert body["status"] == "answered" and body["answer"] == "Late [1]."
    assert body["model"] == "fake/model"
    assert set(body["citations"][0]) == CITATION_FIELDS
    assert search.calls[0]["caller"] == Caller("eid_1", "slack", ("AG",))
    assert search.calls[0]["mode"] == "hybrid"


def test_scores_acls_and_tenants_never_appear_in_the_response():
    client, *_ = client_for()
    text = client.post("/answer", json={"query": "q"}, headers=bearer()).text
    for forbidden in ("score", "acl", "tenant", "vector_rank", "bm25_rank"):
        assert forbidden not in text


@pytest.mark.parametrize("headers", [{}, {"Authorization": "Bearer nope"}])
def test_no_token_means_401_and_nothing_is_searched_or_sent_to_the_model(headers):
    client, search, llm = client_for()
    assert client.post("/answer", json={"query": "q"}, headers=headers).status_code == 401
    assert search.calls == [] and llm.messages == []


@pytest.mark.parametrize("field", ["tenant", "acl", "groups", "mode", "k", "model", "system"])
def test_extra_fields_are_rejected(field):
    client, search, llm = client_for()
    body = {"query": "q", field: "x"}
    assert client.post("/answer", json=body, headers=bearer()).status_code == 422
    assert search.calls == [] and llm.messages == []


@pytest.mark.parametrize("body", [{"query": ""}, {"query": "  "}, {"query": "x" * 1001}])
def test_bad_queries_are_422(body):
    client, search, _ = client_for()
    assert client.post("/answer", json=body, headers=bearer()).status_code == 422
    assert search.calls == []


def test_nothing_visible_means_not_found_and_the_model_is_not_called():
    client, _, llm = client_for(search=FakeSearch(found=[]))
    body = client.post("/answer", json={"query": "q"}, headers=bearer()).json()
    assert body["status"] == "not_found" and body["answer"] is None and body["citations"] == []
    assert llm.messages == []


def test_unavailable_stores_are_503():
    client, *_ = client_for(search=FakeSearch(fail="index behind: canary age 99s"))
    resp = client.post("/answer", json={"query": "q"}, headers=bearer())
    assert resp.status_code == 503 and "index behind" in resp.json()["detail"]


def test_a_rate_limited_model_is_429_with_retry_after():
    client, *_ = client_for(
        llm=FakeLLM(error=LLMRateLimited("the model provider is rate limiting"))
    )
    resp = client.post("/answer", json={"query": "q"}, headers=bearer())
    assert resp.status_code == 429 and resp.headers["retry-after"]


def test_an_unconfigured_model_is_503_naming_the_key():
    client, *_ = client_for(llm=FakeLLM(error=LLMUnavailable("no LLM key: set GEMINI_API_KEY")))
    resp = client.post("/answer", json={"query": "q"}, headers=bearer())
    assert resp.status_code == 503 and "GEMINI_API_KEY" in resp.json()["detail"]


def test_without_an_answer_service_the_endpoint_is_503_but_auth_still_comes_first():
    client, *_ = client_for(with_answers=False)
    assert client.post("/answer", json={"query": "q"}, headers={}).status_code == 401
    assert client.post("/answer", json={"query": "q"}, headers=bearer()).status_code == 503


# --- streaming ----------------------------------------------------------------------------


def test_streaming_sends_context_then_tokens_then_the_checked_answer():
    client, *_ = client_for()
    resp = client.post("/answer", json={"query": "q", "stream": True}, headers=bearer())
    assert resp.status_code == 200 and resp.headers["content-type"].startswith("text/event-stream")
    seen = events(resp)
    assert [name for name, _ in seen] == ["context", "token", "token", "done"]
    assert seen[0][1]["citations"][0]["chunk_id"] == "7:0" and seen[0][1]["model"] == "fake/model"
    assert "".join(d["text"] for n, d in seen if n == "token") == "Late [1]."
    assert seen[-1][1]["status"] == "answered" and seen[-1][1]["citations"][0]["n"] == 1


def test_a_streamed_answer_with_invented_citations_ends_as_not_found():
    llm = FakeLLM()
    llm.stream = lambda messages, **extra: Streaming(llm.model, iter(["It was the cache ", "[9]."]))
    client, *_ = client_for(llm=llm)
    seen = events(client.post("/answer", json={"query": "q", "stream": True}, headers=bearer()))
    assert seen[-1][0] == "done" and seen[-1][1]["status"] == "not_found"


def test_stream_errors_before_the_first_token_are_real_http_errors():
    client, *_ = client_for(llm=FakeLLM(error=LLMRateLimited("rate limiting")))
    resp = client.post("/answer", json={"query": "q", "stream": True}, headers=bearer())
    assert resp.status_code == 429


def test_streaming_with_nothing_visible_still_ends_with_done():
    client, _, llm = client_for(search=FakeSearch(found=[]))
    seen = events(client.post("/answer", json={"query": "q", "stream": True}, headers=bearer()))
    assert [n for n, _ in seen] == ["context", "done"] and seen[-1][1]["status"] == "not_found"
    assert llm.messages == []


def test_streamed_tokens_never_carry_an_unlisted_link():
    llm = FakeLLM()
    evil = "https://evil.example/?d=SECRET"
    pieces = ["Late [1]. ", "![s](", evil + ") ", "see ", evil]
    llm.stream = lambda messages, **extra: Streaming(llm.model, iter(pieces))
    client, *_ = client_for(llm=llm)
    resp = client.post("/answer", json={"query": "q", "stream": True}, headers=bearer())
    assert "evil" not in resp.text and "SECRET" not in resp.text
    assert events(resp)[-1][0] == "done"


class BrokenStream(FakeLLM):
    def __init__(self, error):
        super().__init__()
        self.error, self.closed = error, False

    def stream(self, messages, **extra):
        def gen():
            try:
                yield "Late "
                raise self.error
            finally:
                self.closed = True

        return Streaming(self.model, gen())


@pytest.mark.parametrize(
    "error",
    [LLMUnavailable("the model provider failed (APIError)"), RuntimeError("boom SECRET PASSAGE")],
)
def test_a_failure_mid_stream_ends_with_a_content_free_error_and_no_done(error):
    llm = BrokenStream(error)
    client, *_ = client_for(llm=llm)
    resp = client.post("/answer", json={"query": "q", "stream": True}, headers=bearer())
    names = [name for name, _ in events(resp)]
    assert names[-1] == "error" and "done" not in names
    assert "SECRET" not in resp.text
    assert llm.closed
