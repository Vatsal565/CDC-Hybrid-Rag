"""/answer with the REAL SearchService: a passage the caller may not see never reaches the
model, the `context` event or the citations, however the stores and Postgres disagree."""

import json

import pytest

pytest.importorskip("fastapi")
pytest.importorskip("httpx")

from fastapi.testclient import TestClient

from common.auth import Caller, mint, verify
from common.filters import build
from services.query_api.answer import AnswerService
from services.query_api.app import Deps, create_app
from services.query_api.llm import Reply, Streaming
from services.query_api.retrieval import Hit, Retriever, StoreUnavailable
from services.query_api.search import SearchService

SECRET = "isolation-test-secret-" + "z" * 60
AUD, ISS = "cdc-hybrid-rag", "cdc-hybrid-rag-dev"
FORBIDDEN = "TOPSECRET-ROADMAP-OTHER-TENANT"


def hit(doc: int, text: str) -> Hit:
    return Hit(f"{doc}:0", doc, f"Title {doc}", text, f"snip {doc}", "pr", f"P/{doc}", "2024")


class Store:
    def __init__(self, hits):
        self.hits, self.filters = hits, []

    def search(self, query, flt, n):
        self.filters.append(flt)
        return list(self.hits)


class Recheck:
    """Postgres: only these docs are visible to the caller."""

    def __init__(self, visible, fail=False):
        self.allowed, self.fail = set(visible), fail

    def visible(self, caller, doc_ids):
        if self.fail:
            raise StoreUnavailable("postgres: OperationalError")
        return self.allowed & doc_ids


class Gate:
    def check(self):
        pass


class RecordingLLM:
    model = "fake/model"

    def __init__(self):
        self.messages = []

    def complete(self, messages, **extra):
        self.messages.append(messages)
        return Reply("Late [1].", self.model)

    def stream(self, messages, **extra):
        self.messages.append(messages)
        return Streaming(self.model, iter(["Late ", "[1]."]))


def client_for(visible=(1, 2), fail=False):
    # The index offers doc 99 (another tenant, or revoked, or hidden-but-not-yet): the stores
    # return it, Postgres says the caller may not see it.
    hits = [hit(1, "alerts were late"), hit(99, FORBIDDEN), hit(2, "rate limiter")]
    kw, vec, llm = Store(hits), Store(hits), RecordingLLM()
    search = SearchService(
        Retriever(kw, vec, lambda q: [0.0], 50, 60), Recheck(visible, fail), Gate()
    )
    state = {"serving": True, "reason": None, "canary_age_s": {}, "revocation_sla_s": 30}
    deps = Deps(
        search,
        lambda: state,
        lambda t: verify(t, SECRET, AUD, ISS),
        AnswerService(search, None, llm),
    )
    return TestClient(create_app(deps)), llm, kw


def headers():
    return {"Authorization": f"Bearer {mint('eid_1', 'slack', ['AG'], SECRET, AUD, ISS)}"}


def test_a_passage_postgres_rejects_never_reaches_the_model_or_the_response():
    client, llm, _ = client_for()
    resp = client.post("/answer", json={"query": "late"}, headers=headers())
    assert resp.status_code == 200
    assert FORBIDDEN not in json.dumps(llm.messages) and FORBIDDEN not in resp.text
    assert 99 not in {c["doc_id"] for c in resp.json()["citations"]}
    assert llm.messages[0][1]["content"].count("<excerpt n=") == 2


def test_the_same_holds_in_the_sse_context_event_and_the_done_event():
    client, llm, _ = client_for()
    resp = client.post("/answer", json={"query": "late", "stream": True}, headers=headers())
    assert FORBIDDEN not in resp.text and '"doc_id": 99' not in resp.text
    assert FORBIDDEN not in json.dumps(llm.messages)


def test_a_revoked_doc_disappears_from_answers_as_soon_as_postgres_says_so():
    client, _, _ = client_for(visible=(1, 2))
    first = client.post("/answer", json={"query": "late"}, headers=headers())
    assert {c["doc_id"] for c in first.json()["citations"]} == {1}
    client2, llm2, _ = client_for(visible=(2,))  # doc 1's ACL was changed in Postgres
    second = client2.post("/answer", json={"query": "late"}, headers=headers())
    assert "alerts were late" not in json.dumps(llm2.messages)
    assert {c["doc_id"] for c in second.json()["citations"]} <= {2}


def test_nothing_visible_means_the_model_is_not_called():
    client, llm, _ = client_for(visible=())
    body = client.post("/answer", json={"query": "late"}, headers=headers()).json()
    assert body["status"] == "not_found" and llm.messages == []


def test_when_postgres_is_down_there_is_no_answer_and_no_model_call():
    client, llm, _ = client_for(fail=True)
    resp = client.post("/answer", json={"query": "late"}, headers=headers())
    assert resp.status_code == 503 and llm.messages == []


def test_the_search_filter_carries_the_callers_tenant_and_principals():
    client, _, kw = client_for()
    client.post("/answer", json={"query": "late"}, headers=headers())
    # Both retrievers got exactly the filter built from the token's identity, nothing wider.
    assert kw.filters[0] == build(Caller("eid_1", "slack", ("AG",)))
