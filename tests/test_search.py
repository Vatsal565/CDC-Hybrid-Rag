import pytest

from common.auth import Caller
from services.query_api.retrieval import Hit, Retriever, StoreUnavailable
from services.query_api.search import SearchService

CALLER = Caller("eid_1", "slack", ("ActionGenie",))


def hit(doc: int) -> Hit:
    return Hit(f"{doc}:0", doc, f"t{doc}", "text", f"s{doc}", "pr", f"P/{doc}", "2024-01-01")


class Store:
    def __init__(self, docs):
        self.docs, self.filters = docs, []

    def search(self, query, flt, n):
        self.filters.append(flt)
        return [hit(d) for d in self.docs]


class Recheck:
    def __init__(self, allowed, fail=False):
        self.allowed, self.fail, self.asked = set(allowed), fail, []

    def visible(self, caller, doc_ids):
        self.asked.append((caller, set(doc_ids)))
        if self.fail:
            raise StoreUnavailable("postgres: OperationalError")
        return self.allowed & doc_ids


class Gate:
    def __init__(self, reason=None):
        self.reason = reason

    def check(self):
        if self.reason:
            raise StoreUnavailable(self.reason)


def service(bm25=(1, 2, 3), vector=(3, 4), allowed=(1, 2, 3, 4), fail=False, gate=None):
    kw, vec, check = Store(bm25), Store(vector), Recheck(allowed, fail)
    r = Retriever(kw, vec, lambda q: [0.0], top_n=50, rrf_k=60)
    return SearchService(r, check, gate or Gate()), kw, vec, check


def test_results_are_ranked_with_each_retrievers_rank_and_no_scores():
    svc, *_ = service()
    results = svc.search(CALLER, "q", "hybrid", k=10)
    assert [r.doc_id for r in results] == [3, 1, 2, 4]
    first = results[0]
    assert (first.rank, first.bm25_rank, first.vector_rank) == (1, 3, 1)
    assert results[1].vector_rank is None
    assert not any("score" in f or f in ("acl", "tenant_id") for f in vars(first))


def test_docs_postgres_rejects_are_dropped_before_cutting_to_k():
    svc, _, _, check = service(allowed=(2, 4))
    results = svc.search(CALLER, "q", "hybrid", k=2)
    assert [r.doc_id for r in results] == [2, 4]
    assert [r.rank for r in results] == [1, 2]
    assert check.asked == [(CALLER, {1, 2, 3, 4})]


def test_shown_ranks_skip_docs_the_caller_cannot_see():
    svc, *_ = service(bm25=(1, 2, 3), vector=(3, 4), allowed=(2, 3, 4))
    results = {r.doc_id: r for r in svc.search(CALLER, "q", "hybrid", k=10)}
    assert results[2].bm25_rank == 1  # doc 1 (dropped) was bm25 rank 1
    assert results[3].bm25_rank == 2
    assert (results[3].vector_rank, results[4].vector_rank) == (1, 2)


def test_filter_comes_from_the_caller_and_reaches_both_stores():
    svc, kw, vec, _ = service()
    svc.search(CALLER, "q", "hybrid", k=5)
    flt = kw.filters[0]
    assert vec.filters[0] is flt
    assert {"term": {"tenant_id": "slack"}} in flt.opensearch


def test_postgres_unreachable_fails_the_search():
    svc, *_ = service(fail=True)
    with pytest.raises(StoreUnavailable):
        svc.search(CALLER, "q", "bm25", k=5)


def test_nothing_found_asks_postgres_nothing():
    svc, _, _, check = service(bm25=(), vector=())
    assert svc.search(CALLER, "q", "hybrid", k=5) == []
    assert check.asked == [(CALLER, set())]


def test_a_closed_gate_stops_the_search_before_any_store_is_asked():
    svc, kw, vec, check = service(gate=Gate("index behind"))
    for mode in ("hybrid", "bm25", "vector"):
        with pytest.raises(StoreUnavailable, match="index behind"):
            svc.search(CALLER, "q", mode, k=5)
    assert kw.filters == [] and vec.filters == [] and check.asked == []
