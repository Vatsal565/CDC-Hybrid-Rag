import pytest

from common.auth import Caller
from common.filters import build
from services.query_api.retrieval import (
    Hit,
    QueryEmbedder,
    Retriever,
    StoreUnavailable,
    rrf,
)

FLT = build(Caller("eid_1", "slack", ("ActionGenie",)))


def hit(chunk_id: str, snippet: str = "", score: float = 0.0) -> Hit:
    doc = int(chunk_id.split(":")[0])
    return Hit(chunk_id, doc, f"t{doc}", "text", snippet, "pr", f"P/{doc}", "2024-01-01", score)


class FakeStore:
    def __init__(self, hits=(), fail=False):
        self.hits, self.fail, self.calls = list(hits), fail, []

    def search(self, query, flt, n):
        self.calls.append((query, flt, n))
        if self.fail:
            raise StoreUnavailable("fake: down")
        return self.hits[:n]


def test_rrf_rewards_agreement_and_records_each_rank():
    fused = rrf(
        {"bm25": [hit("1:0"), hit("2:0"), hit("3:0")], "vector": [hit("3:0"), hit("4:0")]}, k=60
    )
    assert [c.hit.chunk_id for c in fused] == ["3:0", "1:0", "2:0", "4:0"]  # 2 and 4 tie
    assert fused[0].ranks == {"bm25": 3, "vector": 1}
    assert fused[0].score == pytest.approx(1 / 63 + 1 / 61)
    assert fused[1].ranks == {"bm25": 1}


def test_rrf_ties_are_deterministic_and_bm25_snippet_wins():
    fused = rrf({"vector": [hit("2:0", "vec")], "bm25": [hit("1:0"), hit("2:0", "kw")]}, k=60)
    assert [c.hit.chunk_id for c in fused] == ["2:0", "1:0"]
    assert fused[0].hit.snippet == "kw"
    tie = rrf({"bm25": [hit("9:0")], "vector": [hit("8:0")]}, k=60)
    assert [c.hit.chunk_id for c in tie] == ["8:0", "9:0"]


def test_a_chunk_listed_twice_by_one_retriever_counts_once():
    fused = rrf({"bm25": [hit("1:0"), hit("1:0")]}, k=60)
    assert len(fused) == 1 and fused[0].ranks == {"bm25": 1}


def retriever(keyword=None, vector=None):
    embedded = []

    def embed(q):
        embedded.append(q)
        return [0.0] * 4

    r = Retriever(keyword or FakeStore(), vector or FakeStore(), embed, top_n=50, rrf_k=60)
    return r, embedded


def test_bm25_mode_uses_only_the_keyword_store():
    kw, vec = FakeStore([hit("1:0")]), FakeStore([hit("2:0")])
    r, embedded = retriever(kw, vec)
    assert [c.hit.chunk_id for c in r.search("q", FLT, "bm25")] == ["1:0"]
    assert vec.calls == [] and embedded == []


def test_vector_mode_embeds_the_query_and_uses_only_the_vector_store():
    kw, vec = FakeStore([hit("1:0")]), FakeStore([hit("2:0")])
    r, embedded = retriever(kw, vec)
    assert [c.hit.chunk_id for c in r.search("q", FLT, "vector")] == ["2:0"]
    assert kw.calls == [] and embedded == ["q"]


def test_hybrid_sends_the_same_filter_to_both():
    kw, vec = FakeStore([hit("1:0")]), FakeStore([hit("2:0")])
    r, _ = retriever(kw, vec)
    assert {c.hit.chunk_id for c in r.search("q", FLT, "hybrid")} == {"1:0", "2:0"}
    assert kw.calls[0][1] is FLT and vec.calls[0][1] is FLT
    assert kw.calls[0][2] == vec.calls[0][2] == 50


@pytest.mark.parametrize("down", ["keyword", "vector"])
def test_hybrid_fails_if_either_store_fails(down):
    stores = {"keyword": FakeStore([hit("1:0")]), "vector": FakeStore([hit("2:0")])}
    stores[down].fail = True
    r, _ = retriever(stores["keyword"], stores["vector"])
    with pytest.raises(StoreUnavailable):
        r.search("q", FLT, "hybrid")


def test_unknown_mode_is_rejected():
    r, _ = retriever()
    with pytest.raises(ValueError):
        r.search("q", FLT, "keyword")


def test_query_embedder_prepends_the_instruction():
    seen = []
    embed = QueryEmbedder(lambda texts: seen.extend(texts) or [[1.0]], "Represent: ")
    assert embed("alerts") == [1.0]
    assert seen == ["Represent: alerts"]


def test_hybrid_ignores_weak_bm25_hits_but_bm25_mode_keeps_them():
    # An id query: one strong keyword match, then weak ones sharing a sub-token, some of which
    # the vector list also contains. Uncut, RRF would rank 2:0 and 3:0 above the exact match.
    kw = FakeStore([hit("1:0", score=20.0), hit("2:0", score=6.0), hit("3:0", score=5.0)])
    vec = FakeStore([hit("2:0"), hit("3:0"), hit("4:0")])
    r = Retriever(kw, vec, lambda q: [0.0], top_n=50, rrf_k=60, bm25_min_ratio=0.5)
    hybrid = r.search("CUST-0054", FLT, "hybrid")
    assert hybrid[0].hit.chunk_id == "1:0"
    assert hybrid[1].ranks == {"vector": 1}
    assert [c.hit.chunk_id for c in r.search("CUST-0054", FLT, "bm25")] == ["1:0", "2:0", "3:0"]
    uncut = Retriever(kw, vec, lambda q: [0.0], top_n=50, rrf_k=60)
    assert uncut.search("CUST-0054", FLT, "hybrid")[0].hit.chunk_id == "2:0"
