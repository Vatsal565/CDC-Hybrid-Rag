from services.indexer.chunking import embedding_input, split_text


def test_short_body_is_one_chunk_with_whitespace_kept():
    body = "eid_a: kickoff\nnext line"
    assert split_text(body, max_words=10) == [body]


def test_empty_body_still_yields_one_chunk():
    assert split_text("   ") == [""]


def test_long_body_is_windowed_with_overlap():
    body = " ".join(f"w{i}" for i in range(25))
    chunks = split_text(body, max_words=10, overlap=3)
    assert chunks[0].split() == [f"w{i}" for i in range(10)]
    assert chunks[1].split()[:3] == ["w7", "w8", "w9"]  # 3 words of overlap
    assert chunks[-1].split()[-1] == "w24"  # nothing dropped at the end
    covered = {w for c in chunks for w in c.split()}
    assert covered == {f"w{i}" for i in range(25)}


def test_windows_keep_line_breaks():
    body = "\n".join(f"Speaker{i}: line {i}" for i in range(30))
    chunks = split_text(body, max_words=20, overlap=4)
    assert len(chunks) > 1
    assert all("\n" in c for c in chunks)


def test_embedding_input_prefixes_title():
    assert embedding_input("CoachForce PR #1", "Adds panel") == "CoachForce PR #1\nAdds panel"
    assert embedding_input("Title only", "") == "Title only"
