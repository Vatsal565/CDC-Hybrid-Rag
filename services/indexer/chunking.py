"""Split a document body into chunks (implementation_plan.md decision #1).

Short bodies stay whole. Long ones are cut into overlapping windows of words, keeping the
original whitespace so transcripts and PR reviews keep their line breaks. Words stand in
for tokens: 200 words is roughly 260-300 bge tokens, inside the model's 512-token limit
with room for the title that is prepended when embedding.
"""

import re

MAX_WORDS = 200
OVERLAP_WORDS = 40


def split_text(body: str, max_words: int = MAX_WORDS, overlap: int = OVERLAP_WORDS) -> list[str]:
    """Always returns at least one chunk, so a document with an empty body stays findable."""
    words = re.findall(r"\S+\s*", body)  # each word with the whitespace after it
    if len(words) <= max_words:
        return [body.strip()]
    step = max_words - overlap
    chunks = []
    for start in range(0, len(words), step):
        chunks.append("".join(words[start : start + max_words]).strip())
        if start + max_words >= len(words):
            break
    return chunks


def embedding_input(title: str, chunk: str) -> str:
    """Text sent to the embedding model: the title gives every chunk its document context."""
    return f"{title}\n{chunk}" if chunk else title
