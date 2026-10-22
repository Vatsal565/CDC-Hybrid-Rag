"""Cross-encoder rerank of the fused candidates (plan Phase 4).

Only reorders: it takes candidates the caller may already see and returns the same ones, so it
can't widen access. Scores stay in here and are never returned. The model is loaded when the
class is built (not at import), keeping this module free of heavy libraries for unit tests.
"""

import threading

from common.config import settings
from services.query_api.retrieval import Candidate

MAX_LENGTH = 512  # tokens per (query, passage) pair; chunks are ~200 words


class Reranker:
    def __init__(self, model_name: str = settings.reranker_model, device: str | None = None):
        import torch
        from sentence_transformers import CrossEncoder

        self.device = device or ("mps" if torch.backends.mps.is_available() else "cpu")
        self.model = CrossEncoder(model_name, device=self.device, max_length=MAX_LENGTH)
        self.lock = threading.Lock()  # the model isn't shared safely across threads

    def __call__(self, query: str, candidates: list[Candidate]) -> list[Candidate]:
        if len(candidates) < 2:
            return list(candidates)
        pairs = [(query, f"{c.hit.title}\n{c.hit.text}") for c in candidates]
        with self.lock:
            scores = self.model.predict(pairs, batch_size=16, show_progress_bar=False)
        order = sorted(range(len(candidates)), key=lambda i: (-float(scores[i]), i))
        return [candidates[i] for i in order]
