"""Chunk embeddings with a local sentence-transformers model, on the Mac GPU (MPS) when present."""

import torch
from sentence_transformers import SentenceTransformer

from common.config import settings


class Embedder:
    def __init__(self, model_name: str = settings.embedding_model, device: str | None = None):
        self.device = device or ("mps" if torch.backends.mps.is_available() else "cpu")
        self.model = SentenceTransformer(model_name, device=self.device)
        self.dims = self.model.get_embedding_dimension()

    def embed(self, texts: list[str]) -> list[list[float]]:
        """Unit-length vectors, so cosine similarity equals the dot product."""
        if not texts:
            return []
        vectors = self.model.encode(
            texts,
            batch_size=settings.embed_batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
        )
        return vectors.tolist()
