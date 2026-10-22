"""Chunk embeddings with a local sentence-transformers model, on the Mac GPU (MPS) when present."""

import torch
from sentence_transformers import SentenceTransformer

from common.config import settings

MAX_SEQ_LENGTH = 512  # chunks are ~200 words; also what the embedding bake-off measured


class Embedder:
    def __init__(self, model_name: str = settings.embedding_model, device: str | None = None):
        self.device = device or ("mps" if torch.backends.mps.is_available() else "cpu")
        self.model = SentenceTransformer(model_name, device=self.device)
        self.model.max_seq_length = min(self.model.max_seq_length or MAX_SEQ_LENGTH, MAX_SEQ_LENGTH)
        self.dims = self.model.get_embedding_dimension()
        # Models such as EmbeddingGemma ship their own "query" and "document" prompts. Others
        # (bge) embed passages as they are and queries behind QUERY_INSTRUCTION.
        self.has_prompts = {"query", "document"} <= set(self.model.prompts or {})

    def _encode(self, texts: list[str], **kwargs) -> list[list[float]]:
        vectors = self.model.encode(
            texts,
            batch_size=settings.embed_batch_size,
            normalize_embeddings=True,
            convert_to_numpy=True,
            show_progress_bar=False,
            **kwargs,
        )
        return vectors.tolist()

    def embed(self, texts: list[str]) -> list[list[float]]:
        """Document vectors, unit length so cosine similarity equals the dot product."""
        if not texts:
            return []
        return self._encode(texts, prompt_name="document" if self.has_prompts else None)

    def embed_queries(self, texts: list[str]) -> list[list[float]]:
        """Query vectors, made the way the model was trained to compare against `embed`."""
        if not texts:
            return []
        if self.has_prompts:
            return self._encode(texts, prompt_name="query")
        return self._encode([settings.query_instruction + t for t in texts])
