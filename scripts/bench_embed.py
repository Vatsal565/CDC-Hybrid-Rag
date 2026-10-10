"""Measure embedding speed on this machine for the documents in Postgres.

Chunks every row the way the indexer does, then times the embedding model on a sample:
throughput for the backfill, and single-chunk latency for live updates (the freshness path).

Usage: python scripts/bench_embed.py [--sample 2000] [--devices mps,cpu] [--model NAME]
"""

import argparse
import random
import statistics
import time
from collections import Counter

import psycopg

from common.config import settings
from services.indexer.chunking import embedding_input, split_text
from services.indexer.embedder import Embedder


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--sample", type=int, default=2000)
    parser.add_argument("--devices", default="mps,cpu")
    parser.add_argument("--model", default=settings.embedding_model)
    args = parser.parse_args()

    with psycopg.connect(settings.postgres_dsn) as conn:
        rows = conn.execute("SELECT source_type, title, body FROM documents").fetchall()
    texts, per_type = [], Counter()
    for source_type, title, body in rows:
        chunks = split_text(body)
        per_type[source_type or "other"] += len(chunks)
        texts.extend(embedding_input(title, c) for c in chunks)
    print(f"{len(rows)} documents -> {len(texts)} chunks")
    print("  chunks by type: " + ", ".join(f"{t} {n}" for t, n in per_type.most_common()))

    sample = random.Random(0).sample(texts, min(args.sample, len(texts)))
    for device in args.devices.split(","):
        embedder = Embedder(args.model, device=device)
        embedder.embed(sample[:64])  # warm-up: model load, kernel compilation
        start = time.perf_counter()
        embedder.embed(sample)
        rate = len(sample) / (time.perf_counter() - start)
        singles = []
        for text in sample[:30]:
            t0 = time.perf_counter()
            embedder.embed([text])
            singles.append((time.perf_counter() - t0) * 1000)
        print(
            f"{args.model} on {device}: {rate:.0f} chunks/s, "
            f"backfill of {len(texts)} chunks ~{len(texts) / rate:.0f}s, "
            f"single chunk p50 {statistics.median(singles):.1f} ms / max {max(singles):.1f} ms"
        )


if __name__ == "__main__":
    main()
