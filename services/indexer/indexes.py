"""Search indexes the indexer writes to, created idempotently.

- OpenSearch `chunks`: chunk text for BM25, plus the metadata every chunk carries
  (implementation_plan.md decisions #1 and #3).
- OpenSearch `doc_versions`: one record per doc_id with the last applied LSN (decision #2).
- Qdrant `chunks`: one point per chunk, same metadata as payload, indexed for filtering.

Run `python -m services.indexer.indexes` (make indexes) to create them.
"""

from opensearchpy import OpenSearch
from qdrant_client import QdrantClient, models

from common.config import settings

# Splits on anything except letters, digits, '_' and '-', so ids such as eid_4f30e22e and
# CUST-0001 stay single tokens. The standard analyzer splits CUST-0001 into "cust", "0001".
EXACT_ANALYSIS = {
    "tokenizer": {"ids": {"type": "pattern", "pattern": "[^\\p{L}\\p{N}_-]+"}},
    "analyzer": {"exact": {"type": "custom", "tokenizer": "ids", "filter": ["lowercase"]}},
}
TEXT_WITH_EXACT = {"type": "text", "fields": {"exact": {"type": "text", "analyzer": "exact"}}}

CHUNKS_INDEX = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0, "analysis": EXACT_ANALYSIS},
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "doc_id": {"type": "long"},
            "chunk_no": {"type": "integer"},
            "tenant_id": {"type": "keyword"},
            "acl": {"type": "keyword"},
            "title": TEXT_WITH_EXACT,
            "text": TEXT_WITH_EXACT,
            "source_type": {"type": "keyword"},
            "source_id": {"type": "keyword"},
            "updated_at": {"type": "date"},
            "lsn": {"type": "long"},
        },
    },
}

VERSIONS_INDEX = {
    "settings": {"number_of_shards": 1, "number_of_replicas": 0},
    "mappings": {
        "dynamic": "strict",
        "properties": {
            "lsn": {"type": "long"},
            "deleted": {"type": "boolean"},
            "indexed_at": {"type": "date"},
        },
    },
}

QDRANT_PAYLOAD_INDEXES = {
    "tenant_id": models.PayloadSchemaType.KEYWORD,
    "acl": models.PayloadSchemaType.KEYWORD,
    "doc_id": models.PayloadSchemaType.INTEGER,
    "lsn": models.PayloadSchemaType.INTEGER,
    "source_type": models.PayloadSchemaType.KEYWORD,
    "updated_at": models.PayloadSchemaType.DATETIME,
}


def ensure_indexes(
    os_client: OpenSearch,
    qdrant: QdrantClient,
    dims: int,
    chunks_index: str = settings.chunks_index,
    versions_index: str = settings.versions_index,
    collection: str = settings.qdrant_collection,
) -> list[str]:
    """Create whatever is missing; return what was created. Fails if Qdrant has other dims."""
    created = []
    for name, body in ((chunks_index, CHUNKS_INDEX), (versions_index, VERSIONS_INDEX)):
        if not os_client.indices.exists(index=name):
            os_client.indices.create(index=name, body=body)
            created.append(f"opensearch/{name}")

    if qdrant.collection_exists(collection):
        existing = qdrant.get_collection(collection).config.params.vectors.size
        if existing != dims:
            raise RuntimeError(
                f"Qdrant collection {collection!r} has {existing}-dim vectors but the embedding "
                f"model produces {dims}; the model changed, so the indexes must be rebuilt"
            )
    else:
        qdrant.create_collection(
            collection,
            vectors_config=models.VectorParams(size=dims, distance=models.Distance.COSINE),
        )
        for field, schema in QDRANT_PAYLOAD_INDEXES.items():
            qdrant.create_payload_index(collection, field_name=field, field_schema=schema)
        created.append(f"qdrant/{collection}")
    return created


def main() -> None:
    from services.indexer.embedder import Embedder

    dims = Embedder().dims
    created = ensure_indexes(
        OpenSearch(settings.opensearch_url), QdrantClient(url=settings.qdrant_url), dims
    )
    print(f"created: {', '.join(created)}" if created else "all indexes already exist")


if __name__ == "__main__":
    main()
