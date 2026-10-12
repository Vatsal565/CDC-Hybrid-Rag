"""Search indexes the indexer writes to, created idempotently and checked on startup.

- OpenSearch `chunks`: chunk text for BM25, plus the metadata every chunk carries
  (implementation_plan.md decisions #1 and #3).
- OpenSearch `doc_versions`: one record per doc_id with the last applied LSN (decision #2).
- Qdrant `chunks`: one point per chunk, same metadata as payload, indexed for filtering.

`python -m services.indexer.indexes` (make indexes) creates what's missing.
`python -m services.indexer.indexes --drop` (make reindex) deletes all three plus the indexer's
consumer group, so the next `make indexer` rebuilds everything by replaying the topic.
"""

import argparse

from confluent_kafka import KafkaError, KafkaException
from confluent_kafka.admin import AdminClient
from opensearchpy import OpenSearch
from qdrant_client import QdrantClient, models

from common.config import settings
from services.indexer.errors import IndexStateError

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
            "hidden": {"type": "boolean"},  # chunks removed because an event was parked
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

REBUILD = "stop the indexer, run `make reindex`, then `make indexer` (it replays the topic)"


def check_mapping(os_client: OpenSearch, index: str, body: dict) -> list[str]:
    """Fail if an existing index drifted from its definition, e.g. after being auto-created
    with a dynamic mapping: tenant/ACL filters only match exactly on keyword fields.
    Fields added to the definition since the index was created are added in place (allowed
    under dynamic=strict when done explicitly); returns their names."""
    actual = os_client.indices.get_mapping(index=index)[index]["mappings"]
    expected = body["mappings"]
    if actual.get("dynamic") != expected["dynamic"]:
        raise IndexStateError(f"{index}: mapping is not dynamic=strict; {REBUILD}")
    added = []
    for field, spec in expected["properties"].items():
        found = actual.get("properties", {}).get(field, {}).get("type")
        if found is None:
            os_client.indices.put_mapping(index=index, body={"properties": {field: spec}})
            added.append(field)
        elif found != spec["type"]:
            raise IndexStateError(
                f"{index}.{field} is {found!r}, expected {spec['type']!r}; {REBUILD}"
            )
    return added


def ensure_indexes(
    os_client: OpenSearch,
    qdrant: QdrantClient,
    dims: int,
    chunks_index: str = settings.chunks_index,
    versions_index: str = settings.versions_index,
    collection: str = settings.qdrant_collection,
) -> list[str]:
    """Create whatever is missing and check what exists; return what was created."""
    have_versions = os_client.indices.exists(index=versions_index)
    missing = [
        name
        for name, present in (
            (f"opensearch/{chunks_index}", os_client.indices.exists(index=chunks_index)),
            (f"qdrant/{collection}", qdrant.collection_exists(collection)),
        )
        if not present
    ]
    if have_versions and missing:
        # Every event would be skipped as already applied, so the new store would stay empty.
        raise IndexStateError(
            f"{versions_index} exists but {', '.join(missing)} is missing; {REBUILD}"
        )

    created = []
    for name, body in ((chunks_index, CHUNKS_INDEX), (versions_index, VERSIONS_INDEX)):
        if os_client.indices.exists(index=name):
            created += [
                f"opensearch/{name} field {f}" for f in check_mapping(os_client, name, body)
            ]
        else:
            os_client.indices.create(index=name, body=body)
            created.append(f"opensearch/{name}")

    if qdrant.collection_exists(collection):
        info = qdrant.get_collection(collection)
        if info.config.params.vectors.size != dims:
            raise IndexStateError(
                f"Qdrant {collection!r} has {info.config.params.vectors.size}-dim vectors but "
                f"the embedding model produces {dims}; {REBUILD}"
            )
        have = set(info.payload_schema)
    else:
        qdrant.create_collection(
            collection,
            vectors_config=models.VectorParams(size=dims, distance=models.Distance.COSINE),
        )
        created.append(f"qdrant/{collection}")
        have = set()
    for field, schema in QDRANT_PAYLOAD_INDEXES.items():
        if field not in have:
            qdrant.create_payload_index(collection, field_name=field, field_schema=schema)
            if have:
                created.append(f"qdrant/{collection} payload index {field}")
    return created


def check_source(
    os_client: OpenSearch, system_id: str, index: str = settings.versions_index
) -> bool:
    """Tie the version records to one Postgres cluster. A rebuilt database restarts ids and
    LSNs, so its new rows would be skipped as stale against old records (and old chunks would
    keep their ids). Records the cluster's system_identifier in the index's _meta on first use
    and refuses if it changes. Returns True if it was recorded just now."""
    meta = os_client.indices.get_mapping(index=index)[index]["mappings"].get("_meta", {})
    seen = meta.get("postgres_system_identifier")
    if seen is None:
        os_client.indices.put_mapping(
            index=index, body={"_meta": {**meta, "postgres_system_identifier": system_id}}
        )
        return True
    if seen != system_id:
        raise IndexStateError(
            f"{index} was built from Postgres {seen} but now reads from {system_id}: the "
            f"database was rebuilt, so ids and LSNs restarted; {REBUILD}"
        )
    return False


def postgres_system_id(dsn: str = settings.postgres_dsn) -> str:
    import psycopg

    with psycopg.connect(dsn) as conn:
        return str(conn.execute("SELECT system_identifier FROM pg_control_system()").fetchone()[0])


def protect_from_auto_create(os_client: OpenSearch, *names: str) -> None:
    """Stop OpenSearch from re-creating these indexes on a write (default: auto-create any
    index, with a dynamic mapping that turns tenant_id and acl into analyzed text)."""
    current = os_client.cluster.get_settings(include_defaults=True, flat_settings=True)
    key = "action.auto_create_index"
    value = next(
        (current[s][key] for s in ("persistent", "transient", "defaults") if key in current[s]),
        "true",
    )
    if value == "false":
        return
    rules = [] if value == "true" else value.split(",")
    wanted = [f"-{n}" for n in names if f"-{n}" not in rules]
    if not wanted:
        return
    new_rules = wanted + (rules or ["+*"])
    os_client.cluster.put_settings(body={"persistent": {key: ",".join(new_rules)}})


def drop_all(os_client: OpenSearch, qdrant: QdrantClient) -> list[str]:
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap})
    group = settings.indexer_group_id
    if admin.describe_consumer_groups([group])[group].result(timeout=10).members:
        raise IndexStateError("the indexer is running; stop it before dropping its indexes")
    dropped = []
    for index in (settings.chunks_index, settings.versions_index):
        if os_client.indices.exists(index=index):
            os_client.indices.delete(index=index)
            dropped.append(f"opensearch/{index}")
    if qdrant.collection_exists(settings.qdrant_collection):
        qdrant.delete_collection(settings.qdrant_collection)
        dropped.append(f"qdrant/{settings.qdrant_collection}")
    try:
        admin.delete_consumer_groups([group])[group].result(timeout=10)
        dropped.append(f"kafka consumer group {group}")
    except KafkaException as exc:
        if exc.args[0].code() != KafkaError.GROUP_ID_NOT_FOUND:
            raise
    return dropped


def main() -> None:
    from services.indexer.embedder import Embedder

    parser = argparse.ArgumentParser(description="Create (or with --drop, rebuild) the indexes.")
    parser.add_argument("--drop", action="store_true", help="delete indexes and consumer group")
    args = parser.parse_args()

    os_client = OpenSearch(settings.opensearch_url)
    qdrant = QdrantClient(url=settings.qdrant_url)
    if args.drop:
        dropped = drop_all(os_client, qdrant)
        print(f"dropped: {', '.join(dropped)}" if dropped else "nothing to drop")
    created = ensure_indexes(os_client, qdrant, Embedder().dims)
    protect_from_auto_create(os_client, settings.chunks_index, settings.versions_index)
    if check_source(os_client, postgres_system_id()):
        created.append("doc_versions bound to this Postgres cluster")
    print(f"created: {', '.join(created)}" if created else "all indexes exist and match")


if __name__ == "__main__":
    main()
