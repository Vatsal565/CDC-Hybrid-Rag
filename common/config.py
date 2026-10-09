import os
from dataclasses import dataclass


@dataclass(frozen=True)
class Settings:
    postgres_dsn: str = os.getenv("POSTGRES_DSN", "postgresql://app:app@localhost:5433/appdb")
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    opensearch_url: str = os.getenv("OPENSEARCH_URL", "http://localhost:9200")
    qdrant_url: str = os.getenv("QDRANT_URL", "http://localhost:6333")
    cdc_topic: str = os.getenv("CDC_TOPIC", "cdc.public.documents")
    dlt_topic: str = os.getenv("DLT_TOPIC", "cdc.public.documents.dlt")
    embedding_model: str = os.getenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")
    reranker_model: str = os.getenv("RERANKER_MODEL", "BAAI/bge-reranker-base")


settings = Settings()
