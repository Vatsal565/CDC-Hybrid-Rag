import os
from dataclasses import dataclass

# Best first, across providers (tested with real grounded questions, 2026-10-22: see
# docs/implementation_plan.md Phase 4). Models whose key isn't set are skipped.
DEFAULT_LLM_MODELS = (
    "anthropic/claude-sonnet-5-5,"
    "groq/openai/gpt-oss-120b,"
    "gemini/gemini-3.8-flash,"
    "groq/qwen/qwen3.8-27b,"
    "gemini/gemini-2.5-flash"
)


@dataclass(frozen=True)
class Settings:
    postgres_dsn: str = os.getenv("POSTGRES_DSN", "postgresql://app:app@localhost:5433/appdb")
    kafka_bootstrap: str = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
    schema_registry_url: str = os.getenv("SCHEMA_REGISTRY_URL", "http://localhost:8081")
    opensearch_url: str = os.getenv("OPENSEARCH_URL", "http://localhost:9200")
    qdrant_url: str = os.getenv("QDRANT_URL", "http://localhost:6333")
    cdc_topic: str = os.getenv("CDC_TOPIC", "cdc.public.documents")
    dlt_topic: str = os.getenv("DLT_TOPIC", "cdc.public.documents.dlt")
    chunks_index: str = os.getenv("CHUNKS_INDEX", "chunks")  # OpenSearch
    versions_index: str = os.getenv("VERSIONS_INDEX", "doc_versions")  # OpenSearch
    qdrant_collection: str = os.getenv("QDRANT_COLLECTION", "chunks")
    indexer_group_id: str = os.getenv("INDEXER_GROUP_ID", "indexer")
    dlt_replayer_group_id: str = os.getenv("DLT_REPLAYER_GROUP_ID", "dlt-replayer")
    embedding_model: str = os.getenv("EMBEDDING_MODEL", "BAAI/bge-small-en-v1.5")
    embed_batch_size: int = int(os.getenv("EMBED_BATCH_SIZE", "64"))
    reranker_model: str = os.getenv("RERANKER_MODEL", "BAAI/bge-reranker-base")
    # /answer (plan Phase 4): rerank the top RERANK_POOL fused candidates, give the best
    # ANSWER_CONTEXT_K to the LLM. RERANK_ENABLED=0 skips the cross-encoder (saves memory).
    rerank_enabled: bool = os.getenv("RERANK_ENABLED", "1") == "1"
    rerank_pool: int = int(os.getenv("RERANK_POOL", "20"))
    answer_context_k: int = int(os.getenv("ANSWER_CONTEXT_K", "5"))
    # Ordered LiteLLM model strings, best first; /answer falls back down the list. Provider
    # keys are LiteLLM's own env vars (ANTHROPIC_API_KEY, GEMINI_API_KEY, GROQ_API_KEY).
    llm_models: tuple[str, ...] = tuple(
        m.strip() for m in os.getenv("LLM_MODELS", DEFAULT_LLM_MODELS).split(",") if m.strip()
    )
    llm_cooldown_s: float = float(os.getenv("LLM_COOLDOWN_S", "60"))  # skip a failed model
    llm_timeout_s: float = float(os.getenv("LLM_TIMEOUT_S", "30"))
    llm_max_tokens: int = int(os.getenv("LLM_MAX_TOKENS", "1024"))
    # Query API identity: HS256 dev tokens only (scripts/mint_token.py); the API refuses to
    # start without AUTH_DEV_MODE=1. An empty AUTH_SECRET means a random one kept in
    # .auth-dev-secret (gitignored), shared by the API and the token script.
    auth_dev_mode: bool = os.getenv("AUTH_DEV_MODE", "0") == "1"
    auth_secret: str = os.getenv("AUTH_SECRET", "")
    auth_audience: str = os.getenv("AUTH_AUDIENCE", "cdc-hybrid-rag")
    auth_issuer: str = os.getenv("AUTH_ISSUER", "cdc-hybrid-rag-dev")
    # Longest token lifetime accepted: also the bound on how long a removed group still works.
    auth_max_ttl_s: int = int(os.getenv("AUTH_MAX_TTL_S", "3600"))
    # Retrieval (plan decision #6): top N from each retriever, fused with RRF.
    retrieve_top_n: int = int(os.getenv("RETRIEVE_TOP_N", "50"))
    rrf_k: int = int(os.getenv("RRF_K", "60"))
    # Hybrid ignores BM25 hits scoring under this share of the best one (see retrieval.py).
    bm25_min_ratio: float = float(os.getenv("BM25_MIN_RATIO", "0.5"))
    # Models without built-in prompts (bge) embed queries behind this instruction; passages
    # are embedded without it. Models with query/document prompts (EmbeddingGemma) ignore it.
    query_instruction: str = os.getenv(
        "QUERY_INSTRUCTION", "Represent this sentence for searching relevant passages: "
    )
    # Health gate: the API refuses to serve when the canary row (written every
    # CANARY_INTERVAL_S) is older than REVOCATION_SLA_S in either store.
    canary_interval_s: float = float(os.getenv("CANARY_INTERVAL_S", "10"))
    revocation_sla_s: float = float(os.getenv("REVOCATION_SLA_S", "30"))
    # Phase 5: the indexer serves /metrics on this port (0 turns it off); Prometheus scrapes it.
    # Recall numbers from the evaluation go to the Pushgateway (empty: don't push).
    indexer_metrics_port: int = int(os.getenv("INDEXER_METRICS_PORT", "8001"))
    pushgateway_url: str = os.getenv("PUSHGATEWAY_URL", "http://localhost:9091")


settings = Settings()
