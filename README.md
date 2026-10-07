# Real-Time CDC-Driven Hybrid Search & RAG Platform

Postgres changes stream through Debezium and Kafka into a hybrid index (OpenSearch BM25 + Qdrant vectors),
queried with tenant/ACL filtering, RRF fusion, reranking and an LLM-grounded answer.

- Idea: [docs/project_idea.md](docs/project_idea.md)
- Architecture: [docs/architecture.md](docs/architecture.md)
- Plan: [docs/implementation_plan.md](docs/implementation_plan.md)

## Quickstart

```bash
make up        # postgres, kafka (KRaft), schema registry, debezium, opensearch, qdrant, prometheus, grafana
make seed      # demo rows
make topics    # expect cdc.public.documents
```

| Service | URL |
|---|---|
| Postgres | localhost:5433 (app/app, db `appdb`; host port set by `POSTGRES_HOST_PORT`) |
| Kafka | localhost:9092 |
| Schema Registry | http://localhost:8081 |
| Kafka Connect | http://localhost:8083 |
| OpenSearch | http://localhost:9200 |
| Qdrant | http://localhost:6333 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 (admin/admin) |

## Layout

```
docker/     compose, Debezium connector image + config, Prometheus/Grafana provisioning
db/         source schema
services/   indexer, dlt_replayer, query_api (Phase 1+)
common/     shared config
eval/       recall / freshness / leakage evaluation (Phase 6)
tests/
```

Dev setup: `python -m venv .venv && source .venv/bin/activate && pip install -e '.[dev]'`
