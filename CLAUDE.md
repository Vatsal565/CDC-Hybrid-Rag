# CLAUDE.md

Real-time CDC-driven hybrid search and RAG platform: Postgres changes stream through Debezium and Kafka (Avro) into OpenSearch (BM25) and Qdrant (vectors); a query API applies tenant/ACL filters, fuses results with RRF, reranks, and has Claude write a cited answer.

- Goals and problem: `docs/project_idea.md`
- Components: `docs/architecture.md`
- Design decisions and phases: `docs/implementation_plan.md` (section 3 is the source of truth for write-path and security rules)
- Dataset choice: `docs/dataset.md` (HERB primary, CQADupStack for recall@k)

## Commands

Run from the repo root.

| Command | What it does |
|---|---|
| `make up` | Start the stack and register the Debezium connector (waits for Kafka Connect) |
| `make down` | Stop the stack, keep data |
| `make migrate` | Apply `db/schema.sql` to the running Postgres (idempotent; upgrades existing tables) |
| `make seed` | `make migrate`, then load HERB (38,570 rows, 6 tenants) via `scripts/load_herb.py`; re-runs insert nothing |
| `make topics` | List Kafka topics |
| `make register` | Re-register the connector from `docker/connectors/*.json` |
| `make logs` | Follow container logs |
| `make indexes` | Create the OpenSearch `chunks` + `doc_versions` indexes and the Qdrant `chunks` collection (idempotent); also checks existing mappings and blocks OpenSearch auto-create for them |
| `make reindex` | **Destructive:** drops both indexes, the Qdrant collection and the `indexer` consumer group; the next `make indexer` replays the topic (~100s). Refuses while the indexer runs. Ask before running. |
| `make indexer` | Run the indexer on the host: Kafka CDC events -> OpenSearch + Qdrant. Ctrl-C (SIGTERM) stops it after the current batch; first run backfills the topic (~100s) |
| `make lint` / `make test` | `ruff check .` / `pytest` (activate `.venv` first). Tests in `test_stores_live.py` use throwaway indexes and skip when the services are down |
| `make smoke` or `/smoke` | End-to-end check: insert/update/delete a row; verify Kafka events and, if the indexer runs, both indexes plus skipped stale replays, with latencies (`scripts/smoke.py`) |
| `python scripts/replay_check.py --mode over\|rebuild` | Phase 1 replay check: `over` needs the indexer stopped; `rebuild` compares a full re-index in throwaway indexes |
| `python scripts/bench_embed.py` | Embedding throughput and single-chunk latency on this machine |
| `make reset` | **Destructive:** wipes all volumes. Ask before running. |

Compose commands outside make: `docker compose -f docker/docker-compose.yml --env-file .env <cmd>`.

## Local services

| Service | Host | Notes |
|---|---|---|
| Postgres | `localhost:5433` | `app`/`app`, db `appdb`. 5433 because a native PostgreSQL 18 owns 5432 on this machine. |
| Kafka | `127.0.0.1:9092` | Advertised as 127.0.0.1, not localhost (localhost also resolves to `::1`, which has no listener). `kafka:29092` inside the compose network. CDC topic has unlimited retention (`scripts/ensure-topics.sh`, run by `make up`) |
| Schema Registry | `localhost:8081` | BACKWARD compatibility |
| Kafka Connect | `localhost:8083` | connector `postgres-documents`, slot `cdc_hybrid_rag` |
| OpenSearch | `localhost:9200` | security plugin disabled; indexes `chunks` (BM25, `text.exact`/`title.exact` keep ids like `CUST-0001` whole) and `doc_versions` |
| Qdrant | `localhost:6333` | v1.19 (keep within one minor of `qdrant-client`); collection `chunks`, 384-dim cosine; dashboard at `/dashboard` |
| Prometheus / Grafana | `localhost:9090` / `localhost:3000` | Grafana `admin`/`admin` |

All ports bind to `127.0.0.1` only: none of these services has authentication enabled. CDC topic: `cdc.public.documents`. DLT: `cdc.public.documents.dlt`. Python services run on the host, not in compose: query API metrics on 8000, indexer on 8001.

## Layout

- `docker/`: compose, Kafka Connect image, connector config, Prometheus/Grafana provisioning
- `db/schema.sql`: source table `documents`; runs automatically on a fresh `pgdata` volume, and `make migrate` re-applies it. Keep every statement idempotent (`IF NOT EXISTS`).
- `data/herb/`: downloaded HERB dataset (gitignored, CC BY-NC 4.0). Rows have `source_type` and `source_id = <Product>/<artifact id>`, matching HERB question citations.
- `services/indexer`: `worker.py` (Kafka loop, offset commits) -> `processor.py` (version-guarded batch logic, plan decisions #2-#4) -> `stores.py` (OpenSearch/Qdrant/doc_versions). `events.py` parses Debezium envelopes, `chunking.py` splits bodies (200 words, 40 overlap), `embedder.py` wraps bge-small on MPS, `indexes.py` defines mappings.
- `services/dlt_replayer`, `services/query_api`: Phase 2 and Phase 3
- `common/`: shared config (`common/config.py`, env vars with defaults)
- `eval/`: recall, freshness, leakage evaluation
- `scripts/`: connector registration, HERB loader (`load_herb.py`), smoke test, replay check, embedding benchmark

## Rules that must not break

From `docs/implementation_plan.md` section 3:

- **Versioning (#2):** version = Debezium `source.lsn`. Check the `doc_versions` record before writing; skip if `incoming <= stored`; write the version record last. Deletes keep their record with `deleted: true`.
- **Single writer (#2):** only the indexer writes to OpenSearch and Qdrant. `dlt_replayer` republishes to the main topic.
- **Updates and deletes (#3):** upsert new chunks, then delete `doc_id = X AND lsn < incoming`. Act on `op=d`; ignore the null-value tombstone after it (valid only while the topic keeps full history, not under compaction).
- **Commits (#4):** manual offset commits, only after both stores and the version record succeed, or after the event is safely in the DLT. Commit explicit per-partition offsets, and never apply messages from partitions revoked mid-batch (`services/indexer/offsets.py`). `doc_versions` writes use the LSN as OpenSearch's external version; chunk writes stay unversioned.
- **Fail closed:** TRUNCATE, unknown ops, a missing LSN, a blank tenant, NULL/blank ACL entries and Debezium's TOAST placeholder raise `BadEvent` and stop the indexer (DLT in Phase 2). Store errors are `StoreError` with ids and error types only, never row content.
- **Security (#5):** tenant and principals come only from the auth context, never the request body. The same filter applies inside both searches; never post-filter. Empty ACL means visible to nobody.

## Subagents (`.claude/agents/`)

- `pipeline-reviewer`: after changes to the indexer, DLT handling or replayer
- `tenant-isolation-auditor`: after changes to the query API, filters, auth, or chunk metadata
- `stack-doctor`: when the stack won't start or events aren't flowing
- `retrieval-evaluator`: to run or interpret evaluation results

## Conventions

- Python 3.11+ (local `.venv` is 3.13; CI runs 3.11), ruff with line length 100. Kafka via `confluent-kafka`, API via FastAPI.
- Dev setup: `python3 -m venv .venv && .venv/bin/pip install -e '.[dev]'`.
- A PostToolUse hook (`.claude/hooks/ruff-python.sh`) runs `ruff format` and `ruff check --fix` on every Python file edited in the repo; problems ruff can't fix come back as hook errors to fix. Add an import in the same edit as its first use: `--fix` deletes imports that are unused at the moment the hook runs.
- Keep Python 3.11 compatible (CI): e.g. no `itertools.batched` (3.12+); `services/indexer/stores.py` has a local one.
- Unit tests must not need the dataset, the stack or heavy libraries (CI installs only ruff and pytest); live tests skip themselves when services are unreachable.
- New settings go in `common/config.py` as env vars with defaults, and in `.env.example`.
- `.env` is gitignored; never commit secrets (`ANTHROPIC_API_KEY`).

## Gotchas

- The shell is zsh: quote URLs containing `?`, and don't store commands in variables (no word splitting).
- `make up` gives Kafka Connect 180s to answer, then fails; check `docker compose ... ps -a`.
- Kafka keeps its data in the `kafkadata` volume, so topics and Connect offsets survive `make down`; only `make reset` wipes them.
- The indexer refuses to start if `doc_versions` exists but a chunk store is missing, if a mapping drifted, or if its committed offset fell below Kafka's retention. Each error says to `make reindex`.
- `db/schema.sql` has CHECK constraints: a blank `tenant_id` or a NULL/blank ACL principal is rejected by Postgres itself.
- A `TRUNCATE documents` reaches the indexer (`skipped.operations=none`) and stops it; rebuild with `make reindex`.
- Broker auto-create is on: consuming a topic that doesn't exist yet creates it with 1 partition.
- Never stop or reconfigure the native PostgreSQL 18 (`/Library/PostgreSQL/18`) without asking.
- Homebrew Python re-execs as `.../Python.app/.../Python`, so `pgrep -f 'python -m services.indexer'` (lowercase) finds nothing; use `pgrep -f services.indexer`.
- The indexer's consumer group is `indexer`; check lag with `kafka-consumer-groups --describe --group indexer` (see stack-doctor). Its log line `max commit->indexed lag` is huge during a backfill (old commits) and should be under ~1s when live.
