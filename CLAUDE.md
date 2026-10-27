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
| `make canary` | Update the canary row (tenant `__canary__`) every 10s. The query API serves only while the canary is fresh in both stores, so run it next to `make indexer` |
| `make api` | Query API on `127.0.0.1:8000` (`POST /search`, `GET /healthz`, `/metrics`, docs at `/docs`) with HS256 dev tokens (`AUTH_DEV_MODE=1`). Needs `make indexer` and `make canary` |
| `make ui` | Demo console on `127.0.0.1:8090` (`services/demo_ui`): Ask (streamed, cited answers), Search (BM25, vector and hybrid side by side), Live change (writes a note in the reader's tenant, then revokes, restores and deletes it, timing Postgres, the API and each index), System (pipeline figures). Mints dev tokens for HERB readers and calls the API like any client; needs `make api`. Deep links: `#search?q=CUST-0047`, `#ask?q=...&as=eid_...`. Demo rows have `source_type = 'demo-ui'` and are deleted at startup and on exit |
| `python scripts/mint_token.py eid_9b023657` | Dev token for a HERB employee (tenant = org, groups = product teams); `--sub/--tenant/--group` for anything else, `--list` for examples, `--ttl` up to 3600 (default 900). Use as `Authorization: Bearer <token>` |
| `POST /answer` | Phase 4: cited answer from the caller's passages (`stream: true` for SSE). Uses the first working model of `LLM_MODELS` (ordered; falls back on rate limit/outage; models with a blank key are skipped). Needs at least one of `GROQ_API_KEY`/`GEMINI_API_KEY` (free) or `ANTHROPIC_API_KEY` (paid), else 503 naming the variables. Sends passages to the provider: free tiers may train on them |
| `make llm-check` | Opt-in **real** calls to every configured model (`tests/test_llm_live.py`, `RUN_LIVE_LLM=1`): each answers, streams, follows the citation protocol, can't emit an injected link; failover over a real 404; provider errors stay content-free. Spends free-tier quota; load keys first (`set -a; source .env; set +a`). A busy provider (429/503) skips; 404/401 fails. `make test` and CI skip it |
| `make answer-check` | Phase 4 check of the running API's `/answer` with real models (`scripts/answer_check.py`): citations map to Postgres rows the caller may see, other tenants only cite their own, SSE ends in `done`, 401/422 at the boundary; unanswerable refusals are reported, not asserted. Needs indexer, canary, api and a key. Exit 2 = every model rate limited |
| `python -m eval.model_probe` | Same prompt (real retrieval + rerank) to several models, with a summary per model; how `LLM_MODELS` was ordered. Loads the embedder and reranker (stop `make api` if short of memory) |
| `make search-check` | Phase 3 done-when check against the running API: fixed exact-id and paraphrase queries (`eval/search_check.json`) in every mode |
| `make observe-up` | Phase 5: start Prometheus, Pushgateway and Grafana (not needed for anything else). Grafana `admin`/`admin` at `localhost:3000`: one dashboard, "CDC hybrid RAG - lag, freshness, latency, recall". Needs the indexer (metrics on `127.0.0.1:8001`), canary and API running to have data |
| `python scripts/search_check.py --push` | Same check, then pushes the hit rates (12 queries, k=10) to the Pushgateway (`suite=search_check`; the dashboard's recall panel and stat use `suite=golden` from `make recall`) |
| `make recall` | Recall of the running API on all 815 answerable HERB questions (`eval/recall.py`), per mode and question type: hit@5/10/20 (a relevant doc, i.e. one HERB cites, among the top k results) and MRR@20. `ARGS='--push'` sends suite `golden` to the Pushgateway (dashboard); `ARGS='--limit 5'` keeps every 5th question per type; `ARGS='--suite ids'` (or `all`) asks the exact-ID and mixed queries of `eval/golden_ids.py` instead (or as well; `--per-kind N`, default 25). ~4 min, no LLM quota. Needs indexer, canary, api |
| `make eval` | Phase 6: one results table for the four goals (`eval/run.py`): freshness (`eval/freshness.py`), recall (`--suite all`), tenant isolation (`eval.leakage --skip-outages`, with `/answer` context and fuzz queries) and DLQ recovery (`reliability_check.py --skip-outages --skip-schema-change`), each in its own process. ~12 min; writes and deletes test rows (tenants `eval-fresh`, `leak-a`, `leak-b`), makes 10 `/answer` calls (`ARGS='--answers 0'` skips them), stops nothing. `ARGS=--quick` asks less; `ARGS=--full` adds the outage sections and the schema change (**stops Qdrant, then OpenSearch; alters `documents`**): ask first. `--push` pushes recall; `--only freshness,dlq`; `--out PATH` saves the numbers. Needs indexer, canary, api |
| `make freshness` | Phase 6 freshness benchmark alone (`eval/freshness.py`): writes rows at a steady rate (`ARGS='--rows 200 --rate 10'`, tenant `eval-fresh`, deleted afterwards), polls both stores with filtered searches, prints commit -> searchable p50/p95/p99 (target p95 < 5s), checks the API finds them, times the delete. Needs indexer, canary, api |
| `make alerts-drill` | Fires the parked-event and paused-indexer alerts in real Prometheus with the real indexer loop on a throwaway DLT topic (`scripts/alerts_drill.py`; the docstring says which temporary scrape job to add). Touches neither the live DLT nor the stack |
| `make dashboard` | Regenerate `docker/grafana/dashboards/pipeline.json` from `scripts/build_dashboard.py`. Edit the script, never the JSON (a test fails if they differ) |
| `make alerts-check` | `promtool` check + unit tests of `docker/prometheus/alerts.yml` (`alerts_test.yml`); needs Docker, not the stack; runs in CI |
| `make leakage` | Phase 3 leakage suite (`eval/leakage.py`), judged by Postgres, through the API and the index filters alone. Sections: 1 sweep (with fuzz queries from `eval/fuzz.py`), 2 `/answer` context (the passages sent to the model, from the stream's `context` event; `--answers N`, default 10, 0 skips; spends LLM calls), 3 adversarial, 4 synthetic rows, 5 outages. `ARGS=--read-only`: sections 1-3 (no writes); `--skip-outages`: 1-4. The full run writes test rows (tenants `leak-a`/`leak-b`, deleted afterwards) and **stops Qdrant, then OpenSearch**. Ask before the full run |
| `make lint` / `make test` | `ruff check .` / `pytest` (activate `.venv` first). Tests in `test_stores_live.py` use throwaway indexes and skip when the services are down |
| `make smoke` or `/smoke` | End-to-end check: insert/update/delete a row; verify Kafka events and, if the indexer runs, both indexes plus skipped stale replays, with latencies (`scripts/smoke.py`) |
| `python scripts/replay_check.py --mode over\|rebuild` | Phase 1 replay check: `over` needs the indexer stopped; `rebuild` compares a full re-index in throwaway indexes. Both refuse while the canary writes |
| `python scripts/bench_embed.py` | Embedding throughput and single-chunk latency on this machine |
| `make dlt-list` | Show events parked in the dead-letter topic: offset, status (pending/replayed), doc, LSN, hidden, error |
| `make dlt-replay` | Re-send pending parked events to the CDC topic on their original partitions (`ARGS='--doc-id 7'`, `ARGS=--dry-run`). Writes to Kafka: ask first. Fix the cause before replaying |
| `make reliability` | Phase 2 check (29 checks, ~65s) on throwaway topics/indexes. **Briefly stops the Qdrant and OpenSearch containers** (the live indexer pauses and resumes); the schema-change step needs the indexer running and alters `documents` (ADD then DROP a column). Ask first. `ARGS='--skip-outages --skip-schema-change'` runs only the DLT scenarios 1-4 (18 checks, ~40s, stops nothing; what `make eval` reruns) |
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
| Qdrant | `localhost:6333` | v1.19 (keep within one minor of `qdrant-client`); collection `chunks`, 768-dim cosine (EmbeddingGemma); dashboard at `/dashboard` |
| Prometheus / Pushgateway / Grafana | `localhost:9090` / `localhost:9091` / `localhost:3000` | Grafana `admin`/`admin`; alerts at `localhost:9090/alerts` (no Alertmanager: nothing is sent anywhere) |

All ports bind to `127.0.0.1` only: none of these services has authentication enabled. CDC topic: `cdc.public.documents`. DLT: `cdc.public.documents.dlt`. Python services run on the host, not in compose: query API (and its `/metrics`) on 8000, indexer metrics on 8001 (Phase 5).

## Layout

- `docker/`: compose, Kafka Connect image, connector config, Prometheus/Grafana provisioning
- `db/schema.sql`: source table `documents`; runs automatically on a fresh `pgdata` volume, and `make migrate` re-applies it. Keep every statement idempotent (`IF NOT EXISTS`).
- `data/herb/`: downloaded HERB dataset (gitignored, CC BY-NC 4.0). Rows have `source_type` and `source_id = <Product>/<artifact id>`, matching HERB question citations.
- `services/indexer`: `worker.py` (wiring: clients, decoder, signals) -> `loop.py` (consume/apply/commit; pause-and-retry on outages; isolate and park bad events) -> `processor.py` (version-guarded batch logic, plan decisions #2-#4) -> `stores.py` (OpenSearch/Qdrant/doc_versions). `failures.py` classifies errors (systemic/poison/fatal), `dlt.py` parks events (`Parker`) and hides their docs (`Hider`), `errors.py` holds exception types, `events.py` parses Debezium envelopes, `chunking.py` splits bodies (200 words, 40 overlap), `embedder.py` wraps the embedding model on MPS (`embed` for documents, `embed_queries` for queries; uses the model's own prompts when it has them), `indexes.py` defines and checks mappings. `metrics.py` (its Prometheus metrics) and `telemetry.py` (consumer-lag and pending-DLT gauges, asked of Kafka at most every few seconds; a failing one is logged once and never stops the indexer).
- `services/dlt_replayer`: lists and replays parked events (never writes to the stores)
- `services/query_api`: `app.py` (FastAPI: auth dependency, strict request/response models, `build()` wiring and startup refusals) -> `search.py` (gate, filter, retrieve, Postgres re-check, ranks) -> `retrieval.py` (parallel BM25 + vector, BM25 score cut, RRF; no client imports) -> `stores.py` (OpenSearch/Qdrant reads, field checks, canary probes). `answer.py` (`/answer`: candidates -> rerank -> prompt -> checked citations), `rerank.py` (cross-encoder, reorders only), `llm.py` (LiteLLM: `LLM` is one model, `FallbackLLM` the ordered chain with per-model cooldown, built by `build_llm` from `LLM_MODELS`; each reply names the model that answered). `recheck.py` (Postgres visibility, read-only pool), `health.py` (indexer-health gate). `metrics.py` (stage timings, recheck drops); `health.GateCollector` exports the gate's canary ages and serving state when Prometheus scrapes.
- `services/canary`: writes the canary row every `CANARY_INTERVAL_S`
- `services/demo_ui`: dev-only console (`app.py` server, `static/` page in plain HTML/CSS/JS). It holds the dev secret server-side and proxies `/search` and `/answer`; the browser never sees a token. Its Live change endpoints touch only rows it wrote and return ACLs and counts, never content. Loopback only
- `common/`: shared config (`common/config.py`, env vars with defaults), `auth.py` (JWT -> `Caller`), `filters.py` (the one tenant/ACL filter, both store forms), `canary.py` (canary constants)
- `eval/`: `directory.py` (HERB employees as callers), `leakage.py` (leakage suite), `search_check.json`, `recall.py` (golden-set recall), `golden_ids.py` (exact-ID and mixed queries from the seeded rows), `publish.py` (pushes recall to the Pushgateway), `freshness.py` (commit -> searchable benchmark), `fuzz.py` (hostile query strings for the leakage sweep), `run.py` (`make eval`: runs the four goals' steps, prints the table).
- `scripts/`: connector registration, HERB loader (`load_herb.py`), smoke test, replay check, embedding benchmark

## Rules that must not break

From `docs/implementation_plan.md` section 3:

- **Versioning (#2):** version = Debezium `source.lsn`. Check the `doc_versions` record before writing; skip if `incoming <= stored`; write the version record last. Deletes keep their record with `deleted: true`.
- **Single writer (#2):** only the indexer writes to OpenSearch and Qdrant. `dlt_replayer` republishes to the main topic.
- **Updates and deletes (#3):** upsert new chunks, then delete `doc_id = X AND lsn < incoming`. Act on `op=d`; ignore the null-value tombstone after it (valid only while the topic keeps full history, not under compaction).
- **Commits (#4):** manual offset commits, only after both stores and the version record succeed, or after the event is safely in the DLT. Commit explicit per-partition offsets, and never apply messages from partitions revoked mid-batch (`services/indexer/offsets.py`). `doc_versions` writes use the LSN as OpenSearch's external version; chunk writes stay unversioned.
- **Failure handling (Phase 2):** `failures.classify` decides. *Systemic* (a store, Kafka or Schema Registry unavailable): pause and retry the batch, commit nothing, park nothing. *Poison* (bad row, malformed message, a store's 4xx for one doc): park in `cdc.public.documents.dlt` and apply the rest; errors the classifier doesn't recognise are retried 5 times first (`failures.unexplained`). *Fatal* (TRUNCATE, an event whose document can't be identified, a 409 from another writer, broken indexes, a rebuilt or rewound Postgres, a permanent DLT write error): stop. Parked records keep the original bytes; headers and logs are content-free (`failures.describe`); offsets commit only after the DLT write is acknowledged.
- **Hide rather than stale:** a parked event newer than the doc's recorded version deletes the doc's chunks from both stores and moves its version to `lsn - 1` (`hidden: true`), so only a replay of that event or a newer change brings it back. Unknown-LSN parks move an existing hidden marker forward; unknown-LSN *replayed* copies change nothing. Recover with `make dlt-list` then `make dlt-replay` after fixing the cause.
- **Stores are written one at a time:** upsert then delete-older per store, then the version record. A long partial outage can leave the readable store stale; that is handled at query time (Phase 3 health gate), not by hiding on the write path.
- **Fail closed:** blank tenant, NULL/blank ACL entries, a missing LSN and Debezium's TOAST placeholder are `BadEvent` (parked); TRUNCATE and unknown ops are fatal. Store errors are `StoreError` with ids, statuses and error types only, never row content.
- **Security (#5):** tenant and principals come only from the auth context, never the request body. The same filter applies inside both searches; never post-filter. Empty ACL means visible to nobody.
- **Query side (Phase 3):**
  - Identity only from a verified JWT (`common/auth.verify`): HS256 pinned; `exp`, `iat`, `aud`, `iss`, `sub`, `tenant`, `groups` required; lifetime at most `AUTH_MAX_TTL_S` (1h, which also bounds how long a removed group keeps working). Blank or padded values, a `sub` like `group:X`, and `__` tenants (internal: the canary) are 401s. Principals keep their exact case. Dev mode answers loopback callers only.
  - Filters only from `common/filters.build(caller, ...)`, which raises rather than return a filter without tenant and ACL. Request bodies are `extra="forbid"`.
  - Store reads are filtered searches on exact index names: no get/mget/retrieve by id, no `query_string`, no wildcards; never request `acl`, `tenant_id` or vectors. Responses carry ranks, never scores.
  - Every result set is re-checked against Postgres (row exists, tenant, ACL overlap) before it is cut to `k`, and per-retriever ranks are recounted among visible results; `/answer` reuses `SearchService.candidates` (never the stores directly).
  - No single-store fallback: a store, Postgres or the gate failing is a 503 in every mode. The gate refuses while the canary is older than `REVOCATION_SLA_S` (30s) or dated in the future in either store, or `tenant_id`/`acl` aren't plain keyword fields. No result cache exists; adding one needs invalidation bounded by the SLA.
  - Logs carry doc ids and error types only; the query text travels in the POST body so access logs never hold it.
- **Answers (Phase 4):** passages reach the model only from `SearchService.candidates`; the rerank step reorders and cuts, never adds. The prompt marks passages as untrusted data and `defang`s `<` and `>` in passage text and titles, so a passage can't write an `<excerpt>` tag of its own to forge a source. URLs and markdown link/image targets in the answer are removed unless the URL appears in a passage (`neutralize_links`; streamed tokens go through `LinkGuard`, same result), so a passage can't make the answer carry other passages out in a URL a client fetches. Citation markers are checked against the passages actually sent: invented numbers are stripped and an answer with no valid citation is `not_found`; with no passages the model is not called. `LLMUnavailable`/`LLMRateLimited` carry the exception type and HTTP status only, never the provider's message (it can echo the prompt). `llm.litellm_quiet()` turns off LiteLLM's own logging (its error logs can echo the request) and the API refuses to start, and `/answer` refuses to send, if any LiteLLM callback/exporter is configured. HTTP error details name the model's key variable (dev convenience; genericise before exposing beyond dev). The request body is `extra="forbid"` (no tenant, mode, k, model or system prompt from the caller).

- **Metrics (Phase 5):** each process exports only its own metrics (`services/indexer/metrics.py`, `services/query_api/metrics.py`; a test checks). Labels are low-cardinality and content-free: never a tenant, user, doc id, query or model output. The indexer serves `/metrics` on `127.0.0.1:INDEXER_METRICS_PORT`; the API on `/metrics/`. The dashboard and `docker/prometheus/alerts.yml` may query only metrics the code exports (`tests/test_metrics.py`), so renaming one means updating both. Freshness (`indexer_freshness_seconds`) is commit -> written to both stores and excludes snapshot reads and DLT replays; events committed while the indexer was down are indexed late, so a restart shows as a freshness spike (that is real lateness, not noise). Recall is pushed by the evaluation, not served by a service. A counter must exist at 0 before its first event for `increase()` alerts to see that event: pre-initialise any label values an alert depends on (`indexer/metrics.py`).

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
- Unit tests must not need the dataset, the stack or heavy libraries (CI installs ruff, pytest, pyjwt, fastapi, httpx and prometheus-client); live tests skip themselves when services are unreachable. Keep client libraries (opensearch-py, qdrant-client, psycopg, torch) out of modules the unit tests import, e.g. `retrieval.py` and `search.py`.
- New settings go in `common/config.py` as env vars with defaults, and in `.env.example`.
- `.env` is gitignored; never commit secrets (`ANTHROPIC_API_KEY`).

## Gotchas

- The shell is zsh: quote URLs containing `?`, and don't store commands in variables (no word splitting).
- `make up` gives Kafka Connect 180s to answer, then fails; check `docker compose ... ps -a`.
- Kafka keeps its data in the `kafkadata` volume, so topics and Connect offsets survive `make down`; only `make reset` wipes them.
- The indexer refuses to start if `doc_versions` exists but a chunk store is missing (or is missing while the stores hold data), if a mapping drifted, if its committed offset fell below Kafka's retention, or if the DLT topic would expire or reject records. Those errors say to `make reindex`. If Postgres was rebuilt (`system_identifier` changed) or restored to an earlier point (WAL behind the recorded LSNs), it says `make reset` instead: the CDC topic still holds the old database's events. Fields added to a mapping are added in place on startup.
- `paused: ... retrying in Ns` in the indexer log means a store is unreachable; it resumes by itself. `parked ... (doc N, ..., hidden)` means doc N is unsearchable until its event is replayed or a newer change arrives.
- `db/schema.sql` has CHECK constraints: a blank `tenant_id` or a NULL/blank ACL principal is rejected by Postgres itself.
- A `TRUNCATE documents` reaches the indexer (`skipped.operations=none`) and stops it; rebuild with `make reindex`.
- Broker auto-create is on: consuming a topic that doesn't exist yet creates it with 1 partition.
- `/search` answering 503 `index behind: canary age ...` means the canary or the indexer isn't running (or a store is down); `curl localhost:8000/healthz` shows the ages. The API refuses to start without `AUTH_DEV_MODE=1` (`make api` sets it) or if `tenant_id`/`acl` aren't keyword fields.
- The dev signing secret is generated once into `.auth-dev-secret` (gitignored); tokens from `mint_token.py` work only against an API reading the same file (or the same `AUTH_SECRET`).
- Provider keys (`GEMINI_API_KEY`, `GROQ_API_KEY`, `ANTHROPIC_API_KEY`) are read from the environment, so load `.env` before `make api`; a blank value counts as missing. Never pass `num_retries` to LiteLLM: it imports an optional package (`tenacity`) and raises a bare `Exception` that hides the real status (429/503), which breaks fallback; failover is `FallbackLLM`'s job. Per-provider parameters are in `llm.provider_params` (Gemini 3+ deprecates `temperature` and needs `reasoning_effort="low"` or hidden thinking eats `max_tokens`). Providers retire models (Groq `llama-3.3-70b-versatile` is 404 here; Gemini Pro has no free quota): list what a key offers before editing `LLM_MODELS`. When every model is rate limited `/answer` is 429 with `Retry-After`.
- Python services read environment variables, not `.env`: run `set -a; source .env; set +a` first (otherwise they use the bge-small defaults, and `make reindex` would recreate Qdrant at 384 dims). Changing `EMBEDDING_MODEL` needs `make reindex`. The model is gated on Hugging Face. On a Mac short of memory, the indexer can stall after a Kafka session timeout: lower `EMBED_BATCH_SIZE` and restart it.
- Never stop or reconfigure the native PostgreSQL 18 (`/Library/PostgreSQL/18`) without asking.
- Homebrew Python re-execs as `.../Python.app/.../Python`, so `pgrep -f 'python -m services.indexer'` (lowercase) finds nothing; use `pgrep -f services.indexer`.
- The indexer's consumer group is `indexer`; check lag with `kafka-consumer-groups --describe --group indexer` (see stack-doctor). Its log line `max commit->indexed lag` is huge during a backfill (old commits) and should be under ~1s when live.
