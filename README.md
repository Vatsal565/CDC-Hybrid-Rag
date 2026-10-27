# Real-Time CDC-Driven Hybrid Search & RAG Platform

Postgres changes stream through Debezium and Kafka into a hybrid index (OpenSearch BM25 + Qdrant vectors), queried with tenant/ACL filtering, RRF fusion, reranking and an LLM-grounded answer.

- An edit, delete or permission change in Postgres is searchable (or gone) in about a second.
- Every search is filtered to the caller's tenant and groups inside both indexes, then re-checked against Postgres.
- If either index falls behind or goes down, the API refuses to answer rather than serve stale results.

Docs:
- [Project idea](docs/project_idea.md)
- [Architecture](docs/architecture.md)
- [Implementation plan and status](docs/implementation_plan.md)
- [Dataset](docs/dataset.md)
- [Embedding bake-off](docs/embedding_bakeoff.md)

Status: Phases 0-5 done (CDC pipeline, indexer, reliability/DLT, query API with hybrid search and security checks, rerank + grounded cited answers, observability). Phase 6 (evaluation against the stated goals) is next.

## Run it from scratch on a new machine

### 1. Prerequisites

| Need | Notes |
|---|---|
| Docker Desktop (or Docker Engine + Compose v2) | Give it at least **6 GB of memory** (Settings -> Resources). |
| Python **3.11 or newer** | Check with `python3 --version`. On macOS: `brew install python@3.13`, then use `python3.13` below. |
| git, make, curl | Preinstalled on macOS (`xcode-select --install` if missing). |
| ~15 GB free disk | Docker images, the HERB dataset, the embedding model. |
| Free ports | 5433, 9092, 8081, 8083, 9200, 6333, 6334, 9090, 3000, 8000 (all bound to 127.0.0.1). |

- **Linux only:** OpenSearch needs `sudo sysctl -w vm.max_map_count=262144`.
- **Windows:** use WSL2 and run everything inside it.

### 2. Clone and install the Python environment

```bash
git clone https://github.com/Vatsal565/CDC-Hybrid-Rag.git
cd CDC-Hybrid-Rag
python3 -m venv .venv              # or: python3.13 -m venv .venv
source .venv/bin/activate          # do this in every new terminal
pip install -e '.[dev]'
```

### 3. Start the infrastructure

```bash
make up
```

- **What it does:** creates `.env` from `.env.example`, builds the Kafka Connect image with Debezium, starts Postgres, Kafka, Schema Registry, Kafka Connect, OpenSearch, Qdrant, Prometheus and Grafana, creates the Kafka topics, and registers the Debezium connector.
- **How long:** the first run downloads images and takes a few minutes. It ends with `registered connector: postgres-documents`.

Check that everything is up:

```bash
docker compose -f docker/docker-compose.yml --env-file .env ps   # all running; most say (healthy)
curl -s http://localhost:8083/connectors/postgres-documents/status   # connector and task RUNNING
```

### 4. Load the data

```bash
make seed
```

- Downloads the HERB dataset from Hugging Face into `data/herb/` (first run only).
- Loads 38,570 rows across 6 tenants into Postgres. Debezium streams every row into Kafka as it is inserted.
- Safe to re-run: existing rows are skipped.
- HERB is CC BY-NC 4.0 and stays out of git. If the download asks for a login, run `hf auth login` first.
- **Embedding model:** `google/embeddinggemma-300m` is gated. Accept the license at https://huggingface.co/google/embeddinggemma-300m with your Hugging Face account and run `hf auth login` before the first `make indexer`.

### 5. Start the three services, each in its own terminal

Every terminal first needs `cd CDC-Hybrid-Rag && source .venv/bin/activate`.

```bash
make indexer   # terminal 1: Kafka -> OpenSearch + Qdrant
make canary    # terminal 2: health-check row, updated every 10 s
make api       # terminal 3: query API on http://127.0.0.1:8000
```

- **Indexer:** the first run downloads the embedding model (EmbeddingGemma-300M, ~1.2 GB) and backfills all 40,674 chunks. That takes roughly 20-50 minutes on Apple Silicon (GPU), longer on CPU, and it needs memory: if the Mac swaps, the indexer's Kafka session can time out and stall (restart it; it resumes), so lower `EMBED_BATCH_SIZE` and close heavy apps. It is caught up when its log shows `max commit->indexed lag` under ~1 s.
- **API:** answers only while the canary is fresh in both indexes, so start it after the indexer has caught up and the canary is running.
- **Stopping:** Ctrl-C stops any of them cleanly.

### 6. Check that it works

In a fourth terminal (venv activated):

```bash
curl -s http://127.0.0.1:8000/healthz       # {"serving":true, ...}
make smoke                                  # insert/update/delete a row; checks Kafka and both indexes
make test                                   # 201 unit and live tests
make search-check                           # exact ids and paraphrases through the API, every mode
make answer-check                           # /answer with real models: citations map to rows the caller may see
make llm-check                              # opt-in real calls to each configured model (spends free-tier quota)
make leakage ARGS=--read-only               # tenant/ACL leakage sweep, judged by Postgres (no writes)
make eval                                   # Phase 6: freshness, recall, isolation, DLQ recovery in one table (~12 min)
```

- **Expected:** everything prints PASS.
- **Embedding model:** `search-check` passes with EmbeddingGemma (paraphrases 5/6; bge-small managed 3/6). See [the bake-off](docs/embedding_bakeoff.md).
- **Env vars:** the Python services read environment variables, not `.env`. Run `set -a; source .env; set +a` in each terminal, or the services fall back to the defaults (bge-small).

Heavier checks (ask before running these on a shared stack):

| Command | What it does | Side effects |
|---|---|---|
| `make reliability` | DLT, retries and outages, on throwaway topics and indexes | Briefly stops Qdrant and OpenSearch |
| `make leakage` | Full leakage suite | Writes test rows (then deletes them) and stops Qdrant, then OpenSearch |
| `make eval ARGS=--full` | `make eval` plus the outage sections and the schema change | Stops Qdrant, then OpenSearch; adds and drops a column on `documents` |

### 7. Try a search

Get a token for a HERB employee: `--list` shows examples, and tokens last 15 minutes by default (`--ttl` up to 3600).

```bash
python scripts/mint_token.py --list
TOKEN=$(python scripts/mint_token.py eid_9b023657)    # tenant slack, teams ActionGenie + SearchFlow
curl -s -X POST http://127.0.0.1:8000/search \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"query": "ActionGenie PR 2796 collaborative alert management", "mode": "hybrid", "k": 5}'
```

- **Modes:** `hybrid` (default), `bm25` or `vector`. Optional `since`/`until` filter on `updated_at`, e.g. `"since": "2024-01-01T00:00:00Z"`.
- **In the browser:** http://127.0.0.1:8000/docs, then **Authorize** and paste the token only, without `Bearer`.

### 8. Ask a question (`/answer`)

`POST /answer` retrieves with the same tenant/ACL-filtered hybrid search, reranks the top 20 with a cross-encoder, and has an LLM write an answer from the best 5 passages, citing them as `[1]`, `[2]`. Citations are checked server-side: numbers the model invents are removed, and an answer left with no valid citation is refused (`"status": "not_found"`).

**Models and automatic fallback.** The LLM goes through [LiteLLM](https://docs.litellm.ai). `LLM_MODELS` in `.env` is an ordered list, best first. `/answer` uses the first model that works and moves down the list when one is rate limited, overloaded, timing out or failing, so a free tier running out of quota doesn't stop answers. You need a key for only one provider; models whose key is blank are skipped.

| Order | Model | Provider | Key variable | Cost |
|---|---|---|---|---|
| 1 | `anthropic/claude-sonnet-5-5` | Anthropic | `ANTHROPIC_API_KEY` | Paid, optional |
| 2 | `groq/openai/gpt-oss-120b` | Groq | `GROQ_API_KEY` ([get one](https://console.groq.com/keys)) | Free tier |
| 3 | `gemini/gemini-3.8-flash` | Google AI Studio | `GEMINI_API_KEY` ([get one](https://aistudio.google.com/apikey)) | Free tier |
| 4 | `groq/qwen/qwen3.8-27b` | Groq | `GROQ_API_KEY` | Free tier |
| 5 | `gemini/gemini-2.5-flash` | Google AI Studio | `GEMINI_API_KEY` | Free tier |

- **How the order was chosen:** by running real grounded HERB questions through each model (details in the plan, Phase 4). It is a small sample, so treat it as a sensible default, not a ranking. Providers alternate so one provider's outage or quota doesn't take out the whole list.
- **Cooldown:** a model that fails is skipped for `LLM_COOLDOWN_S` (60 s) so the next requests don't wait out its timeout again. If all are cooling down they are tried anyway.
- **Streaming** can switch models only before the first token; a failure after that ends the stream with an `error` event.
- **Which model answered:** the response's `model` field (and the `context` event when streaming). Prometheus `llm_calls_total{model,outcome}` counts successes and failures per model.
- **Names change:** providers retire models (Groq's `llama-3.3-70b-versatile` returned 404 for this account). Check what your key offers, e.g. `curl -s https://api.groq.com/openai/v1/models -H "Authorization: Bearer $GROQ_API_KEY"`, and edit `LLM_MODELS`. The Gemini Pro models returned 429 (no free quota) on the free tier, so they are not in the default list.
- Any other [LiteLLM model string](https://docs.litellm.ai/docs/providers) works the same way. Put keys in `.env`, load it (`set -a; source .env; set +a`) and restart `make api`.

> **Privacy:** `/answer` sends the retrieved passages to the provider. Free tiers may log or train on what they receive, so use them with non-sensitive data only (HERB is synthetic). For private data use a paid tier or a local model.

```bash
curl -s -X POST http://127.0.0.1:8000/answer \
  -H "Authorization: Bearer $TOKEN" -H 'content-type: application/json' \
  -d '{"query": "What is ActionGenie PR 2796 about?"}'
# add "stream": true for server-sent events: context, token..., done
```

- **Response:** `status` (`answered` or `not_found`), `answer`, `citations` (each with `n`, `chunk_id`, `doc_id`, `title`, `source_id`, ...) and `model`. With `"stream": true` the `done` event carries the checked answer and replaces the streamed text.
- **Errors:** `429` when every model in the list is rate limited (retry later), `503` when no model could answer or no key is set (the message names the variables), or the search side is behind.
- **Rendering:** show `answer` and the citation `snippet`/`title` as plain text (or markdown with remote images and links disabled). The server removes URLs that aren't in the retrieved passages, but passages are written by users, so treat them as untrusted.
- **Memory:** the reranker is a second model in memory. If the Mac is short of RAM, set `RERANK_ENABLED=0` in `.env`; answers then use the fusion order.

Live permission change: open Postgres with `docker compose -f docker/docker-compose.yml --env-file .env exec postgres psql -U app -d appdb` (or pgAdmin: localhost:5433, user/password `app`), then run

```sql
UPDATE documents SET acl_principals = '{group:SummarizeForce}' WHERE id = 7;
```

Search again:
- `eid_9b023657` no longer sees doc 7.
- `eid_136119e9`, who is on SummarizeForce, does.

Undo it with `'{group:ActionGenie}'`.

### 9. The demo console

```bash
make ui        # terminal 4 (after make api), then open http://127.0.0.1:8090
```

One local page that shows the whole system working, reading as any of 19 HERB employees across the 6 organizations:

| Section | What it shows |
|---|---|
| I. Ask | A streamed answer with numbered citations, its sources, and the five passages the model was given |
| II. Search | The same query through BM25, vectors and hybrid side by side. Pointing at a result highlights it in the other columns. A reader from another organization runs the same query to show that no results are shared |
| III. Live change | Writes a note into Postgres, then revokes, restores and deletes the reader's access, timing each step in Postgres, the API and both indexes |
| IV. System | Every pipeline stage with live figures: rows, connector state, Kafka events and indexer lag, DLT, chunk counts, canary ages, models and request counts |

- **How it works:** the console server mints the reader's dev token and calls the API like any other client. The browser never holds a token.
- **Deep links:** `http://127.0.0.1:8090/#search?q=CUST-0047` and `#ask?q=...&as=eid_9b023657` open a section and run it.
- **Demo rows:** Live change writes rows with `source_type = 'demo-ui'`. They're deleted when the console stops and again when it starts.

## Everyday use

| Situation | Commands |
|---|---|
| After a reboot | `make up`, then `make indexer`, `make canary`, `make api`. Data lives in Docker volumes, so no `make seed` and no backfill: the indexer resumes from its last offset. |
| Stop the stack, keep the data | Ctrl-C the three services, then `make down` |
| Inspect parked (failed) events | `make dlt-list` |
| Replay parked events after fixing the cause | `make dlt-replay` |
| Rebuild the indexes from the Kafka topic | **Destructive.** Stop the indexer, run `make reindex`, then `make indexer` (~100 s) |
| Start completely over | **Wipes all data.** `make reset`, then steps 3-5 again |
| Follow container logs | `make logs` |
| Lint | `make lint` |

## Troubleshooting

- **`/search` answers 503 "index behind" or "no canary row"**
  - The indexer or the canary isn't running, or it's still catching up.
  - `curl -s http://127.0.0.1:8000/healthz` shows the canary's age in each store.
- **`make api` says "refusing to start"**
  - It needs the indexes to exist: run `make indexer` first.
  - It also needs `AUTH_DEV_MODE=1`, which `make api` sets.
- **401 "invalid token"**
  - Tokens expire after 15 minutes (`--ttl` raises it, up to 1 h): mint a new one.
  - Tokens are signed with `.auth-dev-secret`, created on first use and gitignored. A token minted from another clone won't work here.
- **`make up` fails waiting for Kafka Connect**
  - Run `docker compose -f docker/docker-compose.yml --env-file .env ps -a` to see which container exited.
  - Usually the cause is too little Docker memory.
- **Port already in use (e.g. a local Postgres on 5432)**
  - Postgres already uses 5433 for this reason. To change a port, edit `.env`.
  - Also export the matching variable for the Python services. They read environment variables, not `.env`: `set -a; source .env; set +a`.
- **The indexer refuses to start**
  - Its message names the fix: `make reindex` for index problems, `make reset` if the database was rebuilt.
- **Grafana is empty or a panel says "no data"**
  - Run `make observe-up` (Prometheus, Pushgateway, Grafana), then the indexer, canary and API: each panel needs its source running. Prometheus's targets page (http://localhost:9090/targets) shows which scrape is down.
  - Recall stays "no data" until an evaluation pushes it: `python -m eval.recall --push` (all HERB questions, ~4 min) or `python scripts/search_check.py --push` (12 queries). The Pushgateway keeps it across restarts.
  - The indexer's metrics port is `INDEXER_METRICS_PORT` (8001). Prometheus reaches the host services as `host.docker.internal`.

## Services

| Service | Address |
|---|---|
| Query API | http://127.0.0.1:8000 (`/docs`, `/healthz`, `/metrics`) |
| Postgres | localhost:5433 (app/app, db `appdb`; host port from `POSTGRES_HOST_PORT`) |
| Kafka | 127.0.0.1:9092 (topics `cdc.public.documents`, `cdc.public.documents.dlt`) |
| Schema Registry | http://localhost:8081 |
| Kafka Connect | http://localhost:8083 |
| OpenSearch | http://localhost:9200 (e.g. http://localhost:9200/chunks/_count) |
| Qdrant | http://localhost:6333/dashboard |
| Indexer metrics | http://127.0.0.1:8001/metrics (while `make indexer` runs) |
| Prometheus | http://localhost:9090 (alerts at `/alerts`) |
| Pushgateway | http://localhost:9091 (holds the evaluation's recall between runs) |
| Grafana | http://localhost:3000 (admin/admin): dashboard "CDC hybrid RAG - lag, freshness, latency, recall" |

All ports bind to 127.0.0.1 only: none of the infrastructure has authentication enabled.

## Layout

```
docker/     compose, Debezium connector image + config, Prometheus rules, Grafana dashboard + provisioning
db/         source schema (documents table, CHECK constraints, replica identity)
services/   indexer (CDC -> both indexes), dlt_replayer, canary, query_api (/search)
common/     config, auth (JWT -> caller), the one tenant/ACL filter, canary constants
eval/       HERB caller directory, leakage suite, search check queries, embedding bake-off
scripts/    HERB loader, smoke test, replay/reliability checks, token minting, benchmarks, dashboard generator
tests/      unit tests (run in CI) and live tests (skip when the stack is down)
```
