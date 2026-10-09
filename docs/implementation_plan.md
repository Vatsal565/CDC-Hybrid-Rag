# Implementation Plan

Builds the platform in `project_idea.md` / `architecture.md`, using `umangaggarwal2/real-time-retrieval` as the reference for the CDC -> hybrid-index core (Debezium + Kafka -> OpenSearch + Qdrant, RRF). That repo has no ACLs, schema registry, DLT, reranker/LLM or observability, so those are our additions.

## 1. Stack decisions (proposed, change before Phase 0 if you disagree)

| Concern | Choice | Why |
|---|---|---|
| Language | Python 3.11 (FastAPI, confluent-kafka) | best ML ecosystem |
| Source DB | Postgres 16, `wal_level=logical` | Required for Debezium |
| CDC | Debezium Postgres connector (Kafka Connect) | As specified |
| Broker | Kafka in KRaft mode (no Zookeeper) |
| Serialization | Avro + Confluent Schema Registry | Schema evolution, as specified |
| BM25 | OpenSearch | Same as reference; native filters, external versioning |
| Vector DB | Qdrant | Same as reference; payload filtering |
| Embeddings | `BAAI/bge-small-en-v1.5` locally (swappable) | Free, fast, no API dependency in tests |
| Reranker | `BAAI/bge-reranker-base` cross-encoder | Local, swappable |
| LLM | Claude via Anthropic API | Grounded answer with citations |
| Observability | Prometheus + Grafana, structured JSON logs | As specified |
| Orchestration | Docker Compose, Makefile | One command local env |

## 2. Repo layout

```
docker/            compose files, connector JSON, Prometheus/Grafana provisioning
db/                schema.sql, seed + data generator
services/
  indexer/         Kafka consumer -> embed -> upsert/delete in both indexes
  dlt_replayer/    re-drives events from the DLT
  query_api/       FastAPI: /search, /answer
common/            Avro schemas, config, metrics, ACL/filter builder
eval/              golden set, recall@k harness, leakage tests, freshness bench
tests/             unit + integration (testcontainers or compose)
docs/
```

## 3. Key design decisions (the non-obvious parts)

1. **Document model.** Table `documents(id, tenant_id, title, body, acl_principals text[], updated_at, ...)`. Chunking: split `body` into chunks; chunk id = `{doc_id}:{chunk_no}`. Metadata on every chunk: `tenant_id`, `acl` (list of user/group ids), `updated_at`, `doc_id`.
2. **Idempotency and ordering.** Kafka key = primary key, so events for one row arrive in order on the main topic. That stops holding once the DLT is involved: a failed event is parked while later events for the same row go through, and a DLT replay delivers the older event afterwards. Per-chunk index versioning can't catch this (the chunk delete in #3 isn't versioned, and nothing remembers a deleted document's version), so every write is guarded by a per-document version:
   - **Version = Debezium `source.lsn`.** Per row it increases in commit order (row locks serialize writers). LSNs are only comparable within one Postgres cluster, so a rebuilt database means a full reindex.
   - **Version store.** A small `doc_versions` index in OpenSearch, one record per `doc_id`: `{lsn, deleted, indexed_at}`. A delete sets `deleted: true` instead of removing the record, so its LSN survives (OpenSearch forgets a truly deleted document's version after `index.gc_deletes`, 60s by default).
   - **Check first, record last.** For each event, read the stored version (batched with `mget` per poll). If `incoming lsn <= stored lsn`, skip it as stale or duplicate and count it in a metric. Otherwise apply it to both stores, then write the version record. Recording last means a crash midway leaves the old version, so redelivery reprocesses the event instead of skipping it.
   - **One writer per document.** Only the indexer writes to the stores. The `dlt_replayer` republishes the original key and value bytes to the main topic (same key, same partition), so a replayed event passes through the same version check and never races the indexer on one document.
3. **Deletes and updates.** Every chunk carries its event's `lsn` in metadata.
   - **Insert / update / snapshot read:** after the version check passes, upsert the new chunk set, then delete-by-filter `doc_id = X AND lsn < incoming` in both stores. Upserting first keeps the document searchable during an update; the filtered delete removes chunks left over from a longer previous version.
   - **Delete:** act on the `op=d` event, which carries the LSN: delete-by-filter `doc_id = X` in both stores, then record `{lsn, deleted: true}`. Ignore the null-value tombstone that follows it; it exists for Kafka log compaction and has no LSN.
   - **Result:** an older event replayed after a newer one, including an old insert replayed after a delete, is skipped by the version check, so it can't wipe newer chunks or bring a deleted document back.
4. **Both-index consistency.** Write to both stores, then the version record; commit the Kafka offset only after all three succeed. A failure in any goes to retry (bounded, backoff), then to the DLT with the error and original payload.
5. **Query-time security.** `tenant_id` filter is mandatory and injected server-side from the auth context, never taken from the request body. ACL filter is `acl contains any(user + groups)`. The same filter object is applied to both OpenSearch and Qdrant. Over-fetch, then filter-in-query, never post-filter.
6. **Hybrid fusion.** Run both searches in parallel, top-N each (N=50), RRF with k=60, take top 20 -> reranker -> top 5 -> LLM.
7. **Freshness metric.** `freshness = indexed_at - source.ts_ms` (from the Debezium envelope), recorded as a Prometheus histogram. A synthetic canary row written every 10s gives an end-to-end commit-to-searchable probe.
8. **Schema evolution.** Debezium Avro converter with Schema Registry in BACKWARD compatibility; the indexer ignores unknown fields. Test: `ALTER TABLE ADD COLUMN` mid-stream.

## 4. Phases

Each phase ends in something runnable and a check we can both verify.

### Phase 0 - Foundations
- Compose stack: Postgres, Kafka (KRaft), Schema Registry, Kafka Connect/Debezium, OpenSearch, Qdrant, Prometheus, Grafana.
- Postgres schema, seed script (multi-tenant, with ACLs, a few thousand docs).
- Register the Debezium connector (Avro, `ExtractNewRecordState` off, to keep `op`, `source.lsn`, `ts_ms`).
- **Done when:** an `INSERT` shows up in `kafka-avro-console-consumer`.
- **Status (2026-10-09): done.** `make seed` loads HERB (38,570 rows, 6 tenants, `group:<Product>` ACLs) and produces exactly 38,570 Avro change events; the console consumer decodes them; `make smoke` verifies insert/update/delete events at about 0.5s commit-to-Kafka. Adding `source_type`/`source_id` live also passed the decision #8 schema-evolution check (Schema Registry v2 accepted under BACKWARD).

### Phase 1 - Indexing worker (core pipeline)
- Consumer with manual commits; decode Avro; route on `op` (c/u/r/d).
- Chunk -> embed (batched) -> upsert to OpenSearch and Qdrant with metadata; delete handling; version check against `doc_versions` (decisions #2, #3).
- Initial snapshot (`op=r`) path works the same as inserts.
- **Done when:** insert/update/delete in Postgres is reflected in both indexes; replaying a topic produces identical state; feeding an older event after a newer one for the same row leaves the newer state.

### Phase 2 - Reliability: DLT, retries, schema evolution
- Retry with backoff, then DLT (`<topic>.dlt`) with headers (error, attempt, original offset).
- `dlt_replayer` CLI: republishes DLT events to the main topic with their original key; never writes to the stores itself (decision #2).
- Poison-event, schema-change, and index-outage tests (stop Qdrant, write rows, restart, verify catch-up with no loss).
- Stale-replay tests: (a) park an update in the DLT, apply a newer update, replay -> newer state survives; (b) park an insert, delete the row, replay -> document stays deleted.
- **Done when:** the "failed events recoverable from DLQ, no data loss" goal passes as an automated test.

### Phase 3 - Query API and hybrid retrieval
- `/search`: parallel BM25 + vector, RRF, filters (tenant, ACL, date range), auth stub (JWT carrying tenant + principals).
- Baselines selectable by param (`mode=vector|bm25|hybrid`) so eval can compare.
- **Done when:** exact-ID queries hit via BM25, paraphrase queries hit via vector, hybrid gets both.

### Phase 4 - Rerank + grounded answer
- Cross-encoder rerank on fused top 20.
- `/answer`: prompt with numbered context chunks, require citations, answer "not found" when context is insufficient; stream response.
- **Done when:** answers cite chunk ids that map back to source rows.

### Phase 5 - Observability
- Metrics: consumer lag, freshness histogram, index latency, query latency per stage, DLT count, error rate, canary freshness, recall@k (from the eval job, pushed as a gauge).
- Grafana dashboard JSON provisioned from the repo; alert rules for lag and freshness.
- **Done when:** one dashboard shows all four of lag, freshness, latency, recall.

### Phase 6 - Evaluation against the stated goals
- **Freshness:** write N rows at a steady rate, measure p50/p95/p99 commit->searchable. Target p95 < 5s.
- **Recall@k:** golden set (~100-200 queries; mix of exact-ID, semantic, mixed) built from the seeded data with known relevant doc ids. Report vector-only vs BM25-only vs hybrid at k=5,10,20.
- **Tenant isolation:** property/fuzz test: for random users and queries, assert 0 returned chunks outside the caller's tenant/ACL, across both retrievers and `/answer` context.
- **DLQ recovery:** covered by Phase 2 test, rerun here.
- **Done when:** a single `make eval` prints a results table for all four goals.

### Phase 7 - Polish
- README with architecture diagram, quickstart, benchmark results; demo script (live edit in Postgres -> answer changes in seconds); CI running unit + integration tests.

## 5. Risks

- **Embedding throughput** can dominate freshness: batch embeds, small model, measure early in Phase 1.
- **Debezium snapshot of large tables** floods the indexer: bounded consumer concurrency, snapshot mode configurable.
- **Medium article** wasn't readable to me (403); if it contains benchmark numbers or gotchas you want mirrored, paste the relevant parts.
- **TOAST columns:** unchanged large text may arrive as an `__debezium_unavailable_value` placeholder on updates. Set `REPLICA IDENTITY FULL` on `documents`.

## 6. Open questions (need your call)

1. ~~Dataset: synthetic generated, or a real dataset (e.g. support tickets / wiki / product docs)?~~ Decided: HERB, with CQADupStack to cross-check recall (see `dataset.md`).
2. Embeddings/reranker local, or hosted APIs?
3. Is Python acceptable for all services, or do you want the indexer in Java/Go?
4. Scope of ACL model: `tenant_id` + flat principal list (proposed), or role hierarchies / row-level groups?
