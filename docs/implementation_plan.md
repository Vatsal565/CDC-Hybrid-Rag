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
| Embeddings | `google/embeddinggemma-300m` locally (swappable; was bge-small until 2026-10-22) | Free, fast, no API dependency in tests |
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
   - *As built:* the worker drops messages from partitions revoked mid-batch and commits explicit per-partition offsets, and `doc_versions` is written with the LSN as OpenSearch's external version, so a second writer gets a 409 instead of rolling a version back. Chunk writes stay unversioned on purpose: after a crash, a re-batched older event must be able to overwrite chunks of a newer event whose version was never recorded.
3. **Deletes and updates.** Every chunk carries its event's `lsn` in metadata.
   - **Insert / update / snapshot read:** after the version check passes, upsert the new chunk set, then delete-by-filter `doc_id = X AND lsn < incoming` in both stores. Upserting first keeps the document searchable during an update; the filtered delete removes chunks left over from a longer previous version.
   - **Delete:** act on the `op=d` event, which carries the LSN: delete-by-filter `doc_id = X` in both stores, then record `{lsn, deleted: true}`. Ignore the null-value tombstone that follows it; it exists for Kafka log compaction and has no LSN.
   - **Result:** an older event replayed after a newer one, including an old insert replayed after a delete, is skipped by the version check, so it can't wipe newer chunks or bring a deleted document back.
4. **Both-index consistency.** Write to both stores, then the version record; commit the Kafka offset only after all three succeed. A failure in any goes to retry (bounded, backoff), then to the DLT with the error and original payload.
   - *As built (Phase 2):* failures are classified first. A store, Kafka or Schema Registry outage is retried without bound (pause, backoff to 5s, nothing committed or parked): parking good events because of an outage would hide them for no reason. An event that is itself bad is parked at once; an error nobody recognises is retried 5 times first, since it may be the indexer's own fault. Stale ACLs during a long outage are handled at query time instead (Phase 3 health gate).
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
- **Status (2026-10-10): done.** bge-small-en-v1.5 on MPS (577 chunks/s; ~7 ms per changed row). Backfill of 38,570 rows -> 40,674 chunks in ~100s, reconciled exactly across Postgres, OpenSearch and Qdrant. `make smoke` 11/11 with commit->searchable ~0.25-1.4s; stale inserts re-published after an update and after a delete are skipped; `scripts/replay_check.py` passes in both modes (replay over live indexes applies 0 events; a full rebuild matches). Hardened after the pipeline-reviewer and tenant-isolation-auditor reviews: rebalance-safe commits, forward-only `doc_versions` (external versioning), strict delete checks, sanitized errors, rejected TRUNCATE/unknown ops/blank tenant or ACL, startup index checks, unlimited topic retention, localhost-only ports.

### Phase 2 - Reliability: DLT, retries, schema evolution
- Retry with backoff, then DLT (`<topic>.dlt`) with headers (error, attempt, original offset). Headers carry ids and error types only (as `StoreError`/`BadEvent` messages already do), never row content.
- `dlt_replayer` CLI: republishes DLT events to the main topic with their original key **and original partition** (librdkafka's default partitioner differs from Kafka Connect's murmur2); never writes to the stores itself (decision #2).
- **Hide rather than stale** (tenant-isolation audit): when an event that narrows access (delete, tenant change, principal removed; needs the before-image, which `events.py` currently drops) fails or is parked in the DLT, first purge that doc's chunks from every reachable store, then park it. Alert on parked revocations.
- Guard against a rebuilt Postgres with surviving indexes (ids and LSNs restart, so new rows would be skipped as stale): store the Postgres `system_identifier` with the indexes and refuse to start if it changes.
- Poison-event, schema-change, and index-outage tests (stop Qdrant, write rows, restart, verify catch-up with no loss). Include a revocation during a store outage, and `ALTER TABLE ADD COLUMN` with the indexer running.
- Stale-replay tests: (a) park an update in the DLT, apply a newer update, replay -> newer state survives; (b) park an insert, delete the row, replay -> document stays deleted.
- If the topic ever moves from unlimited retention to compaction, tombstones become the only trace of some deletes: the indexer must then treat a tombstone as "delete doc X" (keeping the stored LSN) instead of ignoring it.
- **Done when:** the "failed events recoverable from DLQ, no data loss" goal passes as an automated test.
- **Status (2026-10-12): done.** `make reliability` passes 29/29 in ~65s on throwaway topics and indexes: poison events parked and hidden while the rest of the batch applies, recovered by replay with no data loss; stale replays (update after newer update, update and insert after delete) skipped; unrecognised errors retried before parking; real Qdrant and OpenSearch outages (including an ACL revocation) pause the indexer with nothing committed or parked and fully catch up; ADD/DROP COLUMN on the live table mid-stream. 95 unit/live tests. Reviewed by pipeline-reviewer and tenant-isolation-auditor; their findings are fixed or recorded below and in Phases 3, 5 and section 5.
- **As built, where it differs from the bullets above:**
  - *Failure classes* (`services/indexer/failures.py`): systemic outages retry without bound (no DLT); bad events park at once; unrecognised errors get 5 retries first; fatal ones stop: TRUNCATE, an event whose document can't be identified (it couldn't be hidden), a 409 from a second writer (after hiding the batch's docs), broken or mismatched indexes, a permanent DLT write error.
  - *Hiding* (`dlt.Hider`) applies to **every** parked event newer than the doc's recorded version, not only narrowing ones: if we can't apply an event we can't trust what it would change, so the before-image isn't needed. The version moves to LSN - 1 (`hidden: true`); an unknown-LSN park moves an existing hidden marker forward; an unknown-LSN *replayed* copy changes nothing.
  - *No hide during a long outage:* a partial outage (e.g. OpenSearch flood-stage blocking writes, or one store down) leaves the readable store with the pre-change state until the batch applies. Per-store upsert-then-delete keeps a store that did take the change complete; serving stale results is prevented at query time (Phase 3: no single-store fallback, indexer-health gate, Postgres re-check), not by guessing on the write path.
  - *Startup guards:* the indexer refuses if `doc_versions` is missing while the stores hold data, if Postgres's `system_identifier` changed (rebuilt) or its WAL is behind the recorded LSNs (restored to an earlier point), or if the DLT topic would expire or reject records (created with unlimited retention and 2 MB `max.message.bytes` when missing). A rebuilt or restored database needs `make reset`, not `make reindex`: the CDC topic still holds the old database's events. In production: recreate the CDC and DLT topics, reset Kafka Connect's offsets so Debezium re-snapshots, drop the `dlt-replayer` group, then rebuild the indexes.
  - *Replayer:* only re-sends records whose origin header is the CDC topic; delivery is at least once (a crash between republish and commit re-sends, which the version check absorbs).

### Phase 3 - Query API and hybrid retrieval
- `/search`: parallel BM25 + vector, RRF, filters (tenant, ACL, date range), auth stub (JWT carrying tenant + principals).
- Baselines selectable by param (`mode=vector|bm25|hybrid`) so eval can compare.
- Queries to bge-small use its query instruction ("Represent this sentence for searching relevant passages: "); passages are embedded without it.
- Security requirements from the Phase 1 tenant-isolation audit:
  - Identity only from a verified JWT (pinned algorithm, `exp` and `aud` checked); missing or blank tenant, or no principals, is a 401. The auth stub runs only behind an explicit dev/test flag.
  - Principals are `[sub] + ["group:" + g]` in the exact stored case (keyword matching is case-sensitive); reject a `sub` starting with `group:`.
  - One filter builder in `common/` producing both forms: OpenSearch `bool.filter = [term tenant_id, terms acl, optional range updated_at]`, Qdrant `Filter(must=[MatchValue tenant_id, MatchAny acl, optional DatetimeRange])`. It raises rather than ever returning an empty condition list: an empty `bool.filter` or `must` matches all 40,674 chunks across every tenant.
  - Query text only in `multi_match` over explicit fields (`title`, `text`, `title.exact`, `text.exact`); never `query_string`/`simple_query_string`. Query `chunks` by exact name, never `*`.
  - No lookups that bypass filters: OpenSearch get/mget/termvectors/explain/more_like_this by id and Qdrant retrieve/recommend/discover by id. Fetch citations through a filtered search. No suggesters or global aggregations; return ranks, not raw BM25 scores.
  - Responses carry chunk id, doc id, title, snippet, source and `updated_at`; never `acl` or vectors.
  - Refuse to serve unless `tenant_id`/`acl` are keyword in OpenSearch and indexed as keyword payloads in Qdrant.
  - Caches keyed by tenant, sorted principals, query, filters and mode; logs and metric labels carry doc ids only.
  - Leakage tests over vector, BM25, hybrid and `/answer`, judged by Postgres `doc_id -> tenant/ACL` (HERB has identical texts in several tenants): build a user -> groups directory from each product's team list; adversarial cases (tenant in body/query/header, token without claims, a same-tenant group the caller isn't in, empty-ACL doc, revoked principal with time-to-revocation, deleted doc, `sub="group:X"`); add a synthetic group name shared by two tenants, since HERB's group names are each unique to one tenant.
  - Re-check the final candidates' tenant/ACL against Postgres and drop mismatches: **mandatory** for `/answer` context and citations (the row exists, the tenant matches, the ACL overlaps the caller's principals), optional for `/search`. This closes the write-path windows the Phase 2 audit found (partial outages, parked events, second writers).
  - Added by the Phase 2 audit:
    - No single-store fallback: if OpenSearch or Qdrant errors, `/search` and `/answer` return 503, in every `mode`. During a write-path outage the store that still answers holds the pre-change state.
    - Indexer-health gate: refuse to serve while the canary (decision #7, checked in both stores) is older than a stated revocation SLA. This also trips while the indexer is paused, stopped or parking.
    - Cache invalidation, not just keying: bound cache TTL by the revocation SLA (or key by an index epoch), so a cached answer citing a revoked or hidden doc is never served.
    - Never use internal stores for authorization or show them to callers: the CDC topic and the DLT hold every tenant's full rows, and `doc_versions` / `hidden` are indexer state.
    - Leakage tests also cover revocation and delete during each outage type (measuring time to revocation), and a parked revocation being absent from all modes and `/answer`.
- **Done when:** exact-ID queries hit via BM25, paraphrase queries hit via vector, hybrid gets both.
- **Status (2026-10-13): built; one item open.** `make api` serves `POST /search` (hybrid|bm25|vector, `since`/`until`), `/healthz` and `/metrics` in ~15-20 ms per search including the gate and the Postgres re-check. 201 unit/live tests. `make leakage` passes 33/33 (seed 538658): 1,920 sweep searches incl. date windows, 112,885 results judged against Postgres, 0 leaks through the API or through the index filters alone; identity in body/query/headers and 16 kinds of bad token refused; empty-ACL doc invisible; a group name shared by two tenants stays separate; revocation and delete gone from the API in <0.05s (re-check) and from both indexes in <0.9s; with Qdrant or OpenSearch stopped every mode answers 503 (bm25 too), and an ACL revoked and a doc deleted during the outage hold in every mode and in both indexes once serving resumes (1s / 5s). Open: `make search-check` (queries fixed before the first run): exact ids bm25 6/6, hybrid 6/6, vector 4/6; paraphrases that share no words with their target: bm25 0/6, vector 3/6, hybrid 3/6, below the 5/6 bar. That is bge-small's limit, not wiring; the embedding bake-off (open question #2) checks stronger models.
- **As built, where it differs from the bullets above:**
  - *Fusion:* hybrid drops BM25 hits scoring under half the best BM25 hit before RRF (`BM25_MIN_RATIO=0.5`; `mode=bm25` is uncut). Without it an id query such as `CUST-0054` lost its exact match: BM25 fills its 50 slots with weak matches on the sub-token `cust`, and RRF rewards the ones the vector list also holds. On 80 HERB content/PR questions the cut left hybrid unchanged (hit@10 0.78, P@10 0.210 -> 0.212; vector 0.71, BM25 0.60), while requiring most query terms (`minimum_should_match`) would have cut BM25 hit@10 to 0.10.
  - *Re-check on every `/search`*, not just `/answer`, at one indexed query per request; all fused candidates are re-checked before cutting to `k`, and the per-retriever ranks shown are recounted among the visible results (a gap would reveal a just-revoked doc still matches).
  - *Gate:* the canary row is read by tenant and source id in both stores and its age measured on Postgres's clock (no host/container skew); older than 30s, dated more than 2s in the future, a store or Postgres unreachable, or `tenant_id`/`acl` not plain keyword fields (no normalizer) -> 503 in every mode. `replay_check.py` refuses to run while the canary writes.
  - *Tokens:* lifetime capped at `AUTH_MAX_TTL_S` (1h): group membership comes from the token, so that is also the bound on how long a removed team member keeps access (document ACL changes are covered by the 30s SLA and the re-check). Dev mode answers loopback callers only, whatever the bind address.
  - *No caches* exist, so the cache keying/invalidation rules have nothing to apply to yet.
- **Recorded from the Phase 3 tenant-isolation audit (no leak found; fixed items above):**
  - Before any shared deployment, replace the HS256 dev verifier with an asymmetric one (RS256/EdDSA, JWKS, `kid` allow-list) and keep `/metrics`, `/docs` and the detailed `/healthz` reasons off the public listener.
  - BM25 term statistics are shared across tenants (one index): ranking and the fusion cut depend slightly on other tenants' term frequencies. No content or ids leak; per-tenant indexes would remove it if it ever matters.
  - The gate proves progress on the canary's partition only; with more than one CDC partition it needs a canary per partition or a per-partition lag check.
  - The re-check confirms access, not content version: a redaction that edits a body without changing its ACL stays searchable until indexed, bounded by the gate's SLA. Comparing `updated_at` with the row would close it.
  - A parked event doesn't delay the canary, so the gate doesn't trip on parking; hide-rather-than-stale plus the re-check cover that case. Still to test at query level: a parked revocation absent from every mode, and revocation while the indexer is stopped or Postgres is down (covered today by gate unit tests and `make reliability`).
  - CI doesn't install qdrant-client, so the Qdrant filter conversion is tested only live.

### Phase 4 - Rerank + grounded answer
- Cross-encoder rerank on fused top 20.
- `/answer`: prompt with numbered context chunks, require citations, answer "not found" when context is insufficient; stream response.
- **Done when:** answers cite chunk ids that map back to source rows.
- **Status (2026-10-22): built and run live against Groq and Gemini.** `POST /answer` (plain JSON or `stream: true` SSE) in `services/query_api/answer.py`: `SearchService.candidates` (hybrid) -> top `RERANK_POOL`=20 -> bge-reranker-base cross-encoder (`rerank.py`, reorders only) -> top `ANSWER_CONTEXT_K`=5 -> prompt with numbered `<excerpt>` blocks marked as untrusted data -> LLM. The LLM is called through LiteLLM (`llm.py`) with automatic fallback: `LLM_MODELS` is an ordered list across Anthropic (paid, optional), Groq and Google AI Studio (both free); `FallbackLLM` uses the first model that works, skips models with a blank key, and puts a failed model on a 60 s cooldown. No paid key is required. Grounding is enforced server-side: citation numbers not in the prompt are stripped, an answer with no valid citation becomes `not_found`, and with no visible passages the model is not called. Errors: 429 (rate limit, `Retry-After`), 503 (no key / search side behind), content-free. 123 new unit/HTTP tests (324 in total; the LLM wrapper is tested against LiteLLM mock responses). Live check against the real stores, gate, embedder and reranker with a stand-in model: rerank of 20 in ~1.1 s on MPS, 5 passages sent, cross-tenant caller gets `not_found` with no overlap. **Tenant-isolation audit (2026-10-22):** no cross-tenant or ACL leak found (every passage comes from `SearchService.candidates`; rerank is a permutation; a citation can only point at a passage sent to the model). It raised four code issues, all fixed with tests: (1) an injected passage could make the answer carry other passages out in a markdown image/link URL, so URLs not present in the passages are now removed from the answer and from streamed tokens; (2) the `<excerpt>` delimiter could be broken by case/spacing variants to forge a source, so `<`/`>` are now defanged in passages and titles; (3) LiteLLM's own logging and callbacks could echo or export prompts, so its logging is silenced and any configured callback blocks start-up and calls; (4) a mid-stream error now ends with a content-free `error` event and closes the provider stream. A real-`SearchService` isolation test (`tests/test_answer_isolation.py`) now covers the filter and the Postgres re-check on `/answer`. **Still open:** a real Anthropic call (no key yet); `/answer` coverage in `eval/leakage.py` (the suite would need to call real providers or an injectable stub, since the `context` event is sent only once the model stream starts); the revocation-during-stream window (context is fixed at request start, bounded by the stream time, about the 30 s SLA); and answer-quality evaluation (Phase 6). Privacy: free provider tiers may train on the passages sent; fine for synthetic HERB only.

### Phase 5 - Observability
- Metrics: consumer lag, freshness histogram, index latency, query latency per stage, DLT count, error rate, canary freshness, recall@k (from the eval job, pushed as a gauge).
- Grafana dashboard JSON provisioned from the repo; alert rules for lag and freshness.
- From the Phase 2 reviews: counters for parked events (`hidden` label), pending DLT records, retries and time paused, stale skips; alert on **any** parked event (each one is a hidden doc or a change not applied) and on paused longer than the revocation SLA. Exclude DLT replays from the freshness histogram (they carry the original commit time).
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

- **Embedding throughput** can dominate freshness: batch embeds, small model, measure early in Phase 1. *Measured: ~7 ms per changed row with bge-small on MPS; not a risk at this scale.*
- **Debezium snapshot of large tables** floods the indexer: bounded consumer concurrency, snapshot mode configurable.
- **Snapshot-boundary ordering (open, from the Phase 1 pipeline review):** every `op=r` event carries the snapshot's start LSN, but a transaction that was in flight when the snapshot started is streamed afterwards with its changes' own, *lower* LSNs. Decision #2 then skips it as stale, so the snapshot's older row wins (e.g. an ACL change lost until the row changes again). Within streaming, row locks keep per-row LSNs in commit order, so only the snapshot boundary is affected. Our data was loaded as streamed inserts, not a snapshot, so nothing is affected today. Options before relying on a snapshot: version by commit position (check `source.sequence` / transaction metadata on a live event), or reconcile Postgres against the index after every snapshot and touch rows that differ.
- **Medium article** wasn't readable to me (403); if it contains benchmark numbers or gotchas you want mirrored, paste the relevant parts.
- **TOAST columns:** unchanged large text may arrive as an `__debezium_unavailable_value` placeholder on updates. Set `REPLICA IDENTITY FULL` on `documents`. *Verified: a 20 KB body arrives intact on an ACL-only update; the indexer also rejects the placeholder.*
- **The DLT holds full row images** (every tenant's title, body and ACL), kept forever like the CDC topic. Headers and logs are content-free, but the topic itself is sensitive: in production add Kafka authentication and ACLs (only the indexer writes the DLT; only the replayer and operators read it; only Connect and the replayer write the CDC topic), and make data erasure cover the DLT too.
- **Re-seeding can't narrow ACLs:** `load_herb.py` uses `ON CONFLICT DO NOTHING`, so a stricter ACL rule (e.g. transcripts visible only to participants) needs `DO UPDATE SET tenant_id, acl_principals ... WHERE ... IS DISTINCT FROM EXCLUDED...`, which emits CDC updates the indexer already handles.

## 6. Open questions (need your call)

1. ~~Dataset: synthetic generated, or a real dataset (e.g. support tickets / wiki / product docs)?~~ Decided: HERB, with CQADupStack to cross-check recall (see `dataset.md`).
2. ~~Embeddings/reranker local, or hosted APIs?~~ Decided for Phase 1: local bge-small-en-v1.5 as planned. **Bake-off done (2026-10-13, `docs/embedding_bakeoff.md`):** of 8 local models, EmbeddingGemma-300M is the best vector model on every measure (paraphrases 5/6 vs 3/6; HERB hit@10 0.84 vs 0.75, MRR 0.50 vs 0.46) at 8x the embedding cost; larger models (bge-large, mxbai-large, Qwen3-0.6B) were no better than bge-small. Equal-weight RRF caps the gain (hybrid with EmbeddingGemma scores below its vector search), so fusion weights need tuning with any switch. Switching means `make reindex`: your call. **Switched to EmbeddingGemma-300M (2026-10-22):** `Embedder` has document and query modes using the model's own prompts; reindexed to 768 dims; `make search-check` now passes (paraphrases vector 5/6, hybrid 5/6, exact ids 6/6) and `make leakage ARGS=--read-only` passes 14/14. Open: tune the RRF fusion weights (hybrid scored below vector alone on HERB in the bake-off).
3. Is Python acceptable for all services, or do you want the indexer in Java/Go?
4. Scope of ACL model: `tenant_id` + flat principal list (proposed), or role hierarchies / row-level groups?

#### Phase 4 addendum: model selection and fallback (2026-10-22)

Run with the project's own keys (Gemini and Groq; no Anthropic key, so Claude is untested). Five HERB-style questions (four answerable "content" questions from different products, one unanswerable), identical prompts from real retrieval + rerank, `reasoning_effort=low`:

| Model | Result |
|---|---|
| `groq/openai/gpt-oss-120b` | Best: answered 3 of 4 answerable questions in 0.6-2.3 s; writes citations as `【1†L2-L5】` (normalized to `[1]`) |
| `groq/qwen/qwen3.8-27b` | Answered 2 of 4, 0.7-1.7 s |
| `groq/openai/gpt-oss-20b` | Answered 1 of 4 |
| `gemini/gemini-3.8-flash`, `gemini-3.7-flash`, `gemini-2.5-flash` | Answered 1 of 4 at most; more conservative (`NOT_FOUND` where Groq's models answered from the same passages); 3-18 s; `3.8-flash` hit transient 503 "high demand" |
| `gemini/gemini-pro-latest`, `gemini-3.1-pro-preview` | 429 quota exceeded on the free tier |
| `groq/llama-3.3-70b-versatile` | 404: not available to this account (Groq's lineup has changed) |

The default `LLM_MODELS` order is that evidence, interleaving providers so one provider's outage or quota can't take out the list: Claude Sonnet 5.5 (if a key is set), gpt-oss-120b, Gemini 3.8 Flash, Qwen 3.8 27B, Gemini 2.5 Flash. **Caveats:** five questions is a small sample, `NOT_FOUND` on Q2-Q4 for most models is partly the retrieved context, and answer quality is not evaluated until Phase 6.

Findings from running it live that unit tests could not show (all fixed, with tests): (1) `num_retries` made LiteLLM import `tenacity` (not installed) and raise a bare `Exception` that hid every 429/503, which would have broken rate-limit detection, so retrying is `FallbackLLM`'s job; (2) after its first call LiteLLM lists an internal `cache` name in its callback lists, which my exporter guard mistook for a callback and then refused every later request (the guard now ignores that name and checks `litellm.cache is None`, the real risk being a shared response cache); (3) Gemini 3+ spends `max_tokens` on hidden thinking and returned empty answers, so Gemini and Groq get `reasoning_effort="low"`; (4) a blank `ANTHROPIC_API_KEY=` counted as set and gave a 401, so blank keys now count as missing. Live check with deliberately failing models first (Gemini Pro 429, retired Groq model 404, Anthropic 401): the chain answered from gpt-oss-120b, the next request skipped the three failed models (cooldown), streaming and an unanswerable question behaved correctly.

**Tests that use the real keys (2026-10-22).** Everything in `tests/` except one file uses fakes or LiteLLM mock responses, so none of it can see a provider change. Three opt-in tools do the real calls, none run by `make test` or CI: `make llm-check` (`tests/test_llm_live.py`: each configured model answers, streams, cites `[1]` correctly, and cannot emit an injected exfiltration link; failover over a real 404; a real provider error reaches the caller without the provider's wording), `make answer-check` (`scripts/answer_check.py`, the running API end to end, judged by Postgres), and `python -m eval.model_probe` (the model comparison above). First runs with the project's keys: `llm-check` 15 passed, 4 skipped (all `gemini-3.8-flash`, 429); `answer-check` PASS (3 of 3 answered by `groq/openai/gpt-oss-120b`, citations all map to rows the caller may see, tableau only cited tableau documents, SSE ended in `done`). Findings: (a) **`gemini/gemini-3.8-flash` returned 429 on every call in `llm-check` and 503 earlier, so on the free tier it is third in the list but rarely usable; `gemini-2.5-flash` passed every test, so it may deserve to move up** (a 60 s cooldown is also short for a daily quota); (b) a citation proves a passage exists and the caller may see it, not that each claim is supported: for the HERB-unanswerable question "changes suggested by QA Specialist..." the model sometimes lists real changes from a passage that does not say who suggested them (it answered in one run and refused in another), so `answer-check` reports the refusal rate (2 of 3) instead of asserting it, and claim-level support is a Phase 6 measurement.
