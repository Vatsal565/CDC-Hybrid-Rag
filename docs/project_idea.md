# Real-Time CDC-Driven Hybrid Search & RAG Platform

Enterprise RAG systems answer from stale, batch-ingested copies of operational data, and often ignore who is allowed to see what. This project builds a CDC-driven pipeline that streams every Postgres change into a hybrid (vector + BM25) index within seconds, enforces tenant and ACL filtering at query time, and returns grounded answers with end-to-end observability.

## Problem

Most RAG pipelines rely on periodic batch re-indexing of source data. This causes three problems:

- **Stale knowledge.** Updates and deletes in the operational database take hours or days to reach the search index, so the LLM answers from outdated facts.
- **Weak retrieval.** Pure vector search misses exact-match queries such as IDs, error codes and names, while keyword search alone misses semantic intent.
- **Unsafe and opaque serving.** Multi-tenant data can leak across users when access control is not enforced at retrieval time. Pipeline failures such as schema changes, poison events and lag also go unnoticed.

## Solution

This system addresses them by:

- Capturing row-level changes with **Debezium** and streaming them through **Kafka**, with **Avro + Schema Registry** for safe schema evolution and a **Dead Letter Topic (DLT)** for failed events and retries.
- Using an **Indexing Worker** to update a **Vector DB** and a **BM25 index** together, both carrying metadata.
- Handling database changes explicitly:
  - **Insert:** index the new document.
  - **Update:** re-embed the document and update the BM25 entry.
  - **Delete:** delete that document from the vector DB and BM25 index.
- Serving queries through a **Query API** that applies metadata filters (**tenant, ACL, date**) and fuses the two result lists with **Reciprocal Rank Fusion (RRF)**.
- Passing the fused results to a **reranker and LLM** to produce a grounded answer.
- Exposing **lag, freshness, latency and recall@k** through **Grafana and Prometheus**.

## Measurable Goals

- End-to-end freshness (commit in Postgres to searchable) under a target such as **5 seconds at p95**.
- **Hybrid + RRF** beating vector-only retrieval on **recall@k**.
- **Zero cross-tenant leakage** in ACL tests.
- Failed events recoverable from the **DLQ** with no data loss.