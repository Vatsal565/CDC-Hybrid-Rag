# Architecture

## Overview

This architecture implements a real-time data synchronization and retrieval pipeline.

Changes made in the source PostgreSQL database are captured through PostgreSQL WAL (Write-Ahead Log) by Debezium. Debezium publishes these database change events to Kafka. An Indexing Worker consumes the Kafka events and updates both the vector database and the BM25 keyword index.

The query path combines semantic vector search and keyword-based BM25 search through the Query API. The results are combined using Reciprocal Rank Fusion (RRF), then passed to a reranker and LLM to produce a grounded answer. Observability tracks logs, data freshness, latency, and recall.

## Architecture Diagram

```mermaid
flowchart TB
    PG[(PostgreSQL)]
    DBZ[Debezium]
    K[(Kafka)]
    IW[Indexing Worker]

    PG -->|WAL| DBZ
    DBZ --> K
    K --> IW

    IW --> VDB[(Vector DB<br/>Vector + Metadata)]
    IW --> BM25[(BM25 Index<br/>Keyword + Metadata)]

    VDB --> API[Query API<br/>Hybrid Search + RRF]
    BM25 --> API

    API --> RR[Reranker + LLM<br/>Grounded Answer]
    RR --> OBS[Observability<br/>Logs • Freshness • Latency • Recall]
```

## Components

### 1. PostgreSQL

PostgreSQL is the source database. Application data is stored here and all inserts, updates, and deletes become the source events for downstream indexing.

### 2. Debezium

Debezium captures changes from PostgreSQL's WAL (Write-Ahead Log) using Change Data Capture (CDC). Instead of repeatedly polling PostgreSQL, the system receives a stream of database changes.

### 3. Kafka

Kafka acts as the event streaming layer between the database and the indexing system. Debezium publishes CDC events to Kafka, and the Indexing Worker consumes those events asynchronously.

### 4. Indexing Worker

The Indexing Worker consumes database change events from Kafka and keeps the search indexes synchronized with the source database.

For each relevant change, it updates:

- The Vector DB with embeddings and metadata.
- The BM25 Index with searchable keywords/text and metadata.

This keeps both retrieval systems up to date as the source database changes.

### 5. Vector DB

The Vector DB stores vector embeddings together with metadata. It is used for semantic search, allowing queries to retrieve data based on meaning rather than exact keyword matches.

### 6. BM25 Index

The BM25 Index stores searchable text/keywords together with metadata. It provides traditional lexical or keyword-based search and is useful when exact terms, names, identifiers, or phrases matter.

### 7. Query API

The Query API is the retrieval interface used by applications or users.

It performs hybrid retrieval using:

- Semantic/vector search from the Vector DB.
- Keyword/BM25 search from the BM25 Index.
- RRF (Reciprocal Rank Fusion) to combine the results from both retrieval methods into a single ranked result set.

### 8. Reranker + LLM

The retrieved results are passed to a reranker and then to an LLM.

The reranker improves the ordering of the retrieved candidates by selecting the most relevant context. The LLM uses this retrieved context to generate a grounded answer rather than relying only on its internal knowledge.

### 9. Observability

The system should expose observability across the pipeline, including:

- **Logs** — errors and processing events.
- **Freshness** — how quickly database changes become searchable.
- **Latency** — indexing and query response times.
- **Recall** — retrieval quality and whether relevant data is being returned.

## End-to-End Flow

### Write / Indexing Path

```text
PostgreSQL
    ↓ WAL
Debezium
    ↓ CDC Events
Kafka
    ↓
Indexing Worker
    ├──→ Vector DB
    └──→ BM25 Index
```

### Query / Retrieval Path

```text
User / Application
        ↓
    Query API
        ↓
 ┌──────┴──────┐
 ↓             ↓
Vector DB    BM25 Index
 ↓             ↓
 └──────┬──────┘
        ↓
   Hybrid Search
      + RRF
        ↓
  Reranker + LLM
        ↓
 Grounded Answer
```

## Design Goal

The main goal is to maintain **up-to-date search indexes from live PostgreSQL changes** while supporting both **semantic search and keyword search**. Combining the two retrieval methods with RRF provides more robust retrieval than relying on either vector search or BM25 alone.