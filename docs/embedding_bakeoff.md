# Embedding model bake-off (2026-10-13)

Open question #2 in `implementation_plan.md`: is bge-small-en-v1.5 good enough, or should a stronger model replace it? Run with `python -m eval.embed_bakeoff` (embeddings cached in `data/embed_cache/`).

## Method

- **Corpus:** all 40,674 indexed chunks. Each model embeds the same title + chunk text the indexer embeds, read from the OpenSearch `chunks` index.
- **Search:** exact cosine search under the caller's tenant/ACL visibility, top 50, so a caller only ever ranks their own documents. Qdrant's approximate HNSW search can differ slightly.
- **Hybrid:** fuses the live BM25 top 50 (same filter, same 0.5 score cut) with each model's top 50 by RRF k=60, exactly as the API does.
- **Queries:**
  - **Paraphrases (6) and exact ids (6):** the fixed set in `eval/search_check.json`, written before any run. A paraphrase shares no words with its target.
  - **HERB (405):** HERB's own content and PR questions, asked as a member of the product's team. A doc is relevant if the question cites it.
- **Scores:**
  - **hit@10:** the share of questions with any cited doc in the top 10. This is lenient, since questions cite a median of 23-33 artifacts.
  - **MRR@10:** how high the first cited doc ranks.
  - **P@10:** the share of the top 10 that is cited. MRR and P@10 separate the models better than hit@10.
- **Cost:** measured on this M4 Pro with MPS, fp32, batch 32, max 512 tokens.
- **Prompts:** bge, arctic and mxbai use their query instruction. EmbeddingGemma and Qwen3 use their own query/document prompts (`encode_query`/`encode_document`). gte-modernbert uses none.
- **Excluded:** models that need `trust_remote_code` (e.g. nomic-embed).

## Results

| model | dims | chunks/s | query ms | paraphrases vec / hybrid (of 6) | exact ids vec / hybrid (of 6) | HERB vector hit@10 / MRR / P@10 | HERB hybrid hit@10 / MRR / P@10 |
|---|---|---|---|---|---|---|---|
| bge-small-en-v1.5 (current) | 384 | 654 | 7 | 3 / 3 | 4 / 6 | 0.748 / 0.458 / 0.220 | 0.854 / 0.438 / 0.232 |
| bge-base-en-v1.5 | 768 | 216 | 9 | 4 / 2 | 2 / 6 | 0.741 / 0.437 / 0.201 | 0.837 / 0.410 / 0.220 |
| snowflake-arctic-embed-m-v1.5 | 768 | 210 | 9 | 4 / 3 | 3 / 6 | 0.790 / 0.494 / 0.231 | 0.842 / 0.436 / 0.233 |
| gte-modernbert-base | 768 | 136 | 12 | 1 / 0 | 3 / 6 | 0.760 / 0.428 / 0.208 | 0.864 / 0.442 / 0.236 |
| **embeddinggemma-300m** | 768 | 85 | 25 | **5 / 5** | 4 / 6 | **0.842 / 0.499 / 0.253** | 0.830 / 0.412 / 0.219 |
| bge-large-en-v1.5 | 1024 | 62 | 18 | 3 / 1 | 1 / 6 | 0.748 / 0.436 / 0.212 | 0.874 / 0.434 / 0.228 |
| mxbai-embed-large-v1 | 1024 | 76 | 17 | 2 / 2 | 1 / 6 | 0.746 / 0.388 / 0.199 | 0.835 / 0.404 / 0.221 |
| Qwen3-Embedding-0.6B | 1024 | 34 | 28 | 3 / 3 | 1 / 6 | 0.723 / 0.378 / 0.178 | 0.775 / 0.398 / 0.183 |

## Findings

- **EmbeddingGemma-300M is the best vector model on every measure.** It finds 5/6 paraphrases (the Phase 3 bar) against bge-small's 3/6. On HERB: hit@10 0.842 vs 0.748, MRR 0.499 vs 0.458, P@10 0.253 vs 0.220.
  - Its cost: embedding is 8x slower (a full reindex takes ~8 min instead of ~1), queries take ~25 ms instead of ~7, and vectors are twice as large (~125 MB for the corpus).
  - It is gated on Hugging Face under the Gemma terms, where bge models are MIT.
- **Bigger is not better here.** bge-large, mxbai-large and Qwen3-0.6B are no better than bge-small as vector models on this data.
  - Qwen3 is the weakest despite its benchmark reputation (default prompts, 512-token cap; not investigated further).
- **Hybrid fusion caps the gains.**
  - With every model, hybrid finds more HERB questions than vector alone, through BM25's recall. But it ranks the first relevant doc lower (MRR drops for 7 of 8 models).
  - With EmbeddingGemma, hybrid is below vector alone on every HERB measure: equal-weight RRF lets BM25's weaker lists pull a strong vector ranking down.
  - Exact ids still need BM25: hybrid finds 6/6 with every model.
  - The fusion weights should be tuned on a held-out split when the model changes, rather than kept at equal weight.
- **Caveats:**
  - 6 paraphrases is a small sample: a difference of 2 queries.
  - HERB is a single, synthetic enterprise dataset.
  - hit@10 is lenient.

## Switching models

1. Give `Embedder` separate query and document modes, so that it uses the model's own prompts.
2. Change `EMBEDDING_MODEL` and `QUERY_INSTRUCTION`, and accept the model's license on Hugging Face.
3. Run `make reindex` (Qdrant moves to 768-dim vectors; the API checks the dimensions at startup).
4. Rerun `make search-check` and `make leakage ARGS=--read-only`.
