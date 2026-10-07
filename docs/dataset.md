# Dataset Choice

Research for open question #1 in [implementation_plan.md](implementation_plan.md) (synthetic vs real dataset). Researched 2026-10-07.

## Recommendation

**Primary: [HERB](https://huggingface.co/datasets/Salesforce/HERB)** (Salesforce, Heterogeneous Enterprise RAG Benchmark).
**Secondary: [CQADupStack](https://arxiv.org/pdf/2104.08663)** (BEIR), used only to cross-check the recall@k claim on human-labelled data.

No single public dataset covers every requirement below; HERB covers the most.

## What the dataset must support

| Requirement | Why | Goal it serves |
|---|---|---|
| Labelled queries (query -> relevant doc ids) | recall@k needs ground truth | Hybrid + RRF beats vector-only |
| Mix of exact-identifier and semantic queries | Exact ids favour BM25, paraphrases favour vectors; the mix is what shows hybrid winning | Hybrid + RRF beats vector-only |
| Natural tenant / ACL structure | Leakage tests are more meaningful than with random ACLs | Zero cross-tenant leakage |
| Documents that contain answers, plus unanswerable questions | Grounded answers with citations, and "not found" behaviour | Phase 4 |
| Timestamps or edits | Replay into Postgres as a CDC stream | Freshness p95 < 5s |
| Laptop-sized, usable license | Local stack, public repo | All |

## Primary: HERB

A synthetic but realistic company: 530 employees, 6 organizations, 30 products (5 per org, 3 teams per org).

| Property | Value |
|---|---|
| Artifacts | 39,190: 33,632 Slack messages (302 channels), 3,562 pull requests, 575 shared URLs, 400 documents, 321 meeting transcripts, 50 meeting chats, 120 customer profiles |
| Questions | 815 answerable + 699 unanswerable (1,514 total) |
| Question categories | Content (238), people search (260), customer search (130), artifact search (187) |
| Size | 28.9 MB |
| License | CC BY-NC 4.0 |
| Layout | `metadata/` (employees, org tree, customers); `products/<Product>.json` with `team` (employee ids), `customers`, `artifacts` |

### Why it fits

- **Tenants and ACLs come from the data.** Organization -> `tenant_id`; product team -> `group:<product>`; channel membership -> individual principals.
- **Query mix.** People, customer and artifact searches target exact ids (`eid_...`, `CUST-0001`, PR links, URLs), where BM25 wins. Content questions are semantic.
- **"Not found" test.** 699 unanswerable questions exercise Phase 4's "answer not found when context is insufficient".
- **CDC stream.** Every artifact has a timestamp, so it can be replayed in time order as live inserts. Edits and deletes are generated on top.
- **ACL-change demo.** Removing an employee from a product team is itself a CDC event; showing access revoked within the freshness target is a strong demo.

### Caveats

1. **Non-commercial license.** Fine for a portfolio or research project, not for a commercial product.
2. **Synthetic (LLM-generated).** A "hybrid beats vector" result on it is less convincing alone, hence the CQADupStack cross-check.
3. **Gold evidence ids not yet confirmed.** The paper says artifacts are linked to the questions they support, but does not report retrieval recall against them, and the field was not confirmed in the released JSON. **Verify this first after download**; recall@k depends on it.
4. **Aggregation questions.** Some questions (e.g. "which customer has the most bugs") cannot be answered by single-shot retrieval. Report recall per category.
5. **Short Slack messages dominate** (86% of artifacts). Decide how they map onto `documents`, e.g. one row per channel per day, with message ids kept so gold evidence still maps to rows.

### Mapping onto `documents`

| Column | Source |
|---|---|
| `tenant_id` | organization |
| `acl_principals` | product team employee ids, `group:<product>`, channel members for Slack |
| `title` | artifact type + channel / document / PR title |
| `body` | message, transcript, document or PR text |
| `updated_at` | artifact timestamp |

The schema will likely need `source_type` and `source_id` columns so evaluation can map gold artifact ids back to rows.

## Secondary: CQADupStack (BEIR)

| Property | Value |
|---|---|
| Corpus | ~457k StackExchange questions across 12 subforums (android, english, gaming, gis, mathematica, physics, programmers, stats, tex, unix, webmasters, wordpress) |
| Queries | ~13k, human-labelled duplicates (e.g. programmers: ~32k docs, 876 queries, ~1.9 relevant per query) |
| License | CC BY-SA 4.0 |
| Format | BEIR corpus / queries / qrels on Hugging Face |

- **Strengths:** human labels; subforums act as tenants; text full of commands, error strings and macros alongside paraphrased duplicates; published BM25 and dense baselines (BEIR, MTEB) to sanity-check our numbers.
- **Weakness:** the corpus holds questions only, no answers, so it is poor for testing `/answer`.
- **Use:** load 3-4 subforums and run the recall@k comparison (vector vs BM25 vs hybrid) only.

## Alternatives considered

| Dataset | Strength | Why not primary |
|---|---|---|
| [WixQA](https://huggingface.co/datasets/Wix/WixQA) | MIT; 6,221-article support KB; 200 expert-written + 200 simulated queries with gold `article_ids` and reference answers | Single tenant; few exact-identifier queries. Best pick if a permissive license is required. |
| [TechQA](https://arxiv.org/abs/1911.02984) (IBM) | Technotes full of error codes | License unclear; no tenants; 800k technotes is heavy |
| Raw StackExchange dump | Real edit history (`PostHistory`) | Since 2024 the terms exclude commercial use and LLM training; 90+ GB |
| Fully LLM-generated | Total control over tenants, ids, edits | We would write our own relevance labels, making the evaluation circular |
| [EnterpriseBench](https://aclanthology.org/2025.emnlp-main.466/), [OrgAccess](https://arxiv.org/html/2505.19165v3) | Access-control focus | Built for agent tasks or permission reasoning, not retrieval with relevance labels |

## Next steps

1. Download HERB and confirm questions carry gold evidence artifact ids.
2. Decide the Slack grouping and add `source_type` / `source_id` to the schema.
3. Write the loader: replay artifacts in timestamp order into Postgres, then generate edits, deletes and team-membership changes.
4. Record the decision in the plan's open questions.

## Sources

- HERB: [dataset](https://huggingface.co/datasets/Salesforce/HERB), [paper (arXiv 2506.23139)](https://arxiv.org/html/2506.23139v1), [code](https://github.com/SalesforceAIResearch/HERB)
- CQADupStack: [BEIR paper](https://arxiv.org/pdf/2104.08663), [qrels](https://huggingface.co/datasets/BeIR/cqadupstack-qrels/tree/main/programmers), [programmers subset card](https://huggingface.co/datasets/orgrctera/beir_cqadupstack_programmers/commit/cdd1d6b2f76bfc4cc756a25694c3cf78d8006edf)
- WixQA: [dataset](https://huggingface.co/datasets/Wix/WixQA), [paper](https://arxiv.org/pdf/2505.08643)
- TechQA: [paper](https://arxiv.org/abs/1911.02984)
- StackExchange dump: [status (ArchiveTeam)](https://wiki.archiveteam.org/index.php/Stack_Exchange), [2025-12-31 dump](https://archive.org/details/stackexchange_20251231)
- Access control: [EnterpriseBench (EMNLP 2025)](https://aclanthology.org/2025.emnlp-main.466/), [OrgAccess](https://arxiv.org/html/2505.19165v3), [Permission-Aware RAG](https://www.researchgate.net/publication/397278007_Permission-Aware_RAG_Identity_and_Access_Management_IAM-Based_Access_Filtering_in_Multi-Resource_Environments)
