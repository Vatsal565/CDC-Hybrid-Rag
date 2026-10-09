# Dataset Choice

Research for open question #1 in [implementation_plan.md](implementation_plan.md) (synthetic vs real dataset). Researched 2026-10-07; HERB verified and loaded 2026-10-09 (`make seed`, `scripts/load_herb.py`).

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
| Question categories | `type` field: `content` (238), `person` (260), `company` (130), `pr` (167), `url` (20). The paper groups `pr` + `url` as artifact search (187). |
| Size | 28.9 MB |
| License | CC BY-NC 4.0 |
| Layout | `metadata/` (employees with `org`, org tree, customers); `products/<Product>.json` with `team` (employee ids), `customers`, one list per artifact type (`slack`, `documents`, `meeting_transcripts`, `meeting_chats`, `urls`, `prs`), `answerable_questions` (`question`, `ground_truth`, `citations`, `type`) and `unanswerable_questions` (plain strings) |

### Why it fits

- **Tenants and ACLs come from the data.** Organization -> `tenant_id`; product team -> `group:<product>`. Every product's team sits inside exactly one organization, so the mapping has no conflicts. (Channel membership isn't in the data; only who posted.)
- **Query mix.** People, customer and artifact searches target exact ids (`eid_...`, `CUST-0001`, PR links, URLs), where BM25 wins. Content questions are semantic.
- **"Not found" test.** 699 unanswerable questions exercise Phase 4's "answer not found when context is insufficient".
- **CDC stream.** Every artifact has a timestamp, so it can be replayed in time order as live inserts. Edits and deletes are generated on top.
- **ACL-change demo.** Removing an employee from a product team is itself a CDC event; showing access revoked within the freshness target is a strong demo.

### Caveats

1. **Non-commercial license.** Fine for a portfolio or research project, not for a commercial product.
2. **Synthetic (LLM-generated).** A "hybrid beats vector" result on it is less convincing alone, hence the CQADupStack cross-check.
3. **Gold evidence: verified.** Every answerable question has `citations`, a list of artifact ids. All of them resolve to artifacts in the same product (none missing, none cross-product), so recall can be measured.
4. **Many citations per question.** 71 on average (11 to 683), mostly Slack messages (53.6k of 57.9k citation references). Plain recall@10 is capped far below 1 by construction. Report recall at larger k plus a ranking metric (nDCG) or evidence hit rate (any cited artifact in the top k), per category.
5. **Aggregation questions.** Some questions (e.g. "which customer has the most bugs") cannot be answered by single-shot retrieval. Report recall per category.
6. **Short Slack messages dominate** (87% of rows; median 143 characters, max 655). There are no thread replies, so one row per message maps 1:1 to citations.

### Mapping onto `documents` (implemented in `scripts/load_herb.py`)

One row per artifact: 38,570 rows. That's 33,632 Slack messages, 3,562 PRs, 605 URLs, 400 documents, 321 meeting transcripts and 50 meeting chats, across 6 tenants of 5.6k to 7.2k rows each.

| Column | Source |
|---|---|
| `tenant_id` | organization of the product team (`einstein`, `mulesoft`, `sales`, `salesforce`, `slack`, `tableau`) |
| `acl_principals` | `["group:<Product>"]` |
| `source_type` | `slack`, `document`, `meeting_transcript`, `meeting_chat`, `url`, `pr` |
| `source_id` | `<Product>/<artifact id>`, so a question's citations map to rows by prefixing its product |
| `title` | product plus channel, document type, meeting type, PR number and title, or the URL |
| `body` | the text, prefixed with its author or participants so people-search questions are answerable (`eid_a: ...`, `Author: ...`, `Participants: ...`); PRs include their reviews, documents their feedback |
| `created_at`, `updated_at` | artifact timestamp in UTC; URLs have none and get the load time |

Data quirks found while loading:

- 30 URL ids repeat within the same product (the same link shared twice); the loader keeps the first.
- 30 more URL ids appear in several products; the product prefix in `source_id` keeps them distinct.
- Some PRs come from real open-source repos (e.g. `apache/airflow`) with `EMP_...` author ids and 2024 dates.
- Timestamps run from 2026-01 to 2027-07.

Possible richer ACL later: restrict meeting transcripts to their `participants`. That would need the evaluation to pick callers who can see each question's gold evidence.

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

1. ~~Download HERB and confirm questions carry gold evidence artifact ids.~~ Done: `citations`.
2. ~~Decide the Slack grouping and add `source_type` / `source_id` to the schema.~~ Done: one row per message.
3. ~~Write the loader.~~ Done: `make seed` bulk-loads everything.
4. ~~Record the decision in the plan's open questions.~~ Done.
5. For the freshness benchmark (Phase 6): replay artifacts in timestamp order as live inserts, then generate edits, deletes and team-membership changes.
6. For evaluation (Phase 6): export questions with citations mapped to `source_id`, and load 3-4 CQADupStack subforums.

## Sources

- HERB: [dataset](https://huggingface.co/datasets/Salesforce/HERB), [paper (arXiv 2506.23139)](https://arxiv.org/html/2506.23139v1), [code](https://github.com/SalesforceAIResearch/HERB)
- CQADupStack: [BEIR paper](https://arxiv.org/pdf/2104.08663), [qrels](https://huggingface.co/datasets/BeIR/cqadupstack-qrels/tree/main/programmers), [programmers subset card](https://huggingface.co/datasets/orgrctera/beir_cqadupstack_programmers/commit/cdd1d6b2f76bfc4cc756a25694c3cf78d8006edf)
- WixQA: [dataset](https://huggingface.co/datasets/Wix/WixQA), [paper](https://arxiv.org/pdf/2505.08643)
- TechQA: [paper](https://arxiv.org/abs/1911.02984)
- StackExchange dump: [status (ArchiveTeam)](https://wiki.archiveteam.org/index.php/Stack_Exchange), [2025-12-31 dump](https://archive.org/details/stackexchange_20251231)
- Access control: [EnterpriseBench (EMNLP 2025)](https://aclanthology.org/2025.emnlp-main.466/), [OrgAccess](https://arxiv.org/html/2505.19165v3), [Permission-Aware RAG](https://www.researchgate.net/publication/397278007_Permission-Aware_RAG_Identity_and_Access_Management_IAM-Based_Access_Filtering_in_Multi-Resource_Environments)
