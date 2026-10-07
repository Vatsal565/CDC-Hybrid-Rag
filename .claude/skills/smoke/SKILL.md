---
name: smoke
description: End-to-end CDC smoke test. Inserts, updates and deletes a row in Postgres and verifies each change reaches Kafka as a correct Debezium event (and the search indexes once the indexer exists), with commit-to-Kafka latency. Use after changing the stack, connector, schema or indexer, or when asked whether the pipeline works.
argument-hint: "[timeout-seconds]"
allowed-tools: Bash(.venv/bin/python scripts/smoke.py*) Bash(docker compose -f docker/docker-compose.yml --env-file .env ps*) Bash(make up)
---

# CDC smoke test

The test lives in `scripts/smoke.py` (also `make smoke`). It writes one row in tenant `smoke`, so it never mixes with evaluation data, and deletes it as part of the test.

## Steps

1. Check the stack: `docker compose -f docker/docker-compose.yml --env-file .env ps`. If services are missing or not running, start them with `make up` (safe; never `make reset`).
2. Run `.venv/bin/python scripts/smoke.py`, adding `--timeout $ARGUMENTS` if a timeout was given (default 30s). If `.venv` is missing, set it up first as described in CLAUDE.md.
3. Report the latency table, each check's PASS/FAIL, and the overall result. Commit-to-Kafka latency of a few hundred ms is normal; flag anything over 2s.

## On failure

- Don't change the stack destructively. Hand the full output to the `stack-doctor` agent to find the root cause.
- Typical causes: connector not RUNNING, Schema Registry down, `REPLICA IDENTITY FULL` missing (before-images empty), or the topic not created yet (first row ever).

## Keeping it current

The script checks Kafka only. When the indexer lands (Phase 1), extend it to confirm, per `docs/implementation_plan.md` decisions #2 and #3:

- after insert, the document's chunks are in OpenSearch and Qdrant with `tenant_id`, `acl` and `lsn`
- after update, the new body is indexed and no stale chunks remain
- after delete, no chunks remain and `doc_versions` records `deleted: true`
- commit-to-searchable latency against the 5s p95 target
