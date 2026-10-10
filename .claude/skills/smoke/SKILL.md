---
name: smoke
description: End-to-end smoke test. Inserts, updates and deletes a row in Postgres and verifies each change reaches Kafka as a correct Debezium event and, when the indexer is running, becomes visible in OpenSearch and Qdrant, with stale replays skipped; reports commit-to-Kafka and commit-to-searchable latency. Use after changing the stack, connector, schema or indexer, or when asked whether the pipeline works.
argument-hint: "[timeout-seconds]"
allowed-tools: Bash(.venv/bin/python scripts/smoke.py*) Bash(docker compose -f docker/docker-compose.yml --env-file .env ps*) Bash(make up)
---

# Smoke test

The test lives in `scripts/smoke.py` (also `make smoke`). It writes one row in tenant `smoke`, so it never mixes with evaluation data, and deletes it as part of the test.

## Steps

1. Check the stack: `docker compose -f docker/docker-compose.yml --env-file .env ps`. If services are missing or not running, start them with `make up` (safe; never `make reset`).
2. Index checks need the indexer running (`make indexer`, or `pgrep -f services.indexer` to see if it is). If it isn't, say so; the Kafka checks still run and the index checks are reported as skipped.
3. Run `.venv/bin/python scripts/smoke.py`, adding `--timeout $ARGUMENTS` if a timeout was given (default 30s per step). If `.venv` is missing, set it up first as described in CLAUDE.md.
4. Report the latency table, each check's PASS/FAIL, and the overall result. Normal: commit-to-Kafka a few hundred ms, commit-to-searchable under 1s. Flag anything over 2s; the plan's target is 5s at p95.

## What it checks

- **Kafka:** events arrive in order c, u, d with increasing `source.lsn`, full before-images and a tombstone.
- **Indexes** (plan decisions #2 and #3): the insert is searchable in both stores; the update replaces the chunks; the original insert event re-published after the update is skipped (both stores keep the update); the delete removes the chunks; the insert re-published after the delete is skipped (no resurrection).

## On failure

- Don't change the stack destructively. Hand the full output to the `stack-doctor` agent to find the root cause; for index failures, check the indexer log too.
- Typical causes: connector not RUNNING, Schema Registry down, `REPLICA IDENTITY FULL` missing (before-images empty), the topic not created yet (first row ever), or the indexer stopped or lagging (`kafka-consumer-groups --describe --group indexer`).
