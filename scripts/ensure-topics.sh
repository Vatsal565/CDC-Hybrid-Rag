#!/usr/bin/env bash
# Creates the CDC topic with unlimited retention before Debezium first writes to it, and sets
# the same config on an existing topic. Idempotent; run by `make up`.
#
# Why unlimited: replay checks and index rebuilds read the topic from the beginning, and an
# indexer that was down for days must still find every delete. With the broker default
# (7 days, then delete) both silently break. Compaction would also bound the topic, but it
# leaves tombstones as the only trace of some deletes, which the indexer ignores. At this
# project's size (tens of thousands of events) keeping everything costs little disk.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/docker/docker-compose.yml" --env-file "$ROOT/.env")
TOPIC="${CDC_TOPIC:-cdc.public.documents}"

"${COMPOSE[@]}" exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create \
  --if-not-exists --topic "$TOPIC" --partitions 1 --replication-factor 1 \
  --config retention.ms=-1 --config retention.bytes=-1 >/dev/null
"${COMPOSE[@]}" exec -T kafka kafka-configs --bootstrap-server kafka:29092 --alter \
  --entity-type topics --entity-name "$TOPIC" \
  --add-config retention.ms=-1,retention.bytes=-1 >/dev/null
echo "topic $TOPIC: retention unlimited"
