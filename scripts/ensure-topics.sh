#!/usr/bin/env bash
# Creates the CDC topic and its dead-letter topic with unlimited retention before anything
# writes to them, and sets the same config on existing topics. Idempotent; run by `make up`.
#
# Why unlimited: replay checks and index rebuilds read the CDC topic from the beginning, and an
# indexer that was down for days must still find every delete. With the broker default
# (7 days, then delete) both silently break. Compaction would also bound the topic, but it
# leaves tombstones as the only trace of some deletes, which the indexer ignores. Parked events
# in the DLT must likewise survive until someone replays them. At this project's size (tens of
# thousands of events) keeping everything costs little disk.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
COMPOSE=(docker compose -f "$ROOT/docker/docker-compose.yml" --env-file "$ROOT/.env")
CDC="${CDC_TOPIC:-cdc.public.documents}"
DLT="${DLT_TOPIC:-cdc.public.documents.dlt}"

# The DLT also accepts records up to 2 MB: a ~1 MB CDC record plus parking headers.
for spec in "$CDC:retention.ms=-1,retention.bytes=-1" \
            "$DLT:retention.ms=-1,retention.bytes=-1,max.message.bytes=2097152"; do
  topic="${spec%%:*}"; config="${spec#*:}"
  "${COMPOSE[@]}" exec -T kafka kafka-topics --bootstrap-server kafka:29092 --create \
    --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1 >/dev/null
  "${COMPOSE[@]}" exec -T kafka kafka-configs --bootstrap-server kafka:29092 --alter \
    --entity-type topics --entity-name "$topic" --add-config "$config" >/dev/null
  echo "topic $topic: $config"
done
