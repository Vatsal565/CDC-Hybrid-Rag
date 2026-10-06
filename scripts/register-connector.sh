#!/usr/bin/env bash
# Registers (or updates) the Debezium connector once Kafka Connect is up.
set -euo pipefail
CONNECT_URL="${CONNECT_URL:-http://localhost:8083}"
DIR="$(cd "$(dirname "$0")/.." && pwd)/docker/connectors"
for f in "$DIR"/*.json; do
  name=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['name'])" "$f")
  python3 -c "import json,sys;print(json.dumps(json.load(open(sys.argv[1]))['config']))" "$f" \
    | curl -sf -X PUT -H 'Content-Type: application/json' --data @- "$CONNECT_URL/connectors/$name/config" >/dev/null
  echo "registered connector: $name"
done
