#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."

PG_CONTAINER="${PG_CONTAINER:-university-reports-system-postgres-1}"

echo "Waiting for Kafka Connect (internal http://kafka-connect:8083)..."
for _ in $(seq 1 45); do
  if docker compose exec -T kafka-connect curl -fsS http://localhost:8083/connectors >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

CONNECTORS=(
  "connectors/debezium-postgres-connector.json"
  "connectors/sink-elasticsearch.json"
  "connectors/sink-redis.json"
  "connectors/sink-neo4j.json"
  "connectors/sink-mongodb-postgres-handler.json"
  "connectors/sink-mongodb-hierarchy.json"
)

if [ "$#" -gt 0 ]; then
  CONNECTORS=("$@")
fi

for cfg in "${CONNECTORS[@]}"; do
  name="$(python3 -c "import json, sys; print(json.load(open(sys.argv[1]))['name'])" "${cfg}")"
  body="$(python3 -c "import json, sys; print(json.dumps(json.load(open(sys.argv[1]))['config']))" "${cfg}")"
  echo "Registering '${name}' from ${cfg}..."
  docker compose exec -T kafka-connect curl -fsS -X PUT "http://localhost:8083/connectors/${name}/config" \
    -H "Content-Type: application/json" \
    -d "${body}" >/dev/null
  if [ "${name}" = "university-postgres-cdc" ]; then
    echo "Waiting 5s for Debezium Initial Snapshot to create Kafka topics..."
    sleep 5
  fi
done

sleep 4
echo
echo "=== Connector statuses ==="
for cfg in "${CONNECTORS[@]}"; do
  name="$(python3 -c "import json, sys; print(json.load(open(sys.argv[1]))['name'])" "${cfg}")"
  status_json="$(docker compose exec -T kafka-connect curl -fsS "http://localhost:8083/connectors/${name}/status")"
  python3 -c '
import json, sys
s = json.loads(sys.stdin.read())
tasks = [(t["id"], t["state"], (t.get("trace") or "").splitlines()[0] if t.get("trace") else "") for t in s.get("tasks", [])]
cname = s["name"]
cstate = s["connector"]["state"]
print(f"  {cname:32s} connector={cstate} tasks={tasks}")
' <<<"${status_json}"
done

echo
echo "=== Active PostgreSQL replication slots ==="
docker exec -i "${PG_CONTAINER}" psql -U postgres -d university_db -c \
  "SELECT slot_name, plugin, slot_type, active, confirmed_flush_lsn FROM pg_replication_slots;"
