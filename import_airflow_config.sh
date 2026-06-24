#!/usr/bin/env bash
# Builds the Docker image, starts all services, then imports Airflow variables
# and connections from airflow_variables.json and airflow_connections.json.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCHEDULER="rts-package-engine-airflow-scheduler-1"
VARS_FILE="$SCRIPT_DIR/airflow_variables.json"
CONNS_FILE="$SCRIPT_DIR/airflow_connections.json"

# ── 1. Build image ────────────────────────────────────────────────────────────
echo "==> Building Docker image..."
docker compose -f "$SCRIPT_DIR/docker-compose.yaml" build

# ── 2. Start all services ─────────────────────────────────────────────────────
echo "==> Starting services..."
docker compose -f "$SCRIPT_DIR/docker-compose.yaml" up -d

# ── 3. Wait for the scheduler to be healthy ───────────────────────────────────
echo "==> Waiting for scheduler to become healthy (max 5 min)..."
TIMEOUT=300
ELAPSED=0
until docker inspect --format='{{.State.Health.Status}}' "$SCHEDULER" 2>/dev/null | grep -q "healthy"; do
  if [ "$ELAPSED" -ge "$TIMEOUT" ]; then
    echo "ERROR: Scheduler did not become healthy within ${TIMEOUT}s. Check logs:"
    echo "  docker compose logs airflow-scheduler"
    exit 1
  fi
  printf "  waiting... (%ds)\r" "$ELAPSED"
  sleep 5
  ELAPSED=$((ELAPSED + 5))
done
echo "==> Scheduler is healthy."

# ── 4. Strip // comments from variables file and import ───────────────────────
echo "==> Importing Airflow variables..."
CLEAN_VARS=$(grep -v '^\s*//' "$VARS_FILE")

docker exec -i "$SCHEDULER" bash -c '
  tmpfile=$(mktemp /tmp/airflow_vars_XXXXXX.json)
  cat > "$tmpfile"
  airflow variables import "$tmpfile"
  rm -f "$tmpfile"
' <<< "$CLEAN_VARS"

echo "==> Variables imported."

# ── 5. Import connections ─────────────────────────────────────────────────────
echo "==> Importing Airflow connections..."
docker exec -i "$SCHEDULER" bash -c '
  tmpfile=$(mktemp /tmp/airflow_conns_XXXXXX.json)
  cat > "$tmpfile"
  airflow connections import "$tmpfile"
  rm -f "$tmpfile"
' < "$CONNS_FILE"

echo "==> Connections imported."

# ── 6. Verify ─────────────────────────────────────────────────────────────────
echo ""
echo "==> Variables:"
docker exec "$SCHEDULER" airflow variables list

echo ""
echo "==> Connections:"
docker exec "$SCHEDULER" airflow connections list

echo ""
echo "Done. Airflow UI: http://localhost:8080  (airflow / airflow)"
