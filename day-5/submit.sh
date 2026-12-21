#!/usr/bin/env bash
# ==============================================================================
# Day 05 Spark Submit Wrapper (WSL Ubuntu-24.04 -> Docker Spark 4.3.0 Cluster)
# Handles: Docker daemon check, cluster auto-start, worker memory alignment,
#          minimum 450m executor guard, and Ctrl+C zombie driver cleanup.
# Usage:   ./submit.sh <script_in_shared.py> [executor_mem] [cores]
# Example: ./submit.sh ex02_custom_schema.py
# ==============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SHARED_DIR="$SCRIPT_DIR/shared"
MASTER_CONTAINER="spark-master"
MASTER_URL="spark://spark-master:7077"

if [[ $# -lt 1 ]]; then
  echo "Usage: $0 <script.py> [executor_mem=512m] [cores=1]"
  echo "Available scripts in $SHARED_DIR:"
  ls -1 "$SHARED_DIR"/*.py 2>/dev/null | xargs -n1 basename || echo "  (none)"
  exit 1
fi

# Accept either `ex02_custom_schema.py` or `shared/ex02_custom_schema.py`
RAW_ARG="$1"
SCRIPT_NAME="$(basename "$RAW_ARG")"
LOCAL_SCRIPT="$SHARED_DIR/$SCRIPT_NAME"
CONTAINER_SCRIPT="/tmp/spark-work/shared/$SCRIPT_NAME"
EXEC_MEM="${2:-512m}"
CORES="${3:-1}"

# 1. Validate script exists in shared/ (auto-copy if found in day-5/ root)
if [[ ! -f "$LOCAL_SCRIPT" && -f "$SCRIPT_DIR/$SCRIPT_NAME" ]]; then
  echo "[INFO] Found $SCRIPT_NAME in $SCRIPT_DIR; copying to $SHARED_DIR..."
  cp "$SCRIPT_DIR/$SCRIPT_NAME" "$LOCAL_SCRIPT"
fi

if [[ ! -f "$LOCAL_SCRIPT" ]]; then
  echo "[ERROR] Script not found: $LOCAL_SCRIPT"
  echo "Fix with cp (in WSL):"
  echo "  cp ./$SCRIPT_NAME ./shared/$SCRIPT_NAME"
  echo "Or copy directly into container:"
  echo "  docker cp ./$SCRIPT_NAME spark-master:/tmp/spark-work/shared/$SCRIPT_NAME"
  exit 1
fi

# 2. Enforce Spark 4.3 minimum executor memory (>= 450m)
MEM_NUM="${EXEC_MEM%[mMgG]}"
MEM_UNIT="${EXEC_MEM: -1}"
if [[ "$MEM_UNIT" == "m" || "$MEM_UNIT" == "M" ]] && (( MEM_NUM < 450 )); then
  echo "[WARN] Executor memory '$EXEC_MEM' is below Spark 4.3 minimum (450m). Adjusting to 512m."
  EXEC_MEM="512m"
fi

# 3. Verify Docker daemon is reachable from WSL
if ! docker info >/dev/null 2>&1; then
  echo "[ERROR] Cannot connect to Docker daemon at unix:///var/run/docker.sock."
  echo "Fix checklist:"
  echo "  1) Start Docker Desktop on Windows and wait ~15s."
  echo "  2) Ensure Ubuntu-24.04 is enabled in Docker Desktop -> Settings -> Resources -> WSL Integration."
  echo "  3) If still failing, run 'wsl --shutdown' in PowerShell and reopen Docker Desktop."
  exit 1
fi

# 4. Ensure spark-master and spark-worker-1 are running
cd "$SCRIPT_DIR"
if ! docker ps --format '{{.Names}}' | grep -q "^${MASTER_CONTAINER}$"; then
  echo "[INFO] Starting Spark cluster (spark-master + spark-worker-1)..."
  docker compose up -d spark-master spark-worker-1
fi

if ! docker ps --format '{{.Names}}' | grep -q "^spark-worker-1$"; then
  echo "[INFO] Starting spark-worker-1..."
  docker compose up -d spark-worker-1
fi

# 5. Wait until at least 1 worker is registered on Spark Master UI (:8080/json/)
echo "[INFO] Checking Spark Master ($MASTER_URL) for active workers..."
READY=0
for _ in $(seq 1 15); do
  if docker exec "$MASTER_CONTAINER" python3 -c "import urllib.request,json,sys; d=json.loads(urllib.request.urlopen('http://localhost:8080/json/').read()); sys.exit(0 if len(d.get('workers',[]))>0 else 1)" 2>/dev/null; then
    READY=1
    break
  fi
  sleep 2
done
if [[ "$READY" -eq 0 ]]; then
  echo "[ERROR] No Spark workers registered at http://localhost:8080. Check 'docker compose logs spark-worker-1'."
  exit 1
fi

# 6. Trap Ctrl+C / termination so cancelled jobs don't leave zombie drivers in Spark UI
cleanup_on_interrupt() {
  echo ""
  echo "[WARN] Interrupted! Cleaning up any leftover driver for $SCRIPT_NAME..."
  docker exec "$MASTER_CONTAINER" pkill -f "$SCRIPT_NAME" >/dev/null 2>&1 || true
  exit 130
}
trap cleanup_on_interrupt INT TERM

# 7. Submit job to Spark Standalone cluster (with quiet log4j2.properties if present)
EXTRA_CONF=()
if [[ -f "$SHARED_DIR/log4j2.properties" ]]; then
  EXTRA_CONF+=(
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
    --conf "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
  )
fi

echo "[INFO] Submitting $SCRIPT_NAME (executor-memory=$EXEC_MEM, total-executor-cores=$CORES)..."
docker exec "$MASTER_CONTAINER" /opt/spark/bin/spark-submit \
  --master "$MASTER_URL" \
  --executor-memory "$EXEC_MEM" \
  --total-executor-cores "$CORES" \
  "${EXTRA_CONF[@]}" \
  "$CONTAINER_SCRIPT"
