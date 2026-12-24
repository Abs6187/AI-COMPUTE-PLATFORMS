#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: ./submit.sh <script.py> [spark_master_url]"
  exit 1
fi

SCRIPT="$1"
MASTER_URL="${2:-spark://spark-master:7077}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_NAME="$(basename "$SCRIPT")"

if [ ! -f "$SCRIPT_DIR/$SCRIPT" ]; then
  echo "Error: Script not found at $SCRIPT_DIR/$SCRIPT" >&2
  exit 1
fi

docker exec spark-master mkdir -p /tmp/spark-work /tmp/spark-work/shared/checkpoints /tmp/spark-work/shared/output
docker cp "$SCRIPT_DIR/$SCRIPT" "spark-master:/tmp/spark-work/$SCRIPT_NAME" >/dev/null

EXTRA_ARGS=(
  --master "$MASTER_URL"
  --deploy-mode client
  --executor-memory 512m
  --total-executor-cores 1
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0,com.mysql:mysql-connector-j:8.4.0"
  --conf spark.jars.ivy=/tmp/.ivy2
)

if [ -f "$SCRIPT_DIR/shared/log4j2.properties" ]; then
  EXTRA_ARGS+=(
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
    --conf "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
  )
fi

exec docker exec spark-master /opt/spark/bin/spark-submit \
  "${EXTRA_ARGS[@]}" \
  "/tmp/spark-work/$SCRIPT_NAME"
