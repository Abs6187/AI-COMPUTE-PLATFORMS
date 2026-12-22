#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PY_SCRIPT="$SCRIPT_DIR/q3_transactions_roundtrip.py"

if [[ ! -f "$PY_SCRIPT" ]]; then
  echo "Error: $PY_SCRIPT not found" >&2
  exit 1
fi

echo "=== Copying q3_transactions_roundtrip.py to spark-master ==="
docker cp "$PY_SCRIPT" spark-master:/tmp/spark-work/shared/q3_transactions_roundtrip.py

echo "=== Submitting Spark job q3_transactions_roundtrip.py ==="
docker exec spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --deploy-mode client \
  --executor-memory 512m \
  --total-executor-cores 1 \
  --packages com.mysql:mysql-connector-j:8.4.0 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties" \
  --conf "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties" \
  /tmp/spark-work/shared/q3_transactions_roundtrip.py

echo "=== Verifying cdac_ai.upi_channel_summary in MySQL ==="
docker exec mysql8server mysql -uroot -pWelcome#123 -e "SELECT * FROM cdac_ai.upi_channel_summary;"
