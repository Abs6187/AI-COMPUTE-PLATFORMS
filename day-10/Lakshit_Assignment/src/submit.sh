#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: ./submit.sh <script.py>"
  echo "Example: ./submit.sh Session1_mllib_churn.py"
  exit 1
fi

SCRIPT="$1"

docker compose exec -T -e SPARK_SUBMIT=1 spark-master \
  /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  "/opt/spark-app/$SCRIPT"
