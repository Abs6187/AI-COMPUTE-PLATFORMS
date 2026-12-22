#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: ./submit.sh <script.py> [spark_master_url] [driver_host]"
  echo "  Default spark_master_url : spark://localhost:7077"
  echo "  Default driver_host      : host.docker.internal"
  echo ""
  echo "Examples:"
  echo "  ./submit.sh ex01_schema_inference_pitfall.py"
  echo "  ./submit.sh ex09_vectorized_pandas_udf.py spark://192.168.1.50:7077 192.168.1.101"
  exit 1
fi

SCRIPT="$1"
MASTER_URL="${2:-spark://localhost:7077}"
DRIVER_HOST="${3:-host.docker.internal}"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
if [ -L /tmp/spark-work ]; then rm -f /tmp/spark-work; fi
mkdir -p /tmp/spark-work
ln -sfn "$SCRIPT_DIR/data" /tmp/spark-work/data
ln -sfn "$SCRIPT_DIR/shared" /tmp/spark-work/shared
cd /tmp/spark-work

exec spark-submit \
  --master "$MASTER_URL" \
  --packages com.mysql:mysql-connector-j:8.4.0 \
  --deploy-mode client \
  --conf "spark.driver.host=$DRIVER_HOST" \
  --conf "spark.driver.bindAddress=0.0.0.0" \
  --conf "spark.driver.port=35000" \
  --conf "spark.blockManager.port=35001" \
  "$SCRIPT_DIR/$SCRIPT"
