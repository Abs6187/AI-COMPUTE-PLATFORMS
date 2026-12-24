#!/usr/bin/env bash
set -euo pipefail

if [ $# -lt 1 ]; then
  echo "Usage: ./submit.sh <script.py> [spark_master_url]"
  echo "  Default spark_master_url : spark://spark-master:7077"
  exit 1
fi

SCRIPT="$1"
MASTER_URL="${2:-spark://spark-master:7077}"
if [ "$MASTER_URL" = "spark://localhost:7077" ]; then
  MASTER_URL="spark://spark-master:7077"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SCRIPT_NAME="$(basename "$SCRIPT")"

if [ ! -f "$SCRIPT_DIR/$SCRIPT" ]; then
  echo "Error: Script not found at $SCRIPT_DIR/$SCRIPT" >&2
  exit 1
fi

KAFKA_JARS=(
  "org.apache.spark_spark-sql-kafka-0-10_2.13-4.3.0.jar"
  "org.apache.spark_spark-token-provider-kafka-0-10_2.13-4.3.0.jar"
  "org.apache.kafka_kafka-clients-3.9.2.jar"
  "at.yawk.lz4_lz4-java-1.11.0.jar"
  "org.xerial.snappy_snappy-java-1.1.10.8.jar"
  "org.slf4j_slf4j-api-2.0.17.jar"
  "org.apache.hadoop_hadoop-client-runtime-3.5.0.jar"
  "org.apache.hadoop_hadoop-client-api-3.5.0.jar"
  "com.google.code.findbugs_jsr305-3.0.0.jar"
  "org.scala-lang.modules_scala-parallel-collections_2.13-1.2.0.jar"
  "org.apache.commons_commons-pool2-2.13.1.jar"
)

docker exec spark-master mkdir -p /tmp/spark-work /tmp/kafka-jars

USE_LOCAL_JARS=true
JAR_PATHS=()
for jar in "${KAFKA_JARS[@]}"; do
  if ! docker exec spark-master test -f "/tmp/kafka-jars/$jar"; then
    if [ -f "$HOME/.ivy2.5.2/jars/$jar" ]; then
      docker cp "$HOME/.ivy2.5.2/jars/$jar" "spark-master:/tmp/kafka-jars/$jar" >/dev/null
    elif docker exec spark-master test -f "/tmp/.ivy2/jars/$jar"; then
      docker exec spark-master cp "/tmp/.ivy2/jars/$jar" "/tmp/kafka-jars/$jar"
    else
      USE_LOCAL_JARS=false
      break
    fi
  fi
  JAR_PATHS+=("/tmp/kafka-jars/$jar")
done

docker cp "$SCRIPT_DIR/$SCRIPT" "spark-master:/tmp/spark-work/$SCRIPT_NAME" >/dev/null

EXTRA_ARGS=(
  --master "$MASTER_URL"
  --deploy-mode client
  --executor-memory 512m
  --total-executor-cores 1
)

if [ "$USE_LOCAL_JARS" = true ]; then
  JARS_CSV="$(IFS=,; echo "${JAR_PATHS[*]}")"
  EXTRA_ARGS+=(--jars "$JARS_CSV")
else
  echo "Local JAR cache incomplete; falling back to --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"
  EXTRA_ARGS+=(
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0
    --conf spark.jars.ivy=/tmp/.ivy2
  )
fi

if [ -f "$SCRIPT_DIR/shared/log4j2.properties" ]; then
  EXTRA_ARGS+=(
    --conf "spark.driver.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
    --conf "spark.executor.extraJavaOptions=-Dlog4j2.configurationFile=file:/tmp/spark-work/shared/log4j2.properties"
  )
fi

exec docker exec spark-master /opt/spark/bin/spark-submit \
  "${EXTRA_ARGS[@]}" \
  "/tmp/spark-work/$SCRIPT_NAME"
