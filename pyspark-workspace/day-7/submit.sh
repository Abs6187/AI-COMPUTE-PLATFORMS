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

JAR_PATHS=()
for jar in "${KAFKA_JARS[@]}"; do
  if ! docker exec spark-master test -f "/tmp/kafka-jars/$jar"; then
    if [ -f "$HOME/.ivy2.5.2/jars/$jar" ]; then
      docker cp "$HOME/.ivy2.5.2/jars/$jar" "spark-master:/tmp/kafka-jars/$jar" >/dev/null
    else
      echo "Missing Kafka JAR in $HOME/.ivy2.5.2/jars/$jar" >&2
      exit 1
    fi
  fi
  JAR_PATHS+=("/tmp/kafka-jars/$jar")
done

JARS_CSV="$(IFS=,; echo "${JAR_PATHS[*]}")"

docker cp "$SCRIPT_DIR/$SCRIPT" "spark-master:/tmp/spark-work/$SCRIPT_NAME" >/dev/null

exec docker exec spark-master /opt/spark/bin/spark-submit \
  --master "$MASTER_URL" \
  --deploy-mode client \
  --jars "$JARS_CSV" \
  "/tmp/spark-work/$SCRIPT_NAME"
