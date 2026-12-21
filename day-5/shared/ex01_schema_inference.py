"""Day 05 Exercise 1: Schema Inference on orders_corrupt.csv.

All Spark workers have direct read-only access to /tmp/spark-work/data/orders_corrupt.csv
via the shared Docker Compose volume mount (falls back to local data/orders_corrupt.csv).
"""

import os
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Ex1 Schema Inference")
    .config("spark.executor.memory", "512m")
    .config("spark.cores.max", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

docker_csv = "/tmp/spark-work/data/orders_corrupt.csv"
local_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "orders_corrupt.csv")
csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

# Infer schema from orders_corrupt.csv (corrupt rows often force numeric/date columns to string)
df = spark.read.csv(csv_path, header=True, inferSchema=True)

print(f"Loaded: {csv_path} | Row count: {df.count()}")
df.printSchema()
df.show(10, truncate=False)

spark.stop()
