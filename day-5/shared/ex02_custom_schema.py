"""Day 05 Exercise 2: Explicit Custom Schema (StructType / StructField) on orders_corrupt.csv.

Fixes the inferSchema pitfall from ex01 by enforcing exact column types upfront
(e.g., IntegerType for `quantity` instead of widening to StringType on corrupt rows).
"""

import os
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

spark = (
    SparkSession.builder
    .appName("Ex2 Custom Schema")
    .config("spark.executor.memory", "512m")
    .config("spark.cores.max", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# Explicit schema matching all 11 columns of orders.csv / orders_corrupt.csv
schema = StructType([
    StructField("order_id", StringType(), nullable=False),
    StructField("order_date", DateType(), nullable=True),
    StructField("customer_id", StringType(), nullable=True),
    StructField("category", StringType(), nullable=True),
    StructField("tags", StringType(), nullable=True),
    StructField("quantity", IntegerType(), nullable=True),
    StructField("unit_price", DoubleType(), nullable=True),
    StructField("discount_pct", DoubleType(), nullable=True),
    StructField("total_amount", DoubleType(), nullable=True),
    StructField("payment_method", StringType(), nullable=True),
    StructField("city", StringType(), nullable=True),
    StructField("_corrupt_record", StringType(), nullable=True),
])

docker_csv = "/tmp/spark-work/data/orders_corrupt.csv"
local_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "orders_corrupt.csv")
csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

# Read with explicit schema (PERMISSIVE mode stores raw malformed lines in _corrupt_record)
df = (
    spark.read
    .option("header", True)
    .option("mode", "PERMISSIVE")
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .schema(schema)
    .csv(csv_path)
)

print(f"Loaded: {csv_path} | Row count: {df.count()}")
df.printSchema()

print("Corrupt records captured in _corrupt_record:")
df.filter(df._corrupt_record.isNotNull()).select("order_id", "quantity", "_corrupt_record").show(truncate=False)

print("Sample clean rows:")
df.filter(df._corrupt_record.isNull()).drop("_corrupt_record").show(5, truncate=False)

# --- DROPMALFORMED mode: automatically discards any row that fails schema parsing ---
clean_schema = StructType(schema.fields[:-1])  # 11 columns without _corrupt_record
df_drop = (
    spark.read
    .option("header", True)
    .option("mode", "DROPMALFORMED")
    .schema(clean_schema)
    .csv(csv_path)
)

# Note: Spark CSV column-prunes count() unless all columns are parsed (e.g. via collect/show)
rows_drop = df_drop.collect()
print(f"DROPMALFORMED mode row count: {len(rows_drop)} (corrupt rows dropped)")
print("Confirm ORD-9999 is dropped:")
df_drop.filter(df_drop.order_id == "ORD-9999").show()

# --- FAILFAST mode: immediately aborts with an exception on the first malformed record ---
df_failfast = (
    spark.read
    .option("header", True)
    .option("mode", "FAILFAST")
    .schema(clean_schema)
    .csv(csv_path)
)
try:
    df_failfast.collect()
except Exception as exc:
    print("FAILFAST mode triggered exception as expected:")
    print(" ", str(exc).splitlines()[0])

spark.stop()
