"""Day 05 Exercise 5: Adding New Columns (discount_amount) in PERMISSIVE Mode.

Loads orders_corrupt.csv in PERMISSIVE mode, filters rows where discount_pct > 0,
and computes gross_amount, discount_amount, and net_amount columns.
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.utils import AnalysisException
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
    .appName("Ex5 New Columns")
    .config("spark.executor.memory", "512m")
    .config("spark.cores.max", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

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

if not os.path.exists(csv_path):
    print(f"[ERROR] Input CSV not found: {csv_path}")
    print("Fix: copy orders_corrupt.csv into day-5/data/ (WSL: cp <src>/orders_corrupt.csv /mnt/d/ai-compute-labs/AI-COMPUTE-PLATFORMS/day-5/data/)")
    spark.stop()
    sys.exit(1)

# Read in PERMISSIVE mode so corrupt rows don't abort the job
try:
    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(csv_path)
    )
except AnalysisException as exc:
    print(f"[ERROR] Failed to read CSV at {csv_path}: {exc}")
    spark.stop()
    sys.exit(1)

# Filter discounted orders (discount_pct > 0) with valid numeric fields, then add new columns
df_discounted = (
    df.filter(
        (df._corrupt_record.isNull())
        & (df.discount_pct > 0)
        & (df.unit_price.isNotNull())
        & (df.quantity.isNotNull())
    )
    .withColumn("gross_amount", F.round(df.unit_price * df.quantity, 2))
    .withColumn("discount_amount", F.round(df.unit_price * df.quantity * (df.discount_pct / 100.0), 2))
    .withColumn("net_amount", F.round(F.col("gross_amount") - F.col("discount_amount"), 2))
)

print(f"Discounted valid orders (discount_pct > 0): {df_discounted.count()}")
df_discounted.select(
    "order_id",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "gross_amount",
    "discount_amount",
    "net_amount",
).show(10, truncate=False)

spark.stop()
