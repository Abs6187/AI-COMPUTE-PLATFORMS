"""Day 05 Exercise 3: DataFrame Summary & Exploratory Data Analysis (EDA) on orders.csv.

Computes summary statistics (describe / summary), category revenue aggregations,
city totals, and payment method distributions on the Spark Standalone cluster.
"""

import os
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
    .appName("Ex3 DataFrame Summary")
    .config("spark.executor.memory", "512m")
    .config("spark.cores.max", "1")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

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
])

docker_csv = "/tmp/spark-work/data/orders.csv"
local_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "orders.csv")
csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

df = spark.read.csv(csv_path, header=True, schema=schema)

print(f"Loaded: {csv_path} | Rows: {df.count()} | Columns: {len(df.columns)}")

print("\n--- Numeric Summary (describe) ---")
df.describe("quantity", "unit_price", "discount_pct", "total_amount").show()

print("--- Quantile Summary (summary) ---")
df.select("quantity", "unit_price", "total_amount").summary(
    "count", "mean", "stddev", "min", "50%", "max"
).show()

print("--- Category Summary ---")
(
    df.groupBy("category")
    .agg(
        F.count("*").alias("orders"),
        F.sum("quantity").alias("total_qty"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("discount_pct"), 2).alias("avg_discount_pct"),
    )
    .orderBy(F.desc("total_revenue"))
    .show()
)

print("--- City & Payment Method Breakdown ---")
df.groupBy("city").agg(
    F.count("*").alias("orders"),
    F.round(F.sum("total_amount"), 2).alias("revenue"),
).orderBy(F.desc("revenue")).show()

df.groupBy("payment_method").count().orderBy(F.desc("count")).show()

# ==============================================================================
# Error-Handled Type & String Cleaning Demo ("What if...?" Scenarios)
# ==============================================================================
# WHAT IF 1: A numeric column arrives as StringType (e.g., inferSchema on corrupt CSV
#            containing "TWO" or "N/A") and we try to sum() or cast() it directly?
#   - In Spark 4.x ANSI mode, `col("quantity").cast("int")` THROWS SparkNumberFormatException
#     on "TWO", crashing the entire job.
#   - Running numeric aggregations on uncast strings can fail with AnalysisException
#     (DATATYPE_MISMATCH) or return NULLs.
# FIX: Use `try_cast(...)` (returns NULL on bad values instead of crashing) + try/except.
try:
    df_safe = (
        df.withColumn("qty_safe", F.expr("try_cast(quantity as int)"))
          .withColumn("price_safe", F.expr("try_cast(unit_price as double)"))
    )
except AnalysisException as exc:
    print(f"[ERROR] Schema/Column mismatch during safe cast: {exc}")
    df_safe = df

# WHAT IF 2: A string feature (like `category`) has NULLs, extra spaces, or punctuation
#            (e.g., "sports! ", "books! ", NULL as observed in orders.csv)?
#   - Without cleaning, groupBy("category") splits "Sports" and "sports! " into separate rows,
#     skewing revenue totals and ML one-hot encoding.
# FIX: Coalesce NULLs -> strip punctuation -> trim whitespace -> normalize casing.
df_cleaned = df_safe.withColumn(
    "category_clean",
    F.initcap(
        F.trim(
            F.regexp_replace(
                F.coalesce(F.col("category"), F.lit("Unknown")),
                r"[^a-zA-Z0-9\s]",
                "",
            )
        )
    ),
)

print("--- Cleaned Category Summary (No Dirty Splits / NULLs) ---")
(
    df_cleaned.groupBy("category_clean")
    .agg(
        F.count("*").alias("orders"),
        F.sum("qty_safe").alias("total_qty"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
    )
    .orderBy(F.desc("total_revenue"))
    .show()
)

spark.stop()
