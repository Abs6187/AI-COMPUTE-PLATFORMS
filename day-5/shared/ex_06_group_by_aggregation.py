"""Day 05 Exercise 6: groupBy() & Multiple Aggregations (count, sum, avg, min, max, desc).

Demonstrates cleaning category strings and aggregating order_count, total_revenue,
avg_order_value, min_order, and max_order per category sorted descending.
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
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
    .appName("Ex6 GroupBy Aggregation")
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
])

docker_csv = "/tmp/spark-work/data/orders.csv"
local_csv = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data", "orders.csv")
csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

if not os.path.exists(csv_path):
    print(f"[ERROR] Input CSV not found: {csv_path}")
    spark.stop()
    sys.exit(1)

df = spark.read.csv(csv_path, header=True, schema=schema)

# Normalize dirty category strings (e.g. "sports! ", NULL -> "Unknown")
df_clean = df.withColumn(
    "category",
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

# Group by category with count, sum, avg, min, max, ordered descending by Order_count
summary_df = (
    df_clean.filter(F.col("total_amount").isNotNull())
    .groupBy("category")
    .agg(
        F.count("*").alias("Order_count"),
        F.sum("quantity").alias("Total_qty"),
        F.round(F.sum("total_amount"), 2).alias("Total_revenue"),
        F.round(F.avg("total_amount"), 2).alias("Avg_order"),
        F.round(F.min("total_amount"), 2).alias("Min_order"),
        F.round(F.max("total_amount"), 2).alias("Max_order"),
    )
    .orderBy(F.desc("Order_count"))
)

print("--- Category Aggregation (Ordered by Order_count DESC) ---")
summary_df.show(truncate=False)

# Multi-column groupBy: category + city ordered by Max_order DESC
print("--- Top 10 Category x City by Max_order DESC ---")
(
    df_clean.filter(F.col("total_amount").isNotNull())
    .groupBy("category", "city")
    .agg(
        F.count("*").alias("Order_count"),
        F.round(F.min("total_amount"), 2).alias("Min_order"),
        F.round(F.max("total_amount"), 2).alias("Max_order"),
    )
    .orderBy(F.desc("Max_order"))
    .show(10, truncate=False)
)

spark.stop()
