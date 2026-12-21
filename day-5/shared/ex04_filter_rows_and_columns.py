"""Day 05 Exercise 4: Filtering Rows & Selecting Columns on orders.csv.

Demonstrates explicit schema imports (StructType/StructField), column projection
(select, drop, alias), and row filtering (filter/where, isin, between, compound &/|).
"""

import os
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
    .appName("Ex4 Filter Rows and Columns")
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

# 1. Select specific columns (column pruning) + computed net_unit_price column
df_cols = df.select(
    "order_id",
    "order_date",
    "category",
    "city",
    "quantity",
    "total_amount",
    "payment_method",
    F.round(F.col("total_amount") / F.col("quantity"), 2).alias("effective_unit_price"),
)
print("--- 1. Projected Columns (top 5) ---")
df_cols.show(5, truncate=False)

# 2. Compound row filter: high-value UPI/Card orders in Mumbai or Bengaluru
high_value_df = (
    df_cols.filter(
        (F.col("total_amount").isNotNull())
        & (F.col("total_amount") >= 500.0)
        & (F.col("city").isin("Mumbai", "Bengaluru"))
        & (F.col("payment_method").isin("UPI", "Card"))
    )
    .orderBy(F.desc("total_amount"))
)
print(f"--- 2. High-Value Mumbai/Bengaluru UPI/Card Orders (count={high_value_df.count()}) ---")
high_value_df.show(10, truncate=False)

# 3. Filter using between() and string contains() on original DataFrame, dropping unused columns
sale_df = (
    df.filter(
        (F.col("quantity").between(3, 5))
        & (F.col("tags").contains("sale"))
        & (F.col("category").isNotNull())
    )
    .drop("customer_id", "discount_pct")
)
print(f"--- 3. Bulk Sale Orders (qty 3-5 & tag 'sale', count={sale_df.count()}) ---")
sale_df.show(5, truncate=False)

spark.stop()
