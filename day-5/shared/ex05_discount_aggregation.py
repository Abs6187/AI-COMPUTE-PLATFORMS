"""Day 05 Exercise 5: Discount Impact & What-If Revenue Aggregation on orders.csv.

Calculates gross amount, total discount given, and simulates reducing discounts
(e.g., -5% points, 50% cut, or 10% cap) using PySpark aggregations.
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
    .appName("Ex5 Discount Aggregation")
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

df = spark.read.csv(csv_path, header=True, schema=schema)

# Keep rows with valid price, discount, and total_amount
valid_df = df.filter(
    F.col("unit_price").isNotNull()
    & F.col("discount_pct").isNotNull()
    & F.col("total_amount").isNotNull()
)

# Compute gross amount, current discount given, and 3 "reduce discount" scenarios
sim_df = (
    valid_df
    .withColumn("category_clean", F.initcap(F.trim(F.regexp_replace(F.coalesce(F.col("category"), F.lit("Unknown")), r"[^a-zA-Z0-9\s]", ""))))
    .withColumn("gross_amount", F.col("quantity") * F.col("unit_price"))
    .withColumn("discount_given", F.col("gross_amount") - F.col("total_amount"))
    .withColumn("rev_cap_10pct", F.col("gross_amount") * (1.0 - F.least(F.col("discount_pct"), F.lit(10.0)) / 100.0))
    .withColumn("rev_minus_5pct", F.col("gross_amount") * (1.0 - F.greatest(F.col("discount_pct") - 5.0, F.lit(0.0)) / 100.0))
    .withColumn("rev_half_disc", F.col("gross_amount") * (1.0 - (F.col("discount_pct") * 0.5) / 100.0))
)

print("--- 1. Overall Discount & What-If Revenue Summary ---")
sim_df.agg(
    F.count("*").alias("valid_orders"),
    F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
    F.round(F.sum("discount_given"), 2).alias("current_discount_given"),
    F.round(F.sum("total_amount"), 2).alias("current_net_revenue"),
    F.round(F.sum("rev_cap_10pct"), 2).alias("if_cap_10pct"),
    F.round(F.sum("rev_minus_5pct"), 2).alias("if_minus_5pct"),
    F.round(F.sum("rev_half_disc"), 2).alias("if_half_disc"),
).show(truncate=False)

print("--- 2. Category-Wise Gain If Discount Capped at 10% ---")
(
    sim_df.groupBy("category_clean")
    .agg(
        F.count("*").alias("orders"),
        F.round(F.avg("discount_pct"), 2).alias("avg_disc_pct"),
        F.round(F.sum("total_amount"), 2).alias("current_rev"),
        F.round(F.sum("rev_cap_10pct"), 2).alias("cap10_rev"),
        F.round(F.sum("rev_cap_10pct") - F.sum("total_amount"), 2).alias("extra_gain"),
    )
    .orderBy(F.desc("extra_gain"))
    .show(truncate=False)
)

spark.stop()
