"""Day 05 Assignment - Question 4: GroupBy, Aggregation & Sorting.

Reads data/orders.csv, groups by city, computes order_count and total_revenue,
sorts from highest to lowest total_revenue, and displays the summary table.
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


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day05_Q4_GroupBy_Summary")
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
    local_csv = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "..", "data", "orders.csv"
    )
    csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

    df = spark.read.csv(csv_path, header=True, schema=schema)

    summary_df = (
        df.groupBy("city")
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
        .orderBy(F.desc("total_revenue"))
    )

    summary_df.show(truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
