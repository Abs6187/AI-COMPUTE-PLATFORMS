"""Day 05 Assignment - Question 2: Schema Enforcement & Corrupt Record Check.

Reads data/orders_corrupt.csv with an explicit StructType schema in PERMISSIVE
mode (columnNameOfCorruptRecord="_corrupt_record"), prints the valid row count,
and displays the corrupt row(s).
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


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day05_Q2_Corrupt_Check")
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
    local_csv = os.path.join(
        os.path.dirname(os.path.abspath(__file__)), "..", "..", "data", "orders_corrupt.csv"
    )
    csv_path = docker_csv if os.path.exists(docker_csv) else local_csv

    df = (
        spark.read
        .option("header", True)
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt_record")
        .schema(schema)
        .csv(csv_path)
        .cache()
    )

    valid_count = df.filter(df._corrupt_record.isNull()).count()
    corrupt_df = df.filter(df._corrupt_record.isNotNull()).select(
        "order_id", "quantity", "_corrupt_record"
    )

    print(f"Valid row count: {valid_count}")
    print(f"Corrupt row count: {corrupt_df.count()}")
    corrupt_df.show(truncate=False)

    df.unpersist()

    spark.stop()


if __name__ == "__main__":
    main()
