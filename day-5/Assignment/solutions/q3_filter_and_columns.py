"""Day 05 Assignment - Question 3: Filtering & Adding Columns.

Reads data/orders.csv, filters orders where city == "Hyderabad" and
total_amount > 100, adds gross_amount = round(quantity * unit_price, 2),
selects order_id, city, category, gross_amount, total_amount, and shows 10 rows.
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
        .appName("Day05_Q3_Filter_And_Columns")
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

    result_df = (
        df.filter((F.col("city") == "Hyderabad") & (F.col("total_amount") > 100))
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .select("order_id", "city", "category", "gross_amount", "total_amount")
    )

    result_df.show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
