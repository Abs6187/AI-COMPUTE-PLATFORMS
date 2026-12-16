"""Day 02 Assignment - Question 3: RDD Persistence & Cluster Submission.

Loads a CSV dataset, filters/parses records using a helper from utils.py,
persists the intermediate RDD with StorageLevel.MEMORY_AND_DISK, executes
three distinct actions (count, take, reduceByKey + collect), and calls unpersist().
"""

import os
from pyspark import StorageLevel
from pyspark.sql import SparkSession
from utils import parse_and_filter_line


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day02_Q3_Persistence_Cluster_Submit")
        .master("local[*]")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    data_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), "sample_data.csv")
    raw_rdd = sc.textFile(data_path, minPartitions=2)

    # Filter & parse using helper packaged via --py-files utils.py
    filtered_rdd = (
        raw_rdd.map(parse_and_filter_line)
        .filter(lambda x: x is not None)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    # Action 1: count()
    record_count = filtered_rdd.count()
    print(f"Action 1 - count(): {record_count} high-value records (amount >= 100)")

    # Action 2: take(3)
    sample_records = filtered_rdd.take(3)
    print(f"Action 2 - take(3): {sample_records}")

    # Action 3: reduceByKey + collect()
    category_totals = sorted(filtered_rdd.reduceByKey(lambda a, b: a + b).collect())
    print(f"Action 3 - reduceByKey().collect(): {category_totals}")

    filtered_rdd.unpersist()
    print("Called unpersist() on filtered_rdd successfully.")
    spark.stop()


if __name__ == "__main__":
    main()
