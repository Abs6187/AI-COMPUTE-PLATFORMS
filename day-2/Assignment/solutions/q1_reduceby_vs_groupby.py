"""Day 02 Assignment - Question 1: reduceByKey vs. groupByKey Benchmark.

Generates 600,000 (category, amount) pairs, computes total sales per category
using both groupByKey().mapValues(sum) and reduceByKey(lambda a, b: a + b),
measures wall-clock runtime, and queries the Spark UI REST API for exact
Shuffle Read / Shuffle Write metrics.
"""

import json
import time
import urllib.request
from pyspark.sql import SparkSession


def fetch_stage_metrics(ui_url: str, app_id: str) -> list[dict]:
    """Fetch stage metrics from the Spark UI REST API."""
    if not ui_url:
        return []
    endpoint = f"{ui_url.rstrip('/')}/api/v1/applications/{app_id}/stages"
    with urllib.request.urlopen(endpoint, timeout=5) as resp:
        return json.loads(resp.read().decode("utf-8"))


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day02_Q1_ReduceByKey_vs_GroupByKey")
        .master("local[*]")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    num_records = 50_000
    categories = ["Electronics", "Clothing", "Groceries", "Books", "Home", "Sports"]

    # Generate 50,000 (category, amount) pairs distributed across 4 partitions
    pair_rdd = (
        sc.parallelize(range(num_records), numSlices=4)
        .map(lambda i: (categories[i % len(categories)], float((i % 100) + 1)))
        .cache()
    )
    # Materialize cache before benchmarking so data generation time is excluded
    total_count = pair_rdd.count()
    print(f"Dataset size: {total_count:,} pairs across {pair_rdd.getNumPartitions()} partitions")

    # 1. Benchmark groupByKey().mapValues(sum)
    t0 = time.perf_counter()
    groupby_result = sorted(pair_rdd.groupByKey().mapValues(sum).collect())
    groupby_time = time.perf_counter() - t0

    stages_after_groupby = fetch_stage_metrics(sc.uiWebUrl, sc.applicationId)
    groupby_stage_ids = {s["stageId"] for s in stages_after_groupby}

    # 2. Benchmark reduceByKey(lambda a, b: a + b)
    t1 = time.perf_counter()
    reduceby_result = sorted(pair_rdd.reduceByKey(lambda a, b: a + b).collect())
    reduceby_time = time.perf_counter() - t1

    stages_after_reduceby = fetch_stage_metrics(sc.uiWebUrl, sc.applicationId)

    print("\n--- Results Verification ---")
    assert groupby_result == reduceby_result, "Mismatch between groupByKey and reduceByKey!"
    for cat, total in reduceby_result:
        print(f"  {cat:<12}: {total:,.2f}")

    print("\n--- Benchmark Summary ---")
    print(f"groupByKey().mapValues(sum) : {groupby_time:.3f} s")
    print(f"reduceByKey(a + b)          : {reduceby_time:.3f} s")

    print("\n--- Spark UI Stage Shuffle Metrics ---")
    for s in sorted(stages_after_reduceby, key=lambda x: x["stageId"]):
        if s.get("status") != "COMPLETE":
            continue
        label = "groupByKey" if s["stageId"] in groupby_stage_ids else "reduceByKey"
        print(
            f"  Stage {s['stageId']} [{label:<11}] | "
            f"Shuffle Read: {s.get('shuffleReadBytes', 0):>10,} B | "
            f"Shuffle Write: {s.get('shuffleWriteBytes', 0):>10,} B"
        )

    pair_rdd.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
