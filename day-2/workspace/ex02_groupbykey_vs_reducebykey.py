# Ex2: Pair RDD Aggregation — groupByKey() vs reduceByKey()
# Objective: Understand why reduceByKey() is preferred over groupByKey() for aggregations
# due to map-side combining and reduced network shuffle.

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Ex02_GroupByKey_vs_ReduceByKey")
    .master("local[*]")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("WARN")

# Pair RDD: (currency, amount) tuples distributed across 3 partitions
data = [
    ("USD", 100), ("INR", 200), ("USD", 300),
    ("EUR", 150), ("INR", 250), ("USD", 50),
    ("EUR", 100), ("INR", 50),
]
pair_rdd = sc.parallelize(data, numSlices=3)
print("Partitions:", pair_rdd.getNumPartitions())

# ------------------------------------------------------------------------------
# 1. groupByKey() — NO map-side combine (Shuffles ALL values across network)
# ------------------------------------------------------------------------------
# How it works:
#   - Every (key, value) pair from every partition is shuffled over the network.
#   - All values for a given key are collected into a single ResultIterable in memory.
#   - Only after the full shuffle can we aggregate (e.g., sum) the values.
# Drawback:
#   - High network I/O and memory pressure (can cause OutOfMemoryError on skewed keys).
grouped_rdd = pair_rdd.groupByKey()
print("groupByKey raw groups:", [(k, list(v)) for k, v in grouped_rdd.collect()])

totals_groupby = grouped_rdd.mapValues(sum)
print("Totals using groupByKey:", sorted(totals_groupby.collect()))

# ------------------------------------------------------------------------------
# 2. reduceByKey() — Map-side combine BEFORE shuffle (Recommended for aggregations)
# ------------------------------------------------------------------------------
# How it works:
#   - First combines values locally within each partition (like a Hadoop Combiner).
#   - Only one partial aggregate per key per partition is shuffled over the network.
#   - Final reduction merges the partial results per key on the destination partitions.
# Benefit:
#   - Much less network traffic, lower memory usage, and faster execution at scale.
# Note:
#   - The combine function must be associative and commutative (e.g., +, min, max).
totals_reduceby = pair_rdd.reduceByKey(lambda a, b: a + b)
print("Totals using reduceByKey:", sorted(totals_reduceby.collect()))

# ------------------------------------------------------------------------------
# Summary:
#   - Use reduceByKey() (or aggregateByKey/combineByKey) for sums, counts, min, max.
#   - Use groupByKey() only when you actually need all raw values grouped per key.
# ------------------------------------------------------------------------------

spark.stop()
