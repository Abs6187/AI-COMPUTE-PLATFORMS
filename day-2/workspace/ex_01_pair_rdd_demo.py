#pair rdd demo example 1   # take# how to create pair rdd
# how to do operations on pair rdd

from pyspark import StorageLevel
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("ex1_Pair_RDD_Demo").master("local[*]").getOrCreate()
sc = spark.sparkContext
sc.setLogLevel("WARN")

# Shared Variable 1: Broadcast Variable (read-only lookup table cached once per worker node)
rate = sc.broadcast({"USD": 1.0, "INR": 0.124})
print("Rates:", rate.value)

# Shared Variable 2: Accumulator (workers can only add(); driver reads .value after an action)
invalid_acc = sc.accumulator(0)

# Pair RDD: collection of (key, value) tuples split across 2 partitions
raw_rdd = sc.parallelize([("USD", 123), ("INR", 129), ("ASD", 50), ("XYZ", 944), ("USD", 304)], 2)


# Closure: convert_to_usd captures `rate` from the driver scope.
# Spark serializes this function + its closure and ships them to each executor.
def convert_to_usd(record):
    currency, amount = record
    if currency in rate.value:
        return (currency, round(amount * rate.value[currency], 2))
    return (currency, None)


# Function Passing & Lazy Transformation: `convert_to_usd` is passed to map() (higher-order fn);
# no computation runs until an action like collect() triggers execution.
# Persist in memory, spilling to disk if needed, so subsequent actions reuse cached partitions.
converted_rdd = raw_rdd.map(convert_to_usd).persist(StorageLevel.MEMORY_AND_DISK)
print("Converted:", converted_rdd.collect())  # Action 1: computes & caches partitions
print("Total records:", converted_rdd.count())  # Action 2: reads from cache without recomputing

# Accumulator updated in an action (foreach) instead of inside map() to avoid double-counting
converted_rdd.foreach(lambda record: invalid_acc.add(1) if record[1] is None else None)
print("Invalid count:", invalid_acc.value)

# Pair RDD aggregation (reduceByKey) + Spark SQL DataFrame conversion & Catalyst query plan
totals = converted_rdd.filter(lambda x: x[1] is not None).reduceByKey(lambda a, b: a + b)
df = totals.toDF(["Currency", "Total_USD"])
df_filtered = df.filter(df.Total_USD > 0)
df_filtered.explain("formatted")
df_filtered.show()

converted_rdd.unpersist()
spark.stop()
