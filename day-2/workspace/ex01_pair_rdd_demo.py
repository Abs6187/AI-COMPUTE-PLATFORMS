"""
Example 01

Pair RDD demo
"""

from pyspark.sql import SparkSession
from pyspark import StorageLevel

spark = (
    SparkSession.builder
    .appName("Ex1_Pair_RDD_Demo")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

rates = sc.broadcast({
    "USD": 1.0,
    "INR": 0.011,
    "EUR": 1.07
})

invalid_acc = sc.accumulator(0)

raw = sc.parallelize([
    ("USD", 123),
    ("INR", 129),
    ("ASD", 203),
    ("INR", 309),
    ("EUR", 444),
    ("USD", 304),
    ("XYZ", 944),
    ("INR", 3333)
], 2)

invalid_counter = 0

def to_usd(kv):
    global invalid_counter
    curr, amt = kv
    if curr not in rates.value:
        invalid_acc.add(1)
        invalid_counter += 1
        return ("INVALID", 0.0)
    return (curr, amt * rates.value[curr])


# here is where function passing takes place
usd_pairs = raw.map(to_usd).persist(StorageLevel.MEMORY_AND_DISK)

# print mapped data
usd_pairs.toDF(["currency", "usd"]).show()

totals = usd_pairs.reduceByKey(lambda a,b: a+b)

print("Total USD:", totals.collect())
print("Invalid currencies:", invalid_acc.value)
print(f"{invalid_counter = }")

df = totals.toDF(["currency", "total_usd"])
df.filter(df.total_usd>0).show()

usd_pairs.unpersist()
spark.stop()
