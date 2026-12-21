"""
Example 02

Compare groupBy and reduceBy for network efficiency
"""


from pyspark.sql import SparkSession
import time
from operator import add


spark = (
    SparkSession.builder
    .appName("Ex2_groupBy_vs_reduceBy_Demo")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

data = sc.parallelize([
    (f"cat_{i%10}", i) for i in range(1_500_000)
], 4)

t1 = time.time()
res_group = data.groupByKey().mapValues(sum).toDF()
print(f"Time taken by groupByKey is {time.time() - t1}s")

t2 = time.time()
res_reduce = data.reduceByKey(add).toDF()
print(f"Time taken by reduceByKey is {time.time() - t2}s")

res_group.show()
res_reduce.show()

input("Press ENTER to exit")