from pyspark.sql import SparkSession

"""
Example 4

Lazy transformations vs eager actions
"""

spark = (SparkSession
    .builder
    .appName("Ex04_Lazy_vs_Eager")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

rdd = sc.parallelize(range(1, 11), numSlices=2) # [1,2,..10]

# lazy transformations: NO computation happens on these lines:
evens_rdd = rdd.filter(lambda x:x % 2 == 0)  # [2,4,..10]
sqaures_rdd = evens_rdd.map(lambda x: x*x)  #[4, 16, ... 100]

# view the recorded lineage before execution (computation)
print(sqaures_rdd.toDebugString().decode("utf-8"))

# Eager actions
# triggers spark to execute the DAG across 2 partitions
print("Squared evens:", sqaures_rdd.collect())
print("Sum of all squared numbers:", 
      sqaures_rdd.reduce(lambda a, b: a+b))

spark.stop()
