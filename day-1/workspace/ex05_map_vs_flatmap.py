"""
Example 5

Comparing map and flatmap functions
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Ex5_map_vs_flatmap")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

lines = open("data.txt").readlines()        # lines here is a list
lines = sc.parallelize(lines, numSlices=2)  # lines here is a RDD

# map() -> 1 input line is converted to a list of words
# all lines are converted to a list of list of words
# [["spark", "is", "fast"], ["spark", "uses", "memory"], ..]

mapped = lines.map(lambda line: line.lower().strip().split())
print("map() output is", mapped.collect())

# flatmap() -> all lines in the RDD will become a list of words
# ["spark", "is", "fast", "spark", "uses", "memory", ..]

words = lines.flatMap(lambda line: line.lower().strip().split())
print("flatmap() output is", words.collect())

print("Unique words:", words.distinct().collect())
