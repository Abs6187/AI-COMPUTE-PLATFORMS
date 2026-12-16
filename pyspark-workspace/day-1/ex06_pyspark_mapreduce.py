"""
Example 5

Produce the same result as executing ex03_mapper.py and ex03_reducer.py

cat data.txt | python ex03_mapper.py | sort | python ex03_reducer.py

But, pyspark has two differences / benefits

1. Spark can process distributed data (logs)
2. RDD is resilient for failure and can handle big volumes of data
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("ex06_pyspark_mapreduce")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

lines = sc.parallelize(
    open("data.txt", encoding="utf-8").readlines(),
    numSlices=2
)
# flatmap() -> all lines in the RDD will become a list of words
# ["spark", "is", "fast", "spark", "uses", "memory", ..]
# map() --> can transform a str into a tuple
# [("spark", 1), ("is", 1), ("fast", 1), ("spark", 1), ("uses", 1), ("memory", 1), ..]

word_counts = (
    lines.flatMap(lambda line: line.strip().lower().split())
    .map(lambda word: (word, 1))
    .reduceByKey(lambda a, b: a+b)
)

word_count_list = word_counts.collect()
for word, freq in sorted(word_count_list, key=lambda t: t[1], reverse=True):
    print(f"{word}\t --> {freq}")


df = word_counts.toDF(["Word", "Frequency"])
df.sort("Frequency").show()