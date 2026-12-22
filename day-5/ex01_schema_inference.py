from pyspark.sql import SparkSession

spark = (
    SparkSession
    .builder
    .appName("Ex1 Schema Inference")
    .getOrCreate()
    )

# read the CSV file (all workers have direct access to this file)
df = spark.read.csv("data/orders_corrupt.csv", header=True, inferSchema=True)

df.printSchema()

spark.stop()