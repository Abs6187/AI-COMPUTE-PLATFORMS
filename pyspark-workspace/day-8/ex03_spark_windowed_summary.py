"""
Spark structuered streaming with event-time watermark & windowing
"""
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, IntegerType, StringType, DoubleType

spark = (
    SparkSession
    .builder
    .appName("Ex3 - Spark Streaming Watermark/Windowing")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

order_schema = (
    StructType()
    .add("order_id", IntegerType())
    .add("city", StringType())
    .add("category", StringType())
    .add("amount", DoubleType())
    .add("event_time", StringType())
)

raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka-1:29092")
    .option("subscribe", "orders-stream")
    .option("startingOffsets", "earliest")
    .load()
)


orders_df = (
    raw_df.select(F.from_json(F.col("value").cast("string"), order_schema).alias("record"))
    .select("record.*")
    .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
)
# orders_df will contain the following columns:
# order_id, city, category, amount, event_time, event_ts

windowed_df = (
    orders_df.withWatermark("event_ts", "1 minute")
    .groupBy(F.window("event_ts", "30 seconds"), F.col("city"))
    .agg(
        F.count("*").alias("order_count"),
        F.sum("amount").alias("total_revenue")
    )
)

query = (
    windowed_df
    .writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()
spark.stop()