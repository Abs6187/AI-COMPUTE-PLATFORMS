"""
Ex03 - Spark Structured Streaming with Event-Time Watermark & Windowing
=======================================================================

THEORY OVERVIEW:
1. Event-Time vs. Processing-Time:
   - Processing-Time is when Spark receives/processes a record.
   - Event-Time is when the event actually occurred (embedded in the payload
     or Kafka message timestamp). Event-time windowing gives accurate results
     even when network delays cause out-of-order or late arrivals.

2. Watermarking (`withWatermark(col, delayThreshold)`):
   - Stateful aggregations (like windowed sums/counts) keep intermediate state
     in executor memory. Without a bound, state grows forever (OOM risk).
   - A watermark tells Spark how late data is allowed to arrive (e.g., "1 minute"):
       watermark = max_event_time_seen - 1 minute
   - Records older than the watermark are dropped, and finalized window state
     older than the watermark is cleaned up from memory.

3. Windowing (`F.window(timeCol, windowDuration[, slideDuration])`):
   - Tumbling window (no overlap): `F.window(F.col("event_time"), "30 seconds")`
   - Sliding window (overlapping) : `F.window(F.col("event_time"), "1 minute", "30 seconds")`

4. Output Modes with Watermarks:
   - `update` : Emits only windows whose counts/totals changed in the current micro-batch.
   - `append` : Emits a window ONLY once the watermark passes `window.end` (finalized).
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder
        .appName("Ex3 - Spark Windowed Summary")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    order_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("city", StringType(), True),
        StructField("category", StringType(), True),
        StructField("amount", DoubleType(), True),
        StructField("event_time", StringType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka-1:29092")
        .option("subscribe", "new-orders")
        .option("startingOffsets", "earliest")
        .load()
    )

    orders_df = (
        raw_df
        .select(
            F.from_json(F.col("value").cast("string"), order_schema).alias("order"),
            F.col("timestamp").alias("kafka_ts"),
        )
        .select("order.*", "kafka_ts")
        .filter(F.col("order_id").isNotNull())
        # Prefer payload event_time if present; otherwise fall back to Kafka broker timestamp
        .withColumn(
            "event_ts",
            F.coalesce(
                F.to_timestamp(F.col("event_time"), "yyyy-MM-dd HH:mm:ss"),
                F.col("kafka_ts"),
            ),
        )
    )

    windowed_summary_df = (
        orders_df
        .withWatermark("event_ts", "1 minute")
        .groupBy(
            F.window(F.col("event_ts"), "30 seconds"),
            F.col("city"),
            F.col("category"),
        )
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("amount"), 2).alias("total_amount"),
            F.round(F.avg("amount"), 2).alias("avg_amount"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("city"),
            F.col("category"),
            F.col("order_count"),
            F.col("total_amount"),
            F.col("avg_amount"),
        )
    )

    query = (
        windowed_summary_df.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
