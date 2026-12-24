from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder
        .appName("Day7_Q3_Sensor_Stream_Agg")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    sensor_schema = StructType([
        StructField("sensor_id", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("city", StringType(), True),
        StructField("event_time", StringType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka-1:29092,kafka-2:29092,kafka-3:29092")
        .option("subscribe", "sensor-events")
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), sensor_schema).alias("data"))
        .select("data.*")
        .filter(F.col("sensor_id").isNotNull())
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
        .filter(F.col("temperature") > 30.0)
    )

    agg_df = (
        parsed_df
        .withWatermark("event_ts", "1 minute")
        .groupBy(
            F.window(F.col("event_ts"), "30 seconds"),
            F.col("city"),
        )
        .agg(
            F.round(F.avg("temperature"), 2).alias("avg_temp"),
            F.count("*").alias("reading_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("city"),
            F.col("avg_temp"),
            F.col("reading_count"),
        )
    )

    query = (
        agg_df.writeStream
        .outputMode("update")
        .format("console")
        .option("truncate", "false")
        .trigger(processingTime="5 seconds")
        .start()
    )

    query.awaitTermination(timeout=45)
    query.stop()
    spark.stop()


if __name__ == "__main__":
    main()
