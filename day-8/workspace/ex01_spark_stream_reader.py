from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder
        .appName("Ex1 - Kafka Stream Reader")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    order_schema = StructType([
        StructField("order_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("order_amount", DoubleType(), True),
        StructField("order_date", StringType(), True),
    ])

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka-1:29092")
        .option("subscribe", "new-orders")
        .option("startingOffsets", "earliest")
        .load()
    )

    orders_df = (
        kafka_df
        .select(
            F.from_json(F.col("value").cast("string"), order_schema).alias("order"),
            F.col("partition"),
            F.col("offset"),
        )
        .select("order.*", "partition", "offset")
        .filter(F.col("order_id").isNotNull())
    )

    query = (
        orders_df.writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", "false")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
