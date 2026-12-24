import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder
        .appName("Day8_Stream_Window_Analytics")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka-1:29092")
    mysql_password = os.getenv("MYSQL_ROOT_PASSWORD", "Welcome#123")
    jdbc_url = "jdbc:mysql://mysql-db:3306/retail_db"
    jdbc_props = {
        "user": "root",
        "password": mysql_password,
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    order_schema = StructType([
        StructField("order_id", IntegerType(), True),
        StructField("customer_id", IntegerType(), True),
        StructField("product_id", IntegerType(), True),
        StructField("city", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("event_time", StringType(), True),
    ])

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("subscribe", "raw-orders")
        .option("startingOffsets", "earliest")
        .load()
    )

    orders_df = (
        raw_df
        .select(F.from_json(F.col("value").cast("string"), order_schema).alias("data"))
        .select("data.*")
        .filter(F.col("order_id").isNotNull())
        .withColumn("event_ts", F.to_timestamp("event_time", "yyyy-MM-dd HH:mm:ss"))
    )

    products_df = (
        spark.read
        .csv("/tmp/spark-work/data/products.csv", header=True, inferSchema=True)
        .select("product_id", "category", "unit_price")
    )

    customers_df = (
        spark.read
        .jdbc(url=jdbc_url, table="customers", properties=jdbc_props)
        .select("customer_id", "discount_pct")
    )

    enriched_df = (
        orders_df
        .join(F.broadcast(products_df), on="product_id", how="inner")
        .join(F.broadcast(customers_df), on="customer_id", how="inner")
        .withColumn(
            "net_amount",
            F.round(F.col("quantity") * F.col("unit_price") * (1.0 - F.col("discount_pct") / 100.0), 2),
        )
    )

    window_df = (
        enriched_df
        .withWatermark("event_ts", "1 minute")
        .groupBy(
            F.window(F.col("event_ts"), "30 seconds"),
            F.col("city"),
            F.col("category"),
        )
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("net_amount"), 2).alias("total_net_revenue"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            F.col("city"),
            F.col("category"),
            F.col("order_count"),
            F.col("total_net_revenue"),
        )
    )

    def write_window_to_mysql(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        print(f"=== Window Analytics Batch {batch_id} ===")
        batch_df.show(truncate=False)
        batch_df.write.jdbc(
            url=jdbc_url,
            table="city_window_revenue",
            mode="append",
            properties=jdbc_props,
        )

    query = (
        window_df.writeStream
        .outputMode("update")
        .foreachBatch(write_window_to_mysql)
        .option("checkpointLocation", "/tmp/spark-work/shared/checkpoints/window_analytics")
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
