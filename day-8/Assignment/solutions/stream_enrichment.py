import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder
        .appName("Day8_Stream_Enrichment")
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
        .select("customer_id", "tier", "discount_pct")
    )

    enriched_df = (
        orders_df
        .join(F.broadcast(products_df), on="product_id", how="inner")
        .join(F.broadcast(customers_df), on="customer_id", how="inner")
        .withColumn("gross_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn(
            "net_amount",
            F.round(F.col("gross_amount") * (1.0 - F.col("discount_pct") / 100.0), 2),
        )
        .select(
            "order_id",
            "customer_id",
            "product_id",
            "city",
            "category",
            "quantity",
            "gross_amount",
            "net_amount",
            "tier",
            "event_ts",
        )
    )

    # Sink 1: Kafka priority-orders (net_amount > 1000 or tier == PLATINUM)
    priority_df = (
        enriched_df
        .filter((F.col("net_amount") > 1000) | (F.col("tier") == "PLATINUM"))
        .select(
            F.col("order_id").cast("string").alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
    )

    kafka_query = (
        priority_df.writeStream
        .format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap)
        .option("topic", "priority-orders")
        .option("checkpointLocation", "/tmp/spark-work/shared/checkpoints/priority_kafka")
        .outputMode("append")
        .start()
    )

    # Sink 2: MySQL retail_db.enriched_orders via foreachBatch
    def write_enriched_to_mysql(batch_df, batch_id):
        if batch_df.isEmpty():
            return
        batch_df.write.jdbc(
            url=jdbc_url,
            table="enriched_orders",
            mode="append",
            properties=jdbc_props,
        )
        print(f"[Enrichment Batch {batch_id}] Wrote {batch_df.count()} rows to retail_db.enriched_orders")

    mysql_query = (
        enriched_df.writeStream
        .foreachBatch(write_enriched_to_mysql)
        .option("checkpointLocation", "/tmp/spark-work/shared/checkpoints/enriched_mysql")
        .trigger(processingTime="10 seconds")
        .start()
    )

    # Sink 3: CSV export for high-value orders (net_amount > 1000)
    csv_query = (
        enriched_df
        .filter(F.col("net_amount") > 1000)
        .writeStream
        .format("csv")
        .option("header", "true")
        .option("path", "/tmp/spark-work/shared/output/high_value_csv")
        .option("checkpointLocation", "/tmp/spark-work/shared/checkpoints/high_value_csv")
        .outputMode("append")
        .trigger(processingTime="10 seconds")
        .start()
    )

    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
