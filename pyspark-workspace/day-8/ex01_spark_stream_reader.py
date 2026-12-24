from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, IntegerType, StringType, DateType, DoubleType

spark = (
    SparkSession
    .builder
    .appName("Ex1 - Kafka Stream Reader")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# {
# 	"order_id": 4,
# 	"customer_id": "SRJSNGH",
# 	"order_amount": 6472,
# 	"order_date": "2026-12-24 04:47:05"
# }

order_schema = (
    StructType()
    .add("order_id", IntegerType())
    .add("customer_id", StringType())
    .add("order_amount", DoubleType())
    .add("order_date", DateType())
)

raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka-1:29092")
    .option("subscribe", "new-order")
    .option("startingOffsets", "earliest")
    .load()
)

orders_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), order_schema).alias("data")
).select("data.*")


query = (
    orders_df
    .writeStream
    .outputMode("append")
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()
spark.stop()