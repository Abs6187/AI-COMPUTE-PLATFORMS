"""Example 4: Spark Structured Streaming reading JSON events from Kafka."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructType

spark = SparkSession.builder.appName("Day07-KafkaConsoleStream").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

order_schema = (
    StructType()
    .add("order_id", IntegerType())
    .add("customer_id", StringType())
    .add("order_date", StringType())
    .add("order_amount", DoubleType())
)

raw_df = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "kafka-1:29092,kafka-2:29092,kafka-3:29092")
    .option("subscribe", "new-order")
    .option("startingOffsets", "earliest")
    .load()
)

orders_df = raw_df.select(
    F.from_json(F.col("value").cast("string"), order_schema).alias("data")
).select("data.*")

query = (
    orders_df.writeStream.outputMode("append")
    .format("console")
    .option("truncate", "false")
    .start()
)

query.awaitTermination()
