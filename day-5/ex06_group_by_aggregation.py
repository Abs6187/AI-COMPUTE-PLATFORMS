from pyspark.sql import SparkSession, functions as F
from schemas import orders_schema

spark = (
    SparkSession
    .builder
    .appName("Ex6 Grouping and aggregation")
    .getOrCreate()
    )

spark.sparkContext.setLogLevel("WARN")

df = (
    spark.read
    .option("columnNameOfCurrputRecord", "_courrpt_record")
    .option("mode", "PERMISSIVE")   # DROPMALFORMED, FAILFAST
    .schema(orders_schema)
    .csv("data/orders.csv")
    .cache()
)

df = df.withColumn(
    "category",
    F.initcap(F.trim(F.regexp_replace(F.col("category"), "!", "")))
)

result_df = (
    df.groupBy("category")
        .agg(
            F.count("*").alias("order_count"),
            F.round(F.sum("total_amount"), 2).alias("order_total"),
            F.max("total_amount").alias("max_order_amount"),
            F.min("total_amount").alias("min_order_amount")
        )
        .filter(F.col("category").isNotNull())
        .orderBy(F.desc("order_total"))
)

result_df.show()

df.unpersist()
spark.stop()