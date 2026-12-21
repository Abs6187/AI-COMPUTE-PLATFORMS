from pyspark.sql import SparkSession, functions as F
from schemas import orders_schema

spark = (
    SparkSession
    .builder
    .appName("Ex3 Summary")
    .getOrCreate()
    )

df = (
    spark.read
    .option("columnNameOfCurrputRecord", "_courrpt_record")
    .option("mode", "PERMISSIVE")   # DROPMALFORMED, FAILFAST
    .schema(orders_schema)
    .csv("data/orders.csv")
    .cache()
)

(
    df.select("quantity", "unit_price", "discount_pct", "total_amount")
    .summary()
    .show()
)

df.unpersist()
spark.stop()