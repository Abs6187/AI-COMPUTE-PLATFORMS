from pyspark.sql import SparkSession, functions as F
from schemas import orders_schema

spark = (
    SparkSession
    .builder
    .appName("Ex5 new columns")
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

result_df = (
    df
    .withColumn("discount_amount", df.unit_price * df.quantity * df.discount_pct / 100)
    .filter(df.discount_pct>0)
    .select("order_id", "order_date", "total_amount", "discount_amount")
)

result_df.show()

df.unpersist()
spark.stop()