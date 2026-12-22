from pyspark.sql import SparkSession, functions as F
from schemas import orders_schema

spark = (
    SparkSession
    .builder
    .appName("Ex4 Filter rows & columns")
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

new_df = (
    df.select("order_id", "category", "city", "total_amount")
    .filter(
        (df.category == "Electronics") & # (F.col("category") == "Electronics") 
        (df.total_amount > 100)
    )
)

print(f"There are {new_df.count()} Electronics orders having order amount more than $100")

new_df.show(100)

df.unpersist()
spark.stop()