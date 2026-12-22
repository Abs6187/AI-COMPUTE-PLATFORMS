from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType


spark = (
    SparkSession
    .builder
    .appName("Ex2 Explicit Schemas")
    .getOrCreate()
    )

# order_id,order_date,customer_id,category,tags,quantity,unit_price,discount_pct,total_amount,payment_method,city

orders_schema = StructType([
    StructField("order_id", StringType(), False),
    StructField("order_date", StringType()),
    StructField("customer_id", StringType()),
    StructField("category", StringType()),
    StructField("tags", StringType()),
    StructField("quantity", IntegerType()),
    StructField("unit_price", DoubleType()),
    StructField("discount_pct", DoubleType()),
    StructField("total_amount", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("city", StringType()),
    StructField("_corrupt_record", StringType()),
])

df = (
    spark.read
    .option("columnNameOfCurrputRecord", "_courrpt_record")
    .option("mode", "PERMISSIVE")   # DROPMALFORMED, FAILFAST
    .schema(orders_schema)
    .csv("data/orders_corrupt.csv")
    .cache()
)

valid_count = df.filter(F.col("_corrupt_record").isNull()).count()
invalid_records_df = (
    df.filter(F.col("_corrupt_record").isNotNull())
    .select("order_id", "_corrupt_record")
)
print("-" * 50)
print(df.dtypes)

print(f"Valid record count = {valid_count}")
print("-" * 50)
invalid_records_df.show(truncate=False)

df.unpersist()
spark.stop()