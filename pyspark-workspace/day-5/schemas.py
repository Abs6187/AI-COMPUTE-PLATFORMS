from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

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
