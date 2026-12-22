from pyspark.sql import SparkSession

spark = (
    SparkSession
    .builder
    .appName("Ex1 - Inspect orders table")
    # .config("spark.jars.packages", "com.mysql:mysql-connector-j:8.4.0")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
print("*" * 50)

subquery = """
(select order_id, order_date, category, total_amount from 
orders where city='Bengaluru') as BLR_ORDERS
"""

blr_orders_df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:mysql://192.168.2.247:3306/cdac_ai")
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .option("user", "root")
    .option("password", "Welcome#123")
    .option("dbtable", subquery)
    .load()
)

print(f"Bengluru order count: {blr_orders_df.count()}")
blr_orders_df.show(10)

(
    blr_orders_df.write.format("jdbc")
    .option("url", "jdbc:mysql://192.168.2.247:3306/cdac_ai")
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .option("user", "root")
    .option("password", "Welcome#123")
    .option("dbtable", "blr_orders")
    .mode("overwrite")
    .save()
)

print("Table blr_orders saved to mysql server")


spark.stop()