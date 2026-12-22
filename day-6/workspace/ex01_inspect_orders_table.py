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

# https://vinod.co:443/signup
# jdbc:mysql://mysql8server:3306/cdac_ai
orders_df = (
    spark.read.format("jdbc")
    .option("url", "jdbc:mysql://192.168.2.247:3306/cdac_ai")
    .option("driver", "com.mysql.cj.jdbc.Driver")
    .option("user", "root")
    .option("password", "Welcome#123")
    .option("dbtable", "orders")
    .load()
)

# inspection
orders_df.printSchema()
orders_df.show(5, truncate=False)

spark.stop()