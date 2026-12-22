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

orders_df.createOrReplaceTempView("orders")

sql = """
    select 
        payment_method, 
        count(*) as order_count, 
        sum(total_amount) as total_sales 
    from orders 
    group by payment_method 
    order by total_sales desc 
"""


high_value_df = spark.sql(sql)
high_value_df.show(10)

spark.stop()