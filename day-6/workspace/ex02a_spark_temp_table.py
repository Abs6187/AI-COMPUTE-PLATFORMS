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

customers = [
    ("CUST-01", "John Smith"),
    ("CUST-02", "Alice Johnson"),
    ("CUST-18", "Robert Brown"),
    ("CUST-09", "David Wilson"),
    ("CUST-20", "Emma Davis"),
    ("CUST-08", "Michael Miller"),
    ("CUST-07", "Sophia Taylor"),
    ("CUST-13", "James Anderson"),
    ("CUST-11", "Olivia Thomas"),
    ("CUST-19", "William Jackson"),
    ("CUST-04", "Isabella White"),
    ("CUST-06", "Benjamin Harris"),
    ("CUST-10", "Mia Martin"),
    ("CUST-15", "Daniel Thompson"),
    ("CUST-14", "Charlotte Garcia"),
    ("CUST-03", "Henry Martinez"),
    ("CUST-05", "Amelia Robinson"),
    ("CUST-17", "Lucas Clark"),
    ("CUST-12", "Evelyn Lewis"),
    ("CUST-16", "Alexander Lee")
]

customers_df = spark.createDataFrame(customers, ["customer_id", "customer_name"])
customers_df.createOrReplaceTempView("customers")

sql = """
    select customer_name, sum(total_amount) as order_total
    from orders o join customers c
    on o.customer_id=c.customer_id
    group by customer_name
    order by order_total desc
"""

customers_order_value = spark.sql(sql)
customers_order_value.show(10)

spark.stop()