from pyspark.sql import SparkSession

# reference to a SparkSession (new or existing)
spark = (
    SparkSession.builder
    .appName("Ex01_PySpark_Setup_Test")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("INFO")

print("Spark version:", spark.version)
print("Spark Web UI :", sc.uiWebUrl)

# RDD test
logs = [
    "INFO App started",
    "ERROR erorr-404 Route missing",
    "INFO module-x called and finished successfully",
    "WARN error-201 authorization missing",
    "ERROR error-500 internal server error"
]

rdd = sc.parallelize(logs, numSlices=4)
print("Partitions: ", rdd.getNumPartitions())
print("Error count: ", 
      rdd.filter(lambda line: "ERROR" in line)
      .count()
      )

df = spark.createDataFrame([
    (1, "Spark"),
    (2, "Java"),
    (3, "Hadoop"),
    (4, "PySpark")
], ["Id", "Framework"])

df.show()