from pyspark.sql import SparkSession


spark = (
    SparkSession.builder
    .appName("Ex3_closure_issues")
    .master("local[*]")
    .getOrCreate()
)

sc = spark.sparkContext
sc.setLogLevel("WARN")

nums = sc.parallelize(range(1, 100_001), 4)

driver_count = 0

def count_vals(num):
    global driver_count
    driver_count += 1
    # the above statement mutates executor's pickled value
    if num % 10000 == 0:
        # in a clustered environment, this print may not work
        print(f"{num = }")

nums.foreach(count_vals)
print(f"{driver_count = }")


driver_acc = sc.accumulator(0)
def accumulate_vals(num):
    driver_acc.add(1)

nums.foreach(accumulate_vals)
print(f"{driver_acc.value = }")

input("Press ENTER to exit")