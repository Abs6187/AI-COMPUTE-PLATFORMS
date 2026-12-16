"""Day 02 Assignment - Question 4: RDD to DataFrame Conversion.

Converts the Question 1 Pair RDD (category, amount) into a Spark DataFrame
with explicit column names ('category', 'amount'), runs groupBy('category').sum('amount'),
and calls .explain(True) to inspect the Catalyst physical plan.
"""

from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day02_Q4_RDD_to_DataFrame")
        .master("local[*]")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    num_records = 50_000
    categories = ["Electronics", "Clothing", "Groceries", "Books", "Home", "Sports"]

    pair_rdd = (
        sc.parallelize(range(num_records), numSlices=4)
        .map(lambda i: (categories[i % len(categories)], float((i % 100) + 1)))
    )

    # Convert Pair RDD to DataFrame with explicit column names
    df = pair_rdd.toDF(["category", "amount"])
    agg_df = df.groupBy("category").sum("amount")

    print("--- Catalyst Execution Plans (.explain(True)) ---")
    agg_df.explain(True)

    print("\n--- Aggregated DataFrame Output ---")
    agg_df.orderBy("category").show()

    spark.stop()


if __name__ == "__main__":
    main()
