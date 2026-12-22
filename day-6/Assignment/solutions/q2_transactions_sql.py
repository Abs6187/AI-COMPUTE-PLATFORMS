from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("Day6_Q2_Transactions_SQL")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    jdbc_url = "jdbc:mysql://mysql8server:3306/cdac_ai"
    connection_props = {
        "user": "root",
        "password": "Welcome#123",
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    df = spark.read.jdbc(
        url=jdbc_url,
        table="transactions",
        column="id",
        lowerBound=1,
        upperBound=10000,
        numPartitions=3,
        properties=connection_props,
    )
    df.createOrReplaceTempView("transactions")

    # Query 1: SUCCESS transactions in Bengaluru with amount > 25000
    q1_df = spark.sql("""
        SELECT id, txn_id, account_id, txn_type, merchant_category, payment_channel, amount, city, txn_date
        FROM transactions
        WHERE status = 'SUCCESS'
          AND city = 'Bengaluru'
          AND amount > 25000
        ORDER BY amount DESC
    """)
    print("=== Query 1: SUCCESS in Bengaluru with amount > 25000 ===")
    print(f"Matching rows: {q1_df.count()}")
    q1_df.show(10, truncate=False)

    # Query 2: merchant_category summary for SUCCESS transactions
    q2_df = spark.sql("""
        SELECT
            merchant_category,
            COUNT(*) AS txn_count,
            ROUND(SUM(amount), 2) AS total_volume
        FROM transactions
        WHERE status = 'SUCCESS'
        GROUP BY merchant_category
        ORDER BY total_volume DESC
    """)
    print("=== Query 2: Category-wise Volume (SUCCESS) ===")
    q2_df.show(truncate=False)

    print("=== Query 2 Physical Plan (.explain()) ===")
    q2_df.explain()

    spark.stop()


if __name__ == "__main__":
    main()
