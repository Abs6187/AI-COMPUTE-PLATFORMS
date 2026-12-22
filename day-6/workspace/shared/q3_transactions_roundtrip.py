from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("Day6_Q3_Transactions_Roundtrip")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    jdbc_url = "jdbc:mysql://mysql8server:3306/cdac_ai"
    connection_props = {
        "user": "root",
        "password": "Welcome#123",
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    # Push down filter to MySQL using a JDBC subquery in dbtable
    subquery = "(SELECT * FROM transactions WHERE status = 'FLAGGED' OR payment_channel = 'UPI') AS filtered_txns"

    filtered_df = (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("dbtable", subquery)
        .option("user", "root")
        .option("password", "Welcome#123")
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .load()
    )

    print(f"=== Filtered rows pushed down from MySQL: {filtered_df.count()} ===")
    filtered_df.createOrReplaceTempView("filtered_transactions")

    summary_df = spark.sql("""
        SELECT
            payment_channel,
            status,
            COUNT(*) AS txn_count,
            ROUND(SUM(amount), 2) AS total_volume
        FROM filtered_transactions
        GROUP BY payment_channel, status
        ORDER BY payment_channel ASC, status ASC
    """)

    print("=== Payment Channel & Status Summary ===")
    summary_df.show(truncate=False)

    # Write summary back to MySQL table upi_channel_summary
    summary_df.write.jdbc(
        url=jdbc_url,
        table="upi_channel_summary",
        mode="overwrite",
        properties=connection_props,
    )
    print("Successfully wrote summary to cdac_ai.upi_channel_summary (mode=overwrite).")

    spark.stop()


if __name__ == "__main__":
    main()
