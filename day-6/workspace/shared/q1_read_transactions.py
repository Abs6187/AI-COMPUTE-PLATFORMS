from pyspark.sql import SparkSession


def main():
    spark = (
        SparkSession.builder
        .appName("Day6_Q1_Read_Transactions")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    jdbc_url = "jdbc:mysql://mysql8server:3306/cdac_ai"
    connection_props = {
        "user": "root",
        "password": "Welcome#123",
        "driver": "com.mysql.cj.jdbc.Driver",
    }

    df = (
        spark.read.jdbc(
            url=jdbc_url,
            table="transactions",
            column="id",
            lowerBound=1,
            upperBound=10000,
            numPartitions=3,
            properties=connection_props,
        )
    )

    print("=== Schema of cdac_ai.transactions ===")
    df.printSchema()

    print(f"=== Total Row Count: {df.count()} ===")

    print("=== First 5 Rows ===")
    df.orderBy("id").show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
