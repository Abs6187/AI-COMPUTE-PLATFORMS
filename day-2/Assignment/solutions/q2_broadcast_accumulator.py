"""Day 02 Assignment - Question 2: Broadcast Join & Accumulator Validation.

Creates a 100,000-record transaction RDD (transaction_id, product_id, qty),
broadcasts a small product_id -> unit_price dictionary to avoid a shuffle join,
and uses an Accumulator to count malformed or unknown product_id records.
"""

from pyspark import StorageLevel
from pyspark.sql import SparkSession


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("Day02_Q2_Broadcast_Accumulator")
        .master("local[2]")
        .config("spark.python.worker.reuse", "true")
        .getOrCreate()
    )
    sc = spark.sparkContext
    sc.setLogLevel("WARN")

    # Small lookup dictionary: product_id -> unit_price
    unit_prices = {
        "P101": 499.99,
        "P102": 29.50,
        "P103": 149.00,
        "P104": 89.25,
        "P105": 19.99,
    }
    price_bc = sc.broadcast(unit_prices)
    invalid_acc = sc.accumulator(0)

    valid_products = list(unit_prices.keys())
    num_txns = 20_000

    def make_txn(i: int):
        # Inject unknown product IDs every 50th record and malformed qty every 250th
        if i % 250 == 0:
            return (f"TXN-{i:06d}", "P101", -2)  # malformed negative qty
        if i % 50 == 0:
            return (f"TXN-{i:06d}", "P999", 2)   # unknown product_id
        pid = valid_products[i % len(valid_products)]
        qty = (i % 5) + 1
        return (f"TXN-{i:06d}", pid, qty)

    txn_rdd = sc.parallelize(range(num_txns), numSlices=2).map(make_txn)

    # Pure broadcast lookup transformation (no accumulator side effect inside map)
    def compute_revenue(record):
        txn_id, pid, qty = record
        prices = price_bc.value
        if pid in prices and isinstance(qty, (int, float)) and qty > 0:
            return (txn_id, pid, qty, round(qty * prices[pid], 2))
        return (txn_id, pid, qty, None)

    enriched_rdd = txn_rdd.map(compute_revenue).persist(StorageLevel.MEMORY_AND_DISK)

    # Count malformed/unknown records in an explicit action so each record is counted once
    enriched_rdd.foreach(lambda rec: invalid_acc.add(1) if rec[3] is None else None)

    valid_rdd = enriched_rdd.filter(lambda rec: rec[3] is not None)
    total_revenue = valid_rdd.map(lambda rec: rec[3]).sum()
    valid_count = valid_rdd.count()

    sample_rows = sorted(
        enriched_rdd.filter(lambda rec: rec[0] < "TXN-000006").collect()
    )

    print(f"Total transactions processed : {num_txns:,}")
    print(f"Valid transactions           : {valid_count:,}")
    print(f"Invalid/unknown records (Acc): {invalid_acc.value:,}")
    print(f"Total revenue (USD)          : ${total_revenue:,.2f}")
    print("\nSample enriched transactions:")
    for row in sample_rows:
        print(" ", row)

    enriched_rdd.unpersist()
    price_bc.unpersist()
    spark.stop()


if __name__ == "__main__":
    main()
