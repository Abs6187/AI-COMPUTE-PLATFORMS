# Day 06 Assignment Report — Spark JDBC, Spark SQL & Automated Workflows

## Environment & Hardware Adjustments
- **Workspace Location:** `day-6/workspace/` (moved from `pyspark-workspace/day-6/` to match the repository's `day-N/workspace/` convention).
- **Docker Compose (`day-6/workspace/docker-compose.yaml`):**
  - Removed macOS-specific `"${PWD}/data:${PWD}/data:ro"` and `"${PWD}/shared:${PWD}/shared"` bind mounts that fail on Windows Docker Desktop with `too many colons`.
  - Tuned Spark worker resources to `SPARK_WORKER_CORES=1` and `SPARK_WORKER_MEMORY=512m` for low-end Windows + WSL2 hardware (4 GB WSL2 RAM cap), running `mysql8server`, `spark-master`, and `spark-worker-1`.
- **Database Setup:** Loaded `day-6/Assignment/transactions.sql` into `cdac_ai.transactions` inside `mysql8server` (`10000` rows verified).

---

## Question 1 — Parallel JDBC Read (`q1_read_transactions.py`)
- **Script:** [q1_read_transactions.py](q1_read_transactions.py)
- **Configuration:** `jdbc:mysql://mysql8server:3306/cdac_ai`, `column="id"`, `lowerBound=1`, `upperBound=10000`, `numPartitions=3`, driver `com.mysql.cj.jdbc.Driver`.
- **Verified Output:**
  - **Total Row Count:** `10000`
  - **Schema:**
    ```text
    root
     |-- id: integer (nullable = true)
     |-- txn_id: string (nullable = true)
     |-- txn_date: date (nullable = true)
     |-- account_id: string (nullable = true)
     |-- txn_type: string (nullable = true)
     |-- merchant_category: string (nullable = true)
     |-- amount: decimal(12,2) (nullable = true)
     |-- currency: string (nullable = true)
     |-- payment_channel: string (nullable = true)
     |-- city: string (nullable = true)
     |-- status: string (nullable = true)
    ```
  - **First 5 Rows (ordered by `id`):**
    ```text
    +---+---------+----------+----------+--------+-----------------+--------+--------+---------------+---------+-------+
    |id |txn_id   |txn_date  |account_id|txn_type|merchant_category|amount  |currency|payment_channel|city     |status |
    +---+---------+----------+----------+--------+-----------------+--------+--------+---------------+---------+-------+
    |1  |TXN-00001|2025-11-24|ACC-1058  |DEBIT   |Investments      |20663.45|INR     |Card           |Pune     |SUCCESS|
    |2  |TXN-00002|2025-12-13|ACC-1380  |REFUND  |Retail           |44307.41|INR     |UPI            |Bengaluru|SUCCESS|
    |3  |TXN-00003|2025-04-30|ACC-1259  |REFUND  |Retail           |42115.32|EUR     |IMPS           |Delhi    |SUCCESS|
    |4  |TXN-00004|2025-08-18|ACC-1302  |TRANSFER|Grocery          |65204.06|INR     |NEFT           |Mumbai   |SUCCESS|
    |5  |TXN-00005|2025-03-21|ACC-1111  |TRANSFER|Retail           |7001.30 |INR     |NetBanking     |Mumbai   |FLAGGED|
    +---+---------+----------+----------+--------+-----------------+--------+--------+---------------+---------+-------+
    ```

---

## Question 2 — Spark SQL Analytics & Physical Plan (`q2_transactions_sql.py`)
- **Script:** [q2_transactions_sql.py](q2_transactions_sql.py)
- **Query 1 (`status = 'SUCCESS'`, `city = 'Bengaluru'`, `amount > 25000`):**
  - **Matching rows:** `772`
  - **Top 5 rows by `amount DESC`:** `TXN-06642` (`74965.71`), `TXN-07756` (`74901.81`), `TXN-09262` (`74874.82`), `TXN-00227` (`74861.39`), `TXN-08856` (`74741.14`).
- **Query 2 (Category-wise `SUCCESS` Volume):**
  ```text
  +-----------------+---------+------------+
  |merchant_category|txn_count|total_volume|
  +-----------------+---------+------------+
  |Utilities        |1019     |38184627.72 |
  |Retail           |1015     |38099367.97 |
  |Healthcare       |988      |37941173.26 |
  |Investments      |985      |37217313.28 |
  |Grocery          |982      |36730589.38 |
  |Dining           |970      |36360487.61 |
  |Travel           |981      |35894266.12 |
  +-----------------+---------+------------+
  ```
- **Physical Plan Analysis (`.explain()`):**
  ```text
  == Physical Plan ==
  AdaptiveSparkPlan isFinalPlan=false
  +- Sort [total_volume#53 DESC NULLS LAST], true, 0
     +- Exchange rangepartitioning(total_volume#53 DESC NULLS LAST, 200), ENSURE_REQUIREMENTS, [plan_id=125]
        +- HashAggregate(keys=[merchant_category#5], functions=[count(1), sum(amount#6)])
           +- Exchange hashpartitioning(merchant_category#5, 200), ENSURE_REQUIREMENTS, [plan_id=122]
              +- HashAggregate(keys=[merchant_category#5], functions=[partial_count(1), partial_sum(amount#6)])
                 +- Scan JDBCRelation(transactions) [numPartitions=3] [merchant_category#5,amount#6] PushedFilters: [*IsNotNull(status), *EqualTo(status,SUCCESS)], ReadSchema: struct<merchant_category:string,amount:decimal(12,2)>
  ```
  - **`PushedFilters`:** `[*IsNotNull(status), *EqualTo(status,SUCCESS)]` — Spark Catalyst pushes the `status = 'SUCCESS'` filter directly into the MySQL JDBC `WHERE` clause so only matching rows cross the network.
  - **`Exchange`:** Two shuffle boundaries appear:
    1. `Exchange hashpartitioning(merchant_category#5, 200)` between partial `HashAggregate` and final `HashAggregate` to co-locate identical `merchant_category` keys.
    2. `Exchange rangepartitioning(total_volume#53 DESC NULLS LAST, 200)` before the global `Sort`.

---

## Question 3 — JDBC Subquery Pushdown & MySQL Round-Trip (`q3_transactions_roundtrip.py`)
- **Script:** [q3_transactions_roundtrip.py](q3_transactions_roundtrip.py)
- **Subquery Pushdown:** Used `(SELECT * FROM transactions WHERE status = 'FLAGGED' OR payment_channel = 'UPI') AS filtered_txns` in `dbtable`, returning `2784` rows directly from MySQL.
- **Aggregated Summary Written to `cdac_ai.upi_channel_summary` (`mode="overwrite"`):**
  ```text
  +---------------+-------+---------+------------+
  |payment_channel|status |txn_count|total_volume|
  +---------------+-------+---------+------------+
  |Card           |FLAGGED|196      |7705628.21  |
  |IMPS           |FLAGGED|203      |7792717.72  |
  |NEFT           |FLAGGED|214      |8203252.29  |
  |NetBanking     |FLAGGED|201      |7226262.48  |
  |UPI            |FAILED |194      |7144140.37  |
  |UPI            |FLAGGED|198      |7572040.20  |
  |UPI            |PENDING|198      |7544864.70  |
  |UPI            |SUCCESS|1380     |51962897.09 |
  +---------------+-------+---------+------------+
  ```

---

## Question 4 — Automated Bash & Python Workflows
- **Bash Workflow:** [run_transactions_job.sh](run_transactions_job.sh) (`set -euo pipefail`) copies `q3_transactions_roundtrip.py` into `spark-master`, submits it via `spark-submit`, and queries `SELECT * FROM cdac_ai.upi_channel_summary;` inside `mysql8server` (verified all 8 rows in MySQL).
- **Python Workflow:** [run_transactions_job.py](run_transactions_job.py) executes the `docker cp` and `spark-submit` steps via `subprocess.run(..., check=True)` and prints `Transactions workflow complete!`.
