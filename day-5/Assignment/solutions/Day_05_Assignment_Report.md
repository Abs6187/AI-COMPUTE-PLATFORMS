# Day 05 Assignment Report: Simple Data Analysis with PySpark

**Module:** II — Data Engineering, Streaming & AI Serving with PySpark | **Course:** AI Compute Platforms, Applications & Trends

---

## Question 1: 4-Node Spark Cluster Verification

- **Compose File:** [docker-compose.yaml](../../docker-compose.yaml) (low-end tuned to `1` core / `512m` per worker so all 3 workers fit inside the `4 GB` WSL2 memory cap).
- **`docker compose ps`:**
  ```text
  NAME             IMAGE                      COMMAND                  SERVICE          CREATED         STATUS         PORTS
  spark-master     cdac-spark:4.3.0-python3   "/opt/entrypoint.sh …"   spark-master     5 hours ago     Up 5 hours     0.0.0.0:7077->7077/tcp, 0.0.0.0:8080->8080/tcp
  spark-worker-1   cdac-spark:4.3.0-python3   "/opt/entrypoint.sh …"   spark-worker-1   5 hours ago     Up 5 hours     0.0.0.0:8081->8081/tcp
  spark-worker-2   cdac-spark:4.3.0-python3   "/opt/entrypoint.sh …"   spark-worker-2   9 seconds ago   Up 8 seconds   0.0.0.0:8082->8082/tcp
  spark-worker-3   cdac-spark:4.3.0-python3   "/opt/entrypoint.sh …"   spark-worker-3   9 seconds ago   Up 8 seconds   0.0.0.0:8083->8083/tcp
  ```
- **Spark Master UI (`http://localhost:8080/json/`) — 3 `ALIVE` Workers:**
  ```text
  Alive Workers: 3
    worker-20261221100050-172.18.0.4-43317 | cores=1 | mem=512 | state=ALIVE
    worker-20261221100050-172.18.0.5-45851 | cores=1 | mem=512 | state=ALIVE
    worker-20261221045737-172.18.0.3-37355 | cores=1 | mem=512 | state=ALIVE
  ```

---

## Question 2: Schema Enforcement & Corrupt Record Check

- **Script:** [q2_corrupt_check.py](q2_corrupt_check.py)
- **Notes:** Uses explicit `StructType` schema in `PERMISSIVE` mode (`columnNameOfCorruptRecord="_corrupt_record"`) and `.cache()` (required in Spark 4.3 when querying `_corrupt_record` directly).
- **Observed Output:**
  ```text
  Valid row count: 605
  Corrupt row count: 1
  +--------+--------+------------------------------------------------------------------------------------------+
  |order_id|quantity|_corrupt_record                                                                           |
  +--------+--------+------------------------------------------------------------------------------------------+
  |ORD-9999|NULL    |ORD-9999,2025-03-15,CUST-01,Electronics,wireless|sale,TWO,199.99,10.0,359.98,UPI,Bengaluru|
  +--------+--------+------------------------------------------------------------------------------------------+
  ```

---

## Question 3: Filtering & Adding Columns

- **Script:** [q3_filter_and_columns.py](q3_filter_and_columns.py)
- **Filter:** `city == "Hyderabad"` and `total_amount > 100`; added `gross_amount = round(quantity * unit_price, 2)`.
- **Observed Output (First 10 Rows):**
  ```text
  +--------+---------+-----------+------------+------------+
  |order_id|city     |category   |gross_amount|total_amount|
  +--------+---------+-----------+------------+------------+
  |ORD-1002|Hyderabad|Electronics|139.36      |111.49      |
  |ORD-1005|Hyderabad|Books      |564.04      |479.43      |
  |ORD-1011|Hyderabad|Home       |143.43      |114.74      |
  |ORD-1014|Hyderabad|Home       |729.6       |729.6       |
  |ORD-1019|Hyderabad|Clothing   |950.04      |902.54      |
  |ORD-1035|Hyderabad|NULL       |1245.4      |1245.4      |
  |ORD-1036|Hyderabad|  books!   |203.68      |193.5       |
  |ORD-1040|Hyderabad|Clothing   |6224.07     |5290.46     |
  |ORD-1049|Hyderabad|Home       |149.72      |127.26      |
  |ORD-1068|Hyderabad|Books      |633.6       |538.56      |
  +--------+---------+-----------+------------+------------+
  only showing top 10 rows
  ```

---

## Question 4: GroupBy, Aggregation & Sorting

- **Script:** [q4_groupby_summary.py](q4_groupby_summary.py)
- **Observed City-Wise Summary (Sorted `total_revenue` DESC):**
  ```text
  +---------+-----------+-------------+
  |city     |order_count|total_revenue|
  +---------+-----------+-------------+
  |Mumbai   |131        |82000.83     |
  |Chennai  |129        |65204.63     |
  |Hyderabad|119        |57712.69     |
  |Delhi    |120        |55437.63     |
  |Bengaluru|106        |48768.75     |
  +---------+-----------+-------------+
  ```
