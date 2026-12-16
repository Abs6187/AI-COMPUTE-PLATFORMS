# Day 02 Assignment Report: Advanced Spark Core, Cluster Deploy & DataFrames

**Module:** I — PySpark | **Course:** AI Compute Platforms, Applications & Trends

---

## Question 1: `reduceByKey` vs. `groupByKey` Benchmark

- **Script:** [q1_reduceby_vs_groupby.py](q1_reduceby_vs_groupby.py)
- **Dataset:** `50,000` `(category, amount)` pairs across `4` partitions (`Books`, `Clothing`, `Electronics`, `Groceries`, `Home`, `Sports`).
- **Observed Results (identical for both approaches):**
  - `Books`: `425,000.00`, `Clothing`: `425,034.00`, `Electronics`: `416,700.00`, `Groceries`: `416,667.00`, `Home`: `416,633.00`, `Sports`: `424,966.00`

### Runtime & Spark UI Shuffle Metrics Comparison

| Approach | Runtime (s) | Shuffle Write Bytes | Shuffle Read Bytes | Notes |
| :--- | :---: | :---: | :---: | :--- |
| `groupByKey().mapValues(sum)` | `9.263 s` | `10,832 B` | `10,832 B` | Shuffles all 50,000 `(key, value)` pairs over the network before summing |
| `reduceByKey(lambda a, b: a + b)` | `9.446 s` | `1,532 B` | `1,532 B` | Performs map-side combine per partition first (~7.1× less shuffle traffic) |

---

## Question 2: Broadcast Join & Accumulator Validation

- **Script:** [q2_broadcast_accumulator.py](q2_broadcast_accumulator.py)
- **Design:**
  - Broadcasted `unit_prices` dictionary (`P101`–`P105`) via `sc.broadcast()` to enrich `20,000` transactions without a shuffle join.
  - Counted malformed (negative quantity) and unknown (`P999`) records via `sc.accumulator(0)` inside a `foreach()` action after `MEMORY_AND_DISK` persistence.
- **Observed Console Output:**
  ```text
  Total transactions processed : 20,000
  Valid transactions           : 19,600
  Invalid/unknown records (Acc): 400
  Total revenue (USD)          : $5,651,764.00

  Sample enriched transactions:
    ('TXN-000000', 'P101', -2, None)
    ('TXN-000001', 'P102', 2, 59.0)
    ('TXN-000002', 'P103', 3, 447.0)
    ('TXN-000003', 'P104', 4, 357.0)
    ('TXN-000004', 'P105', 5, 99.95)
    ('TXN-000005', 'P101', 1, 499.99)
  ```

---

## Question 3: RDD Persistence & Cluster Submission

- **Files:** [main.py](q3_cluster_submit/main.py), [utils.py](q3_cluster_submit/utils.py), [sample_data.csv](q3_cluster_submit/sample_data.csv)
- **Persistence & Actions:** Loaded `sample_data.csv`, filtered `amount >= 100` using `parse_and_filter_line` from `utils.py`, persisted with `StorageLevel.MEMORY_AND_DISK`, ran `count()`, `take(3)`, and `reduceByKey().collect()`, then called `unpersist()`.
- **Exact `spark-submit` Command (PowerShell, inside `q3_cluster_submit/`):**
  ```powershell
  d:\ai-compute-labs\.venv\Scripts\spark-submit.cmd --master local[*] --py-files utils.py main.py
  ```
- **Observed Execution Output:**
  ```text
  Action 1 - count(): 7 high-value records (amount >= 100)
  Action 2 - take(3): [('Electronics', 250.0), ('Clothing', 120.0), ('Electronics', 499.99)]
  Action 3 - reduceByKey().collect(): [('Books', 110.0), ('Clothing', 120.0), ('Electronics', 749.99), ('Home', 386.0), ('Sports', 320.5)]
  Called unpersist() on filtered_rdd successfully.
  ```

---

## Question 4: RDD to DataFrame Conversion

- **Script:** [q4_rdd_to_dataframe.py](q4_rdd_to_dataframe.py)
- **Operation:** Converted the `50,000`-row Pair RDD to a DataFrame with `pair_rdd.toDF(["category", "amount"])`, ran `df.groupBy("category").sum("amount")`, and inspected `.explain(True)`.
- **Captured `.explain(True)` Output:**
  ```text
  == Parsed Logical Plan ==
  'Aggregate ['category], ['category, unresolvedalias('sum(amount#1))]
  +- LogicalRDD [category#0, amount#1], false

  == Analyzed Logical Plan ==
  category: string, sum(amount): double
  Aggregate [category#0], [category#0, sum(amount#1) AS sum(amount)#5]
  +- LogicalRDD [category#0, amount#1], false

  == Optimized Logical Plan ==
  Aggregate [category#0], [category#0, sum(amount#1) AS sum(amount)#5]
  +- LogicalRDD [category#0, amount#1], false

  == Physical Plan ==
  AdaptiveSparkPlan isFinalPlan=false
  +- HashAggregate(keys=[category#0], functions=[sum(amount#1)], output=[category#0, sum(amount)#5])
     +- Exchange hashpartitioning(category#0, 200), ENSURE_REQUIREMENTS, [plan_id=11]
        +- HashAggregate(keys=[category#0], functions=[partial_sum(amount#1)], output=[category#0, sum#7])
           +- Scan ExistingRDD[category#0,amount#1]
  ```
- **Aggregated Output:**
  ```text
  +-----------+-----------+
  |   category|sum(amount)|
  +-----------+-----------+
  |      Books|   425000.0|
  |   Clothing|   425034.0|
  |Electronics|   416700.0|
  |  Groceries|   416667.0|
  |       Home|   416633.0|
  |     Sports|   424966.0|
  +-----------+-----------+
  ```
