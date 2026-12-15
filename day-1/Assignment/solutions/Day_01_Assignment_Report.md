# Day 01 Assignment Report: Distributed Computing & Spark Core

**Module:** I — PySpark | **Course:** AI Compute Platforms, Applications & Trends

---

## Question 1: Hadoop Streaming Word Frequency in Python

- **Mapper:** [mapper.py](q1_hadoop_streaming/mapper.py) — reads `sys.stdin`, normalizes text to lowercase, strips punctuation using `re.findall(r"[a-z0-9]+", line.lower())`, and emits `<word>\t1`.
- **Reducer:** [reducer.py](q1_hadoop_streaming/reducer.py) — reads sorted `<word>\t<count>` lines from `sys.stdin`, aggregates consecutive identical keys, and prints `<word>\t<total>`.
- **Sample Input:** [input.txt](q1_hadoop_streaming/input.txt)

**Command Tested (PowerShell):**
```powershell
Get-Content input.txt | D:\ai-compute-labs\.venv\Scripts\python.exe mapper.py | Sort-Object | D:\ai-compute-labs\.venv\Scripts\python.exe reducer.py
```
**Sample Output:**
`and 3`, `spark 3`, `hadoop 2`, `mapreduce 2`, `streaming 2`, `use 2`, `apache 1`, `rdds 1`, `lineage 1`, `replication 1`, ...

---

## Question 2: Spark Installation & Cluster Execution Inspection

- **Script:** [q2_spark_partitions.py](q2_spark_partitions.py)
- **Input:** [q2_input_1000.txt](q2_input_1000.txt) (1,200 lines)
- **Key Steps:**
  1. Initialized `SparkSession` with `.master("local[*]")`.
  2. Loaded text file and called `.repartition(4)` so `getNumPartitions()` returns **`4`**.
  3. Inspected `toDebugString()` before calling `.count()`, confirming **lazy evaluation** (no Spark job or stages run until `.count()` is invoked).
  4. Called `.count()` → **`9600` total word tokens** across **4 tasks** in the Spark UI (`http://localhost:4040`).

*(Run `D:\ai-compute-labs\.venv\Scripts\python.exe q2_spark_partitions.py --pause` to pause before and after the action and capture your Spark Web UI screenshots.)*

---

## Question 3: Log Analytics with Core RDD Transformations

- **Script:** [q3_log_analytics.py](q3_log_analytics.py)
- **Input:** [server.log](server.log) (10 lines containing `INFO`, `WARN`, and `ERROR` entries)
- **Observed Results:**
  - **(a) Total `ERROR` entries:** `5`
  - **(b) Unique IP addresses (`7`):** `['10.0.0.25', '10.0.0.42', '172.16.0.5', '192.168.1.10', '192.168.1.11', '192.168.1.12', '192.168.1.99']`
  - **(b) Unique `ERROR` codes (`4`):** `['ERR_AUTH_FAIL', 'ERR_DB_TIMEOUT', 'ERR_GATEWAY_DOWN', 'ERR_INTERNAL']`
  - **(c) Output Directory:** `q3_error_output/` containing `part-00000`, `part-00001`, and `_SUCCESS`

---

## Question 4: Architectural Comparison — Lineage vs. Replication

Apache Spark achieves fault tolerance for Resilient Distributed Datasets (RDDs) by recording a **lineage graph**—a Directed Acyclic Graph (DAG) of deterministic transformations (`map`, `filter`, `flatMap`, etc.) applied to base data—rather than eagerly replicating every intermediate dataset across cluster RAM. Because RDDs are immutable and partitioned, Spark knows the exact sequence of coarse-grained operations that produced each partition. If a worker node crashes and an in-memory partition is lost, Spark consults the lineage graph and recomputes only the missing partition from its nearest ancestor (or persisted checkpoint) on healthy nodes. Narrow dependencies (such as `map` and `filter`) allow fast, localized recovery without cluster-wide data movement, while wide dependencies (such as `reduceByKey`) can use periodic checkpointing to bound recomputation cost.

In contrast, **Hadoop MapReduce** relies on **HDFS block replication** (typically a replication factor of 3 across separate nodes and racks) and writes every intermediate Map/Reduce output to local disk and HDFS. While HDFS replication provides strong durability for stored files, writing and replicating intermediate datasets over the network and disk introduces substantial I/O and latency overhead between stages. Spark’s lineage-based recovery eliminates this continuous disk/network replication during iterative and multi-stage computations, trading a small, rare recomputation cost on node failure for dramatically higher in-memory throughput and lower cluster memory consumption.
