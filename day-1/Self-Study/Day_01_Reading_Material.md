# Day 01: Distributed Computing Foundations & Spark Core

**Comprehensive Self-Study Reading Material (20-Minute Paced Guide) — Module I: PySpark (4T + 4L + 20m Self-Study)**

*Course: AI Compute Platforms, Applications & Trends (PGCP-AI) | Instructor: Vinod Kumar Kayartaya*

---

> **How to Use This Reading Material (20-Minute Paced Study):** This comprehensive reference supports Day 01 (4H Theory + 4H Lab). For a focused 20-minute review, read the bolded takeaways, architecture tables, and code listings in Sections 1–5, then test yourself with Section 8. Keep the troubleshooting table (Section 7) handy during your 4-hour lab.

## Learning Objectives & Prerequisites

By completing this self-study guide, you will be able to: (1) explain why single-node compute fails for modern AI datasets and how horizontal scaling solves these limits; (2) trace the execution of a Hadoop Streaming MapReduce job in Python; (3) contrast MapReduce's disk-bound stages with Apache Spark's in-memory DAG engine; (4) initialize `SparkSession` and `SparkContext` and interpret the Driver/Executor/Cluster Manager topology; and (5) build fault-tolerant data pipelines using Resilient Distributed Datasets (RDDs), lazy transformations, and eager actions.

**Prerequisites:** Intermediate Python (functions, lambdas, iterators, file I/O), basic UNIX command-line navigation (pipes, `stdin`/`stdout`), and foundational SQL/relational concepts.

## 1. The Evolution of Large-Scale Data Processing

### 1.1 Single-Node Bottlenecks in AI Compute

Modern Artificial Intelligence pipelines rarely operate on megabyte-sized spreadsheets. Training and serving production models requires ingesting clickstreams, application telemetry, sensor time-series, and multimodal corpora ranging from hundreds of gigabytes to petabytes. When a dataset outgrows a single workstation, three hardware bottlenecks emerge simultaneously:

- **Memory (RAM) Exhaustion:** In-memory libraries such as Pandas or NumPy often require 5x to 10x the raw CSV/JSON file size in RAM due to Python object headers, string interning, and intermediate copies. A 32 GB file can easily trigger an `OutOfMemoryError` on a 128 GB server.
- **Disk I/O Saturation:** Reading 2 TB sequentially from a single SSD at 2 GB/s takes nearly 17 minutes for a single pass—before any parsing, cleaning, or feature engineering occurs.
- **CPU & Compute Serialization:** Python's Global Interpreter Lock (GIL) restricts pure-Python threads to a single core unless multiprocessing or native C extensions are explicitly engineered.

### 1.2 Vertical vs. Horizontal Scaling

Engineers address scale through two strategies. **Vertical scaling (scale-up)** upgrades a single server with more CPU sockets, faster NVMe drives, and terabytes of RAM. While simple to program, vertical scaling hits steep cost curves (a 2 TB RAM server costs exponentially more than sixteen 128 GB servers) and creates a single point of failure. **Horizontal scaling (scale-out)** distributes both storage and computation across a cluster of commodity machines connected by high-speed networking.

Operating across dozens or thousands of commodity machines introduces two fundamental distributed systems requirements: **automatic fault tolerance** (hardware failures are statistically normal at cluster scale, so failed tasks must recover without restarting the entire job) and **data locality** (scheduling compute tasks directly on the nodes holding the target data blocks to minimize expensive cross-rack network traffic).

| Attribute | Vertical Scaling (Scale-Up) | Horizontal Scaling (Scale-Out) |
| --- | --- | --- |
| Hardware Model | Single high-end server | Cluster of commodity nodes |
| Cost Curve | Exponential at high RAM/CPU | Linear and predictable |
| Failure Impact | Total job/service outage | Partial node loss; auto-recovered |
| Programming Model | Standard single-node Python | Distributed frameworks (Hadoop, Spark) |

## 2. Hadoop MapReduce & Hadoop Streaming

### 2.1 HDFS and the Two-Stage MapReduce Paradigm

Apache Hadoop pioneered practical horizontal scaling on commodity hardware through two core components: the **Hadoop Distributed File System (HDFS)** and the **MapReduce** compute engine. HDFS splits large files into fixed-size blocks (typically 128 MB) and replicates each block (default replication factor: 3) across different racks. MapReduce then schedules computation onto those nodes using a strict two-stage model:

1. **Map Stage:** Each Mapper task reads one HDFS block, parses records, and emits intermediate `(key, value)` pairs.
2. **Shuffle & Sort Stage:** The framework partitions, transfers over the network, and sorts all intermediate pairs by key so that every value belonging to the same key arrives at the same Reducer.
3. **Reduce Stage:** Each Reducer iterates over a key and its sorted list of values, emitting final aggregated outputs back to HDFS.

### 2.2 Writing MapReduce in Python via Hadoop Streaming

Although Hadoop is written in Java, **Hadoop Streaming** provides a language-agnostic interface using UNIX standard streams (`stdin` and `stdout`). Hadoop spawns Python processes for each Map and Reduce task, streaming input lines to `sys.stdin` and collecting tab-separated `key\tvalue` lines from `sys.stdout`.

```
# mapper.py — Normalizes text and emits (word, 1) pairs
import sys, re

WORD_RE = re.compile(r"[a-z0-9]+")
for line in sys.stdin:
    for word in WORD_RE.findall(line.lower()):
        sys.stdout.write(f"{word}\t1\n")
```

```
# reducer.py — Aggregates counts for sorted keys from stdin
import sys

current_word = None
current_count = 0

for line in sys.stdin:
    parts = line.rstrip("\n").split("\t", 1)
    if len(parts) != 2:
        continue
    word, count_str = parts
    count = int(count_str)
    if word == current_word:
        current_count += count
    else:
        if current_word is not None:
            sys.stdout.write(f"{current_word}\t{current_count}\n")
        current_word, current_count = word, count

if current_word is not None:
    sys.stdout.write(f"{current_word}\t{current_count}\n")
```

You can test any Hadoop Streaming pipeline locally using standard UNIX pipes before submitting it to a cluster: `cat input.txt | python3 mapper.py | sort | python3 reducer.py`. Notice the `sort` command—it simulates Hadoop's Shuffle & Sort phase.

### 2.3 Why MapReduce Struggles with Modern AI/ML

MapReduce was designed for single-pass batch ETL, not iterative algorithms. After every Map and Reduce stage, intermediate results are serialized and written to HDFS disk with 3x replication. Training a logistic regression or k-means clustering model requires 20 to 100 passes over the same feature matrix. Reading and writing terabytes to disk on every iteration makes MapReduce 10x to 100x slower than in-memory engines.

## 3. Apache Spark Overview & Ecosystem

**Apache Spark** was created at UC Berkeley's AMPLab to overcome MapReduce's rigid two-stage disk bottleneck. Instead of forcing every computation into Map-then-Reduce with disk checkpoints, Spark models computations as an arbitrary **Directed Acyclic Graph (DAG)** and retains working datasets in distributed cluster RAM.

| Spark Module | Primary Abstraction | Typical AI/Data Engineering Use Case |
| --- | --- | --- |
| Spark Core | RDD (Resilient Distributed Dataset) | Low-level unstructured parsing, custom partitioning |
| Spark SQL | DataFrame & Dataset | Structured ETL, EDA, SQL analytics, Parquet/JDBC |
| Structured Streaming | Unbounded DataFrame | Real-time Kafka event pipelines, windowed features |
| MLlib (pyspark.ml) | Pipeline, Estimator, Transformer | Distributed feature engineering, classification, clustering |
| GraphX | Property Graph | PageRank, community detection, fraud rings (Scala/JVM) |

**How PySpark Bridges Python and the JVM:** Spark's core engine is written in Scala and runs on the Java Virtual Machine (JVM). PySpark uses the **Py4J** library to launch a local/cluster JVM and proxy Python calls to JVM objects. For DataFrame operations, the work executes almost entirely inside optimized JVM bytecode; for Python RDD transformations, Spark spawns Python worker processes alongside each Executor and communicates over local sockets.

## 4. Linking, Initializing & Cluster Architecture

### 4.1 SparkSession vs. SparkContext

In Spark 1.x, developers had to manage separate contexts (`SparkContext` for RDDs, `SQLContext` for DataFrames, `HiveContext` for Hive tables). Since Spark 2.0, `SparkSession` unifies all of these behind a single builder pattern. When you need low-level RDD methods, access the underlying `SparkContext` via `spark.sparkContext`.

```
from pyspark.sql import SparkSession

spark = (SparkSession.builder
    .appName("Day01_Foundation_Lab")
    .master("local[*]")
    .config("spark.driver.memory", "2g")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate())

sc = spark.sparkContext
sc.setLogLevel("WARN")
print(f"Spark {spark.version} initialized | Web UI: {sc.uiWebUrl}")
```

### 4.2 Master URLs Explained

- **local:** Runs Spark on a single thread (no parallelism—useful only for minimal debugging).
- **local[4]:** Runs Spark locally with 4 worker threads.
- **local[*]:** Runs Spark locally using as many worker threads as logical CPU cores on your machine.
- **spark://host:7077:** Connects to a Spark Standalone cluster master.
- **yarn / k8s://https://...:** Submits the application to Apache YARN or a Kubernetes cluster.

### 4.3 Cluster Execution Hierarchy: Application -> Job -> Stage -> Task

Understanding Spark's execution hierarchy is essential for reading the Spark Web UI (`http://localhost:4040`):

- **Driver Program:** Hosts your `SparkSession`, converts code into a logical DAG, negotiates resources with the Cluster Manager, and tracks task execution.
- **Cluster Manager:** External or built-in resource allocator (Standalone, YARN, Kubernetes) that launches Executor containers on Worker Nodes.
- **Executors:** Worker JVM processes that stay alive for the duration of the Spark application, executing tasks in parallel slots and caching partitions in RAM.
- **Job, Stage, Task:** Each Action triggers one **Job**. Spark splits a Job into **Stages** at shuffle boundaries. Each Stage consists of **Tasks**—exactly one Task per data partition.

## 5. Resilient Distributed Datasets (RDDs)

### 5.1 Properties of an RDD

An RDD is an **immutable**, **partitioned** collection of records that can be operated on in parallel. Immutability guarantees that transformations never corrupt upstream data and makes parallel execution deterministic. Every RDD maintains a **lineage graph** (a recipe of its parent RDDs and transformations). If an Executor crashes mid-job and loses 2 of 16 partitions, Spark does not restart the entire job—it consults the lineage graph and recomputes only those 2 partitions on surviving Executors.

### 5.2 Creating RDDs from Collections and External Datasets

```
# 1. From an in-memory Python collection (primarily for testing/learning)
nums_rdd = sc.parallelize([10, 20, 30, 40, 50, 60], numSlices=3)
print("Partitions:", nums_rdd.getNumPartitions())

# 2. From external storage (local disk, HDFS, S3, GCS)
logs_rdd = sc.textFile("data/access.log", minPartitions=4)
# wholeTextFiles returns (filename, full_content) pairs for small config/JSON files
configs_rdd = sc.wholeTextFiles("data/configs/*.json")
```

### 5.3 Lazy Transformations vs. Eager Actions

Spark separates computation definition from execution. **Transformations** (such as `map`, `flatMap`, `filter`, `distinct`, `union`) are *lazy*: calling them immediately returns a new RDD pointer without reading a single byte from disk. Laziness allows Spark's DAG scheduler to fuse consecutive narrow operations (e.g., `map` followed by `filter`) into a single pass over each partition. **Actions** (such as `count`, `take`, `first`, `reduce`, `collect`, `saveAsTextFile`) force Spark to submit a Job and return a value to the Driver or write to storage.

| Operation | Type | Semantics & Notes |
| --- | --- | --- |
| map(f) | Transformation | 1-to-1 element mapping across each partition |
| flatMap(f) | Transformation | 1-to-many mapping that flattens returned iterables |
| filter(f) | Transformation | Retains elements where predicate f(x) is True |
| distinct() | Transformation | Removes duplicates (triggers a wide shuffle) |
| count() | Action | Returns total record count to the Driver |
| take(n) | Action | Safely returns first n elements to the Driver |
| reduce(f) | Action | Aggregates elements using an associative binary function |
| collect() | Action | Transfers ALL partitions to Driver RAM (avoid on big data!) |

## 6. Worked End-to-End Case Study: Distributed Log Analyzer

The following complete PySpark script demonstrates initializing a `SparkSession`, loading a multi-partition log file, filtering errors, extracting unique error codes, and safely writing results without calling `collect()` on raw data:

```
from pyspark.sql import SparkSession
import re

spark = SparkSession.builder.appName("LogAnalyzer").master("local[*]").getOrCreate()
sc = spark.sparkContext

raw_logs = sc.textFile("sample_server.log", minPartitions=4)
error_lines = raw_logs.filter(lambda line: "ERROR" in line)

# Extract error codes like ERR_404 or ERR_503
code_pattern = re.compile(r"ERR_\d+")
error_codes = (error_lines
    .flatMap(lambda line: code_pattern.findall(line))
    .distinct())

print("Total ERROR lines:", error_lines.count())
print("Sample unique codes:", error_codes.take(10))
error_lines.saveAsTextFile("output/filtered_errors")
spark.stop()
```

## 7. Common Pitfalls & Troubleshooting Guide

| Symptom / Error | Root Cause | Resolution |
| --- | --- | --- |
| Driver OutOfMemoryError | Calling collect() on a multi-GB RDD | Use take(n) for sampling or saveAsTextFile() for output |
| JAVA_HOME not set / Py4J error | Missing or incompatible JDK (need JDK 11/17) | Install OpenJDK 17 and export JAVA_HOME |
| 0 Jobs visible in Spark UI | Only Transformations were called (lazy) | Invoke an Action such as count() or take(5) |
| Slow execution on 16-core machine | Master set to 'local' instead of 'local[*]' | Use .master('local[*]') and check getNumPartitions() |

## 8. Key Terminology & Self-Check Review

**Glossary:** *Driver* (application coordinator hosting SparkContext) | *Executor* (worker JVM running tasks) | *Partition* (unit of data parallelism) | *Lineage* (transformation history enabling fault recovery) | *Lazy Evaluation* (deferring execution until an Action).

1. **Q: Why is Hadoop Streaming slower than Spark for training a logistic regression model?**  
*A:* MapReduce writes intermediate outputs to HDFS disk after every iteration, whereas Spark keeps feature datasets cached in distributed RAM.
2. **Q: If an RDD has 12 partitions and your cluster has 4 Executor cores, how many tasks run simultaneously?**  
*A:* 4 tasks run concurrently in the first wave, followed by two more waves of 4 tasks each (12 tasks total).
3. **Q: When should you use flatMap() instead of map()?**  
*A:* When each input record can produce zero, one, or multiple output items (e.g., splitting a log line into words) that should be flattened into a single RDD.

> **Next Up — Day 02:** Tomorrow we examine function closures, Key-Value Pair RDDs (reduceByKey vs. groupByKey), shuffle mechanics, Broadcast/Accumulator shared variables, cluster submission via spark-submit, and the transition to Spark DataFrames.

## 9. Inside the Spark Web UI (http://localhost:4040)

Whenever a `SparkSession` is active, Spark launches an embedded Jetty web server on port `4040` (incrementing to `4041`, `4042` if multiple sessions run concurrently). Learning to read the Spark UI is one of the highest-leverage skills for debugging distributed jobs:

- **Jobs Tab:** Lists every Action (`count`, `collect`, `saveAsTextFile`) that triggered execution, showing total duration, active/completed Stages, and task progress bars.
- **Stages Tab:** Breaks each Job into Stages separated by shuffles. Inspecting a Stage reveals *Input Size*, *Shuffle Read/Write*, *Task Deserialization Time*, and *GC Time*. If one task takes 10 minutes while 199 tasks finish in 2 seconds, you have data skew.
- **Storage Tab:** Displays every cached/persisted RDD or DataFrame, the percentage of partitions currently in RAM vs. spilled to disk, and total memory consumed.
- **Environment Tab:** Lists all active `spark.*` configuration properties, JVM flags, and Python version—essential for verifying `master` URLs and memory limits.
- **Executors Tab:** Shows per-Executor CPU cores, active tasks, failed tasks, memory usage, and links to `stdout`/`stderr` logs.

## 10. Spark Memory Model & Partition Sizing Guidelines

Each Spark Executor JVM divides its allocated heap memory (`spark.executor.memory`) into distinct regions:

| Memory Region | Default Share | Purpose |
| --- | --- | --- |
| Reserved Memory | 300 MB fixed | Reserved for Spark internal objects and JVM safety margin |
| User Memory | 40% of remaining | Python/Scala user objects, local hash maps, UDF data structures |
| Spark Unified Memory | 60% of remaining | Shared dynamically between Execution (shuffles/joins/sorts) and Storage (cached RDDs/DataFrames) |
| Off-Heap / Python Worker | Configured separately | PySpark Python worker processes and Tungsten off-heap buffers |

**Partition Sizing Rule of Thumb:** Aim for **100 MB to 200 MB** per uncompressed partition, and ensure total partitions are at least **2x to 4x** the number of available Executor CPU cores. For example, on a 16-core cluster processing 8 GB of text, 64 to 128 partitions keeps all cores saturated while avoiding excessive task-scheduling overhead.

## 11. Step-by-Step Lab Preparation Guide

During today's 4-hour hands-on lab, you will execute three progressive exercises. Review these verification steps before starting:

1. **Verify Java & Python:** Run `java -version` (JDK 11 or 17) and `python3 --version` (3.9–3.12). Ensure `JAVA_HOME` is exported in your shell.
2. **Test Hadoop Streaming Locally:** Pipe a multi-paragraph text file through `mapper.py | sort | reducer.py` and confirm tab-separated word counts match manual totals.
3. **Launch PySpark & Inspect Lineage:** Start a SparkSession with `local[*]`, load a 1,000+ line text file with `minPartitions=4`, call `toDebugString()` on a chained RDD, and observe the DAG visualization in `http://localhost:4040`.

```
# Inspecting RDD lineage before calling an Action
rdd1 = sc.textFile("sample.log", minPartitions=4)
rdd2 = rdd1.filter(lambda line: "WARN" in line or "ERROR" in line)
rdd3 = rdd2.flatMap(lambda line: line.split())
print(rdd3.toDebugString().decode("utf-8"))
```

## 12. Extended Self-Check Questions & Answers

1. **Q: What happens if you call saveAsTextFile('output/errors') when that directory already exists?**  
*A:* Spark throws a `FileAlreadyExistsException` to prevent accidental data loss. Delete or use a timestamped path for RDD outputs.
2. **Q: Why does sc.textFile() produce multiple part-00000, part-00001 files when saving?**  
*A:* Each Executor partition writes its own output part-file in parallel without bottlenecking through a single writer.
3. **Q: Can a Spark Driver run on a different machine from the Executors?**  
*A:* Yes. In cluster deployments (Standalone, YARN, Kubernetes), the Driver communicates with Executors over TCP sockets.

## 13. PySpark Configuration & Environment Reference

When configuring Apache Spark locally or on a cluster, the following properties govern memory allocation, parallelism, and serialization:

| Property | Default | Recommended Practice |
| --- | --- | --- |
| spark.master | None | Use local[*] for laptop dev; spark://, yarn, or k8s:// for clusters |
| spark.driver.memory | 1g | Increase to 2g–4g if collecting small summaries or running local notebooks |
| spark.executor.memory | 1g | Allocate 60–75% of worker RAM, leaving room for OS and Python workers |
| spark.executor.cores | All (local) / 1 | Set to 4–5 cores per executor on YARN/K8s to balance HDFS/S3 throughput |
| spark.default.parallelism | Total cores | Set to 2x–3x total executor cores for RDD shuffle stages |
| spark.serializer | JavaSerializer | Use KryoSerializer in Scala/Java; PySpark uses cloudpickle for Python |
| spark.ui.port | 4040 | Web UI port; auto-increments if 4040 is occupied by another SparkSession |

## 14. Deep Dive: How Py4J Executes Your PySpark Code

Students often wonder what happens under the hood when a Python script calls `sc.textFile()`. Because Apache Spark is written in Scala on the JVM, PySpark coordinates two processes on the Driver and two processes on each Worker:

1. **Driver Python -> Driver JVM (Py4J):** Your Python process sends method invocations over a local loopback socket to the Driver JVM's `JavaSparkContext`.
2. **Driver JVM -> Executor JVMs:** The Driver JVM serializes the task DAG and ships tasks to Executor JVMs over TCP.
3. **Executor JVM -> Python Worker:** For RDD transformations (`map`, `filter`), each Executor JVM spawns a child `python3` daemon, streams partition records over a pipe, executes your pickled Python lambda, and reads results back.

## 15. Extended Hands-On Walkthrough: WordCount in Hadoop vs. Spark

Compare how the exact same WordCount problem is expressed in Hadoop Streaming (external sort + 2 scripts) versus PySpark RDDs (single concise DAG):

```
# PySpark RDD WordCount
words = sc.textFile("book.txt").flatMap(lambda l: l.lower().split())
counts = words.map(lambda w: (w, 1)).reduceByKey(lambda a, b: a + b)
top_10 = counts.takeOrdered(10, key=lambda kv: -kv[1])
for word, freq in top_10:
    print(f"{word:15s} {freq}")
```

## 16. Comprehensive Glossary (Day 01)

| Term | Definition |
| --- | --- |
| HDFS | Hadoop Distributed File System; stores large files as replicated 128 MB blocks across nodes. |
| Hadoop Streaming | Utility enabling non-Java mappers/reducers (e.g., Python) via stdin/stdout. |
| SparkSession | Unified entry point to Spark Core, SQL, DataFrames, and Streaming (Spark 2.0+). |
| RDD | Resilient Distributed Dataset; immutable, partitioned, lineage-tracked collection. |
| Transformation | Lazy RDD operation returning a new RDD without immediate computation. |
| Action | Eager operation triggering DAG execution and returning results or writing to disk. |

---
*Vinod Kumar Kayartaya | vinod@vinod.co | +91 97314 24784 | https://vinod.co*
