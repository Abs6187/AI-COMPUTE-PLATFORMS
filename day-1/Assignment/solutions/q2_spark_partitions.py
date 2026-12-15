import os
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

base_dir = Path(__file__).resolve().parent
input_file = base_dir / "q2_input_1000.txt"

# Ensure at least 1,000 lines exist
if not input_file.exists():
    with input_file.open("w", encoding="utf-8") as f:
        for i in range(1, 1201):
            f.write(f"Line {i:04d}: Apache Spark distributed processing test record\n")

spark = (
    SparkSession.builder
    .appName("Day01_Q2_Partitions_Inspection")
    .master("local[*]")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("WARN")

# Create RDD and explicitly set partition count to 4
raw_rdd = sc.textFile(str(input_file)).repartition(4)
words_rdd = raw_rdd.flatMap(lambda line: line.split()).map(lambda w: (w.lower(), 1))

print("Number of partitions:", words_rdd.getNumPartitions())
print("Spark Web UI:", sc.uiWebUrl)
print("\n--- Lineage before action (Lazy Evaluation) ---")
print(words_rdd.toDebugString().decode("utf-8"))

if "--pause" in sys.argv:
    input("\n[BEFORE ACTION] Open Spark UI -> Jobs/Stages, then press Enter to run action...")

# Trigger eager action
total_tokens = words_rdd.count()
print(f"\n[AFTER ACTION] Total word tokens counted: {total_tokens}")

if "--pause" in sys.argv:
    input("\n[AFTER ACTION] Refresh Spark UI (check 4 tasks in Stage), then press Enter to stop...")

spark.stop()
