import os
import re
import shutil
import sys
from pathlib import Path

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

from pyspark.sql import SparkSession

base_dir = Path(__file__).resolve().parent
log_file = base_dir / "server.log"
output_dir = base_dir / "q3_error_output"

# Create sample web server log file if not present
if not log_file.exists():
    sample_logs = [
        "2026-12-15 10:00:01 INFO  192.168.1.10 GET /index.html 200",
        "2026-12-15 10:00:05 WARN  192.168.1.11 GET /api/items 429 WARN_SLOW_QUERY",
        "2026-12-15 10:00:10 ERROR 10.0.0.25 POST /api/login 500 ERR_AUTH_FAIL",
        "2026-12-15 10:00:14 INFO  192.168.1.12 GET /dashboard 200",
        "2026-12-15 10:00:19 ERROR 10.0.0.42 GET /api/orders 504 ERR_DB_TIMEOUT",
        "2026-12-15 10:00:25 WARN  172.16.0.5 GET /static/app.js 304",
        "2026-12-15 10:00:31 ERROR 10.0.0.25 POST /api/pay 502 ERR_GATEWAY_DOWN",
        "2026-12-15 10:00:38 ERROR 192.168.1.99 GET /api/orders 504 ERR_DB_TIMEOUT",
        "2026-12-15 10:00:44 INFO  192.168.1.10 GET /logout 200",
        "2026-12-15 10:00:50 ERROR 10.0.0.42 DELETE /api/item/7 500 ERR_INTERNAL",
    ]
    log_file.write_text("\n".join(sample_logs) + "\n", encoding="utf-8")

if output_dir.exists():
    shutil.rmtree(output_dir)

spark = (
    SparkSession.builder
    .appName("Day01_Q3_Log_Analytics")
    .master("local[*]")
    .getOrCreate()
)
sc = spark.sparkContext
sc.setLogLevel("WARN")

logs_rdd = sc.textFile(str(log_file))

# (a) Filter ERROR lines and count total ERROR entries
error_rdd = logs_rdd.filter(lambda line: " ERROR " in line)
error_count = error_rdd.count()
print(f"(a) Total ERROR entries: {error_count}")
print("    Sample ERROR lines:", error_rdd.take(3))

# (b) Extract unique IP addresses and unique error codes
ip_rdd = (
    logs_rdd
    .flatMap(lambda line: re.findall(r"\b\d{1,3}(?:\.\d{1,3}){3}\b", line))
    .distinct()
)
err_code_rdd = (
    error_rdd
    .map(lambda line: line.strip().split()[-1])
    .distinct()
)
print(f"(b) Unique IPs ({ip_rdd.count()}): {sorted(ip_rdd.collect())}")
print(f"(b) Unique ERROR codes ({err_code_rdd.count()}): {sorted(err_code_rdd.collect())}")

# (c) Save filtered ERROR lines to output directory
error_rdd.saveAsTextFile(str(output_dir))
print(f"(c) Saved ERROR lines to: {output_dir}")

spark.stop()
