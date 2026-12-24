# Day 08 Assignment — Low-Config Real-Time Retail Order Enrichment & Analytics Pipeline

> **Note:** Written for low-end Windows + WSL2 hardware (`4 GB` WSL2 RAM cap, `2` CPUs) without executing containers yet.

## Low-Config Adjustments (`docker-compose.yml`)
- **Single KRaft Broker (`kafka-1`):** Replaced 3 brokers (`kafka-1..3`) with `1` broker (`KAFKA_HEAP_OPTS="-Xms256m -Xmx256m"`, `replication-factor 1`, `min.insync.replicas 1`).
- **Single Spark Worker (`spark-worker-1`):** Capped to `SPARK_WORKER_CORES=1`, `SPARK_WORKER_MEMORY=512m` (submitted with `--executor-memory 512m --total-executor-cores 1` and `spark.sql.shuffle.partitions=3`).
- **Kafka UI (`kafka-ui`):** Capped with `JAVA_OPTS="-Xms128m -Xmx256m"`.
- **Windows Bind Mounts:** Removed macOS-specific `"${PWD}/..."` mounts; uses relative `./data` and `./shared`.
- **MySQL 8.0 (`mysql-db`):** Seeds `retail_db` (`customers`, `enriched_orders`, `city_window_revenue`) via [mysql-init/init.sql](mysql-init/init.sql).

---

## Deliverables Written
| File | Purpose |
| :--- | :--- |
| [docker-compose.yml](docker-compose.yml) | Low-config 5-container stack (`kafka-1`, `kafka-ui`, `mysql-db`, `spark-master`, `spark-worker-1`) |
| [mysql-init/init.sql](mysql-init/init.sql) | `retail_db` schema (`customers` with 6 rows, `enriched_orders`, `city_window_revenue`) |
| [data/products.csv](data/products.csv) | 9 products across `Electronics`, `Books`, `Clothing`, `Grocery` |
| [order_producer.py](order_producer.py) | Publishes 1 JSON order/sec (`acks="all"`, `retries=3`) to `raw-orders` |
| [stream_enrichment.py](stream_enrichment.py) | Enriches `raw-orders` with `products.csv` + `retail_db.customers` (JDBC) and writes to `priority-orders` (Kafka), `enriched_orders` (MySQL), and `shared/output/high_value_csv/` |
| [stream_window_analytics.py](stream_window_analytics.py) | 30-second event-time window (`1 minute` watermark) by `city`, `category` -> `retail_db.city_window_revenue` |
| [submit.sh](submit.sh) | Low-config `spark-submit` wrapper with Kafka + MySQL packages |

---

## How to Run & Verify (in WSL `Ubuntu-24.04`)

1. **Start the low-config stack:**
   ```bash
   cd /mnt/d/ai-compute-labs/AI-COMPUTE-PLATFORMS/day-8/Assignment/solutions
   docker compose up -d
   docker compose ps
   ```
2. **Create Kafka topics (`1` partition, `replication-factor 1` for single broker):**
   ```bash
   docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --create --if-not-exists --topic raw-orders --partitions 1 --replication-factor 1
   docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:29092 --create --if-not-exists --topic priority-orders --partitions 1 --replication-factor 1
   ```
3. **Start the producer (`Terminal 1`):**
   ```bash
   source ~/.venv/bin/activate
   python order_producer.py
   ```
4. **Run Streaming Enrichment (`Terminal 2`):**
   ```bash
   chmod +x submit.sh
   ./submit.sh stream_enrichment.py
   ```
5. **Run Windowed Analytics (`Terminal 3` — stop `stream_enrichment.py` first on `1`-core worker):**
   ```bash
   ./submit.sh stream_window_analytics.py
   ```
6. **Verify Sinks:**
   ```bash
   docker exec mysql-db mysql -uroot -pWelcome#123 -e "SELECT COUNT(*) FROM retail_db.enriched_orders; SELECT * FROM retail_db.city_window_revenue LIMIT 10;"
   ls -la ./shared/output/high_value_csv/
   ```
