# Day 07 Assignment Report — Real-Time Streaming with 3-Broker Kafka & Spark

## Environment & Hardware Adjustments
- **Workspace:** `day-7/workspace/` (3-broker KRaft cluster `kafka-1..3`, `kafka-ui`, `spark-master`, and `spark-worker-1` on `spark-net`).
- **Low-End Tuning (`day-7/workspace/docker-compose.yml`):**
  - Removed macOS-specific `"${PWD}/..."` bind mounts that fail on Windows Docker Desktop.
  - Set `KAFKA_HEAP_OPTS="-Xms256m -Xmx256m"` on `kafka-1..3`, `JAVA_OPTS="-Xms128m -Xmx256m"` on `kafka-ui`, and `SPARK_WORKER_CORES=1` / `SPARK_WORKER_MEMORY=512m`.
  - Set `spark.sql.shuffle.partitions=3` in `q3_stream_agg.py` for fast micro-batch execution on 1 core.

---

## Question 1 — Replicated Multi-Partition Topic & ISR Inspection
- **Commands Used:**
  ```bash
  docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:29092 \
    --create --if-not-exists --topic sensor-events \
    --partitions 3 --replication-factor 3

  docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server kafka-1:29092 \
    --describe --topic sensor-events

  docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server kafka-1:29092 --topic sensor-events

  docker exec kafka-2 /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server kafka-2:29092 --topic sensor-events \
    --from-beginning --max-messages 5
  ```
- **Verified Topic Description:**
  ```text
  Topic: sensor-events	TopicId: zVjPDPlcQT2d_390FhiHBw	PartitionCount: 3	ReplicationFactor: 3	Configs: min.insync.replicas=2
  	Topic: sensor-events	Partition: 0	Leader: 3	Replicas: 3,1,2	Isr: 3,1,2
  	Topic: sensor-events	Partition: 1	Leader: 1	Replicas: 1,2,3	Isr: 1,2,3
  	Topic: sensor-events	Partition: 2	Leader: 2	Replicas: 2,3,1	Isr: 2,3,1
  ```
- **Verified Consumed Output from `kafka-2` (`5` messages):**
  ```text
  {"sensor_id": "SENS-001", "temperature": 37.92, "city": "Bengaluru", "event_time": "2026-12-24 04:08:48"}
  {"sensor_id": "SENS-006", "temperature": 28.26, "city": "Hyderabad", "event_time": "2026-12-24 04:08:49"}
  {"sensor_id":"SENS-000","temperature":31.5,"city":"Bengaluru","event_time":"2026-12-24 09:38:00"}
  {"sensor_id":"SENS-000","temperature":28.2,"city":"Pune","event_time":"2026-12-24 09:38:05"}
  {"sensor_id":"SENS-000","temperature":35.8,"city":"Mumbai","event_time":"2026-12-24 09:38:10"}
  Processed a total of 5 messages
  ```

---

## Question 2 — Python Kafka Producer & Consumer
- **Producer:** [q2_producer.py](q2_producer.py) (`bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"]`, `acks="all"`, 10 JSON readings).
- **Consumer:** [q2_consumer.py](q2_consumer.py) (`group_id="sensor-group-1"`, `auto_offset_reset="earliest"`).
- **Verified Terminal Output (sample):**
  ```text
  [01/10] Sent to partition=0 offset=2 | {'sensor_id': 'SENS-001', 'temperature': 34.0, 'city': 'Mumbai', 'event_time': '2026-12-24 04:08:56'}
  ...
  [10/10] Sent to partition=2 offset=6 | {'sensor_id': 'SENS-010', 'temperature': 36.9, 'city': 'Pune', 'event_time': '2026-12-24 04:08:57'}
  Q2 Producer finished sending 10 sensor readings.

  Listening on 'sensor-events' (group_id='sensor-group-1')...
  partition=2 offset=0 | value={'sensor_id': 'SENS-002', 'temperature': 29.37, 'city': 'Pune', 'event_time': '2026-12-24 04:08:48'}
  ...
  partition=0 offset=4 | value={'sensor_id': 'SENS-008', 'temperature': 32.22, 'city': 'Mumbai', 'event_time': '2026-12-24 04:08:57'}
  Consumer closed after reading 21 messages.
  ```

---

## Question 3 — Spark Structured Streaming Filter & Window Aggregation
- **Script:** [q3_stream_agg.py](q3_stream_agg.py)
  - Reads `sensor-events` from `kafka-1:29092,kafka-2:29092,kafka-3:29092` using `spark-sql-kafka-0-10_2.13:4.3.0`.
  - Filters `temperature > 30.0`, applies a `1 minute` watermark on `event_ts`, and computes a `30 seconds` window average `temperature` per `city`.
- **Verified Console Output (`Batch: 0` and `Batch: 1`):**
  ```text
  -------------------------------------------
  Batch: 0
  -------------------------------------------
  +-------------------+-------------------+---------+--------+-------------+
  |window_start       |window_end         |city     |avg_temp|reading_count|
  +-------------------+-------------------+---------+--------+-------------+
  |2026-12-24 04:11:00|2026-12-24 04:11:30|Bengaluru|32.21   |1            |
  |2026-12-24 04:11:00|2026-12-24 04:11:30|Pune     |37.74   |2            |
  |2026-12-24 09:38:00|2026-12-24 09:38:30|Delhi    |33.1    |1            |
  |2026-12-24 04:08:30|2026-12-24 04:09:00|Delhi    |38.02   |3            |
  |2026-12-24 04:12:30|2026-12-24 04:13:00|Hyderabad|37.29   |2            |
  |2026-12-24 04:12:30|2026-12-24 04:13:00|Bengaluru|37.51   |1            |
  |2026-12-24 04:08:30|2026-12-24 04:09:00|Mumbai   |33.1    |3            |
  |2026-12-24 04:09:30|2026-12-24 04:10:00|Bengaluru|33.63   |2            |
  |2026-12-24 04:12:30|2026-12-24 04:13:00|Delhi    |34.61   |2            |
  |2026-12-24 04:08:30|2026-12-24 04:09:00|Pune     |38.71   |2            |
  |2026-12-24 04:11:00|2026-12-24 04:11:30|Hyderabad|38.11   |1            |
  |2026-12-24 04:09:30|2026-12-24 04:10:00|Delhi    |41.47   |1            |
  |2026-12-24 04:11:00|2026-12-24 04:11:30|Delhi    |34.92   |1            |
  |2026-12-24 04:08:30|2026-12-24 04:09:00|Bengaluru|37.39   |4            |
  |2026-12-24 04:09:30|2026-12-24 04:10:00|Hyderabad|40.47   |2            |
  |2026-12-24 04:11:00|2026-12-24 04:11:30|Mumbai   |35.01   |3            |
  |2026-12-24 09:38:00|2026-12-24 09:38:30|Mumbai   |35.8    |1            |
  |2026-12-24 04:12:30|2026-12-24 04:13:00|Pune     |38.17   |1            |
  |2026-12-24 04:09:30|2026-12-24 04:10:00|Mumbai   |40.86   |1            |
  +-------------------+-------------------+---------+--------+-------------+

  -------------------------------------------
  Batch: 1
  -------------------------------------------
  +------------+----------+----+--------+-------------+
  |window_start|window_end|city|avg_temp|reading_count|
  +------------+----------+----+--------+-------------+
  +------------+----------+----+--------+-------------+
  ```

---

## Question 4 — Kafka Connect Configuration Overview
- **Config File:** [q4_connect.properties](q4_connect.properties) (reads `/tmp/sensor_input.txt`, publishes to `sensor-events`, attaches `InsertField$Value` SMT to add `ingest_source=kafka-connect-file`).
- **How Source Connectors, Sink Connectors, and SMTs Work Together:**
  In Kafka Connect, **Source Connectors** ingest data from external systems (such as `/tmp/sensor_input.txt`, databases, or APIs) and publish those records into Kafka topics like `sensor-events`. **Single Message Transforms (SMTs)** sit inline in the Connect pipeline to perform lightweight, per-record modifications—such as adding metadata via `InsertField` or routing topics via `TimestampRouter`—before data is written to Kafka or delivered downstream. **Sink Connectors** then subscribe to those Kafka topics and export the transformed records to target systems such as databases, data lakes, or search indexes without requiring custom producer/consumer code.
