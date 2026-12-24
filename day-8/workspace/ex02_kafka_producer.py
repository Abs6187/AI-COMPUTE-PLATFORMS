"""
Ex02 - Kafka Producer for Order Events (with Theory in Comments)
=================================================================

THEORY OVERVIEW:
1. Producer & Broker Discovery (`bootstrap_servers`):
   - A KafkaProducer connects to one or more seed brokers (e.g., localhost:9092)
     to fetch cluster metadata (topics, partitions, and current partition leaders).
   - It then routes each record directly to the leader broker of the target partition.

2. Serialization (`key_serializer`, `value_serializer`):
   - Kafka brokers store raw byte arrays (not Python dicts or strings).
   - `key_serializer` encodes the message key (e.g., `order_id` or `customer_id`)
     into UTF-8 bytes. Kafka hashes the key (murmur2) so all events with the
     same key land in the SAME partition, preserving per-key ordering.
   - `value_serializer` converts the Python dict into a JSON string and UTF-8 bytes
     matching the downstream Spark Structured Streaming schema:
     (order_id, city, category, amount, event_time).

3. Delivery Semantics & Durability (`acks` & `retries`):
   - `acks=0`     : Fire-and-forget; fastest, but messages can be lost (at-most-once).
   - `acks=1`     : Leader writes to its local log and responds; fast, but data loss
                    is possible if the leader crashes before followers replicate.
   - `acks="all"` : Leader waits until all In-Sync Replicas (ISR) acknowledge the
                    write; strongest durability against broker failure.

4. Asynchronous Batching & Flushing (`send()`, `future.get()`, `flush()`):
   - `producer.send()` is asynchronous: records are buffered in memory (`linger_ms`,
     `batch_size`) and sent in batches for high throughput.
   - Calling `future.get(timeout=10)` blocks for the broker's RecordMetadata
     (topic, partition, offset) — useful for synchronous verification.
   - Always call `producer.flush()` and `producer.close()` before exiting so no
     buffered records are dropped.
"""

from datetime import datetime, timezone
import json
import os
import random
import time

from kafka import KafkaProducer


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "new-orders"
    cities = ["Bengaluru", "Pune", "Mumbai", "Delhi", "Hyderabad"]
    categories = ["Electronics", "Grocery", "Fashion", "Home", "Books"]

    # Configure producer with UTF-8 key/JSON-value serializers and full ISR durability
    producer = KafkaProducer(
        bootstrap_servers=[bootstrap],
        acks="all",
        retries=3,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Publishing live order events to '{topic}' via '{bootstrap}' (Ctrl+C to stop)...")
    seq = 1
    try:
        while seq <= 10:
            order_id = f"ORD-{200 + seq:03d}"
            order_event = {
                "order_id": order_id,
                "city": random.choice(cities),
                "category": random.choice(categories),
                "amount": round(random.uniform(500.0, 25000.0), 2),
                "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }

            # Async send -> FutureRecordMetadata; .get() confirms partition & offset
            future = producer.send(topic, key=order_id, value=order_event)
            metadata = future.get(timeout=10)

            print(
                f"[{seq:02d}/10] topic={metadata.topic} partition={metadata.partition} "
                f"offset={metadata.offset} | {order_event}"
            )
            seq += 1
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nInterrupted by user.")
    finally:
        # Drain any buffered records and release network/thread resources
        producer.flush()
        producer.close()
        print("Producer flushed and closed.")


if __name__ == "__main__":
    main()
