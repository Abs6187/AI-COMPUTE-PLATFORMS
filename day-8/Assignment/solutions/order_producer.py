from datetime import datetime, timezone
import json
import os
import random
import time

from kafka import KafkaProducer


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092").split(",")
    topic = "raw-orders"
    cities = ["Bengaluru", "Pune", "Mumbai", "Delhi", "Hyderabad"]
    product_ids = list(range(101, 110))
    customer_ids = list(range(1, 7))

    producer = KafkaProducer(
        bootstrap_servers=bootstrap,
        acks="all",
        retries=3,
        key_serializer=lambda k: str(k).encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Publishing live orders to '{topic}' via {bootstrap} (Ctrl+C to stop)...")
    order_id = 1001
    try:
        while True:
            event = {
                "order_id": order_id,
                "customer_id": random.choice(customer_ids),
                "product_id": random.choice(product_ids),
                "city": random.choice(cities),
                "quantity": random.randint(1, 5),
                "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
            }
            future = producer.send(topic, key=order_id, value=event)
            meta = future.get(timeout=10)
            print(
                f"Sent order_id={order_id} partition={meta.partition} "
                f"offset={meta.offset} | {event}"
            )
            order_id += 1
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopping order producer...")
    finally:
        producer.flush()
        producer.close()
        print("Order producer closed.")


if __name__ == "__main__":
    main()
