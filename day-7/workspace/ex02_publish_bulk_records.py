from datetime import date
import json
import os
import random
import time

from kafka import KafkaProducer


def main():
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "new-orders"
    customer_ids = ["VNDKMR", "SHMSND", "NVNKMR", "RMSHR", "SRJSNGH"]
    num_records = 25

    producer = KafkaProducer(
        bootstrap_servers=[bootstrap],
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    for i in range(1, num_records + 1):
        order_id = f"ORD-{100 + i:03d}"
        order = {
            "order_id": order_id,
            "customer_id": random.choice(customer_ids),
            "order_amount": round(random.uniform(500, 15000), 2),
            "order_date": date.today().isoformat(),
            
        }

        future = producer.send(topic, key=order_id, value=order)
        metadata = future.get(timeout=10)
        print(
            f"[{i:02d}/{num_records}] Sent key={order_id} "
            f"partition={metadata.partition} offset={metadata.offset} | {order}"
        )
        time.sleep(0.1)

    producer.flush()
    producer.close()
    print(f"Published {num_records} bulk records to '{topic}' successfully.")


if __name__ == "__main__":
    main()
