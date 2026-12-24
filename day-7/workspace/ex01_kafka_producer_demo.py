import json
from kafka import KafkaProducer


def main():
    producer = KafkaProducer(
        bootstrap_servers=["localhost:9092"],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    topic = "new-orders"
    order = {
        "order_id": "ORD-003",
        "customer_id": "VNDKMR",
        "order_amount": 4500,
        "order_date": "2026-12-23",
    }

    future = producer.send(topic, value=order)
    metadata = future.get(timeout=10)
    print(
        f"Sent to topic={metadata.topic} "
        f"partition={metadata.partition} "
        f"offset={metadata.offset} | value={json.dumps(order)}"
    )

    producer.flush()
    producer.close()
    print("Producer finished successfully.")


if __name__ == "__main__":
    main()
