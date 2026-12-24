import json
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"],
    acks="all",
    value_serializer=lambda v:json.dumps(v).encode("utf-8")
)

message = {
    "order_id": "ORD-003",
    "customer_id": "VNDKMR",
    "order_amount": 45000,
    "order_date": "2026-12-23"
}

meta = producer.send(topic="new-order", value=message).get()
print(
    f"Message sent to topic '{meta.topic}'\n"
    f"Partition = {meta.partition}\n"
    f"Offset = {meta.offset}"
)

producer.close()