import json
from kafka import KafkaConsumer


consumer = KafkaConsumer(
    "new-order",
    bootstrap_servers=["10.221.3.246:9092"],
    group_id="cg-1",
    enable_auto_commit=True,
    value_deserializer=lambda s:json.loads(s.decode("utf-8"))
)

print("Waiting for new messages from the kafka cluster...")
for message in consumer:
    print(
        f"Partition={message.partition}, offset={message.offset}"
        f" - {message}"
    )