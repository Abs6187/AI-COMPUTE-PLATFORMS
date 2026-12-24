"""
This script produces order record (event) to a kafka topic continuosly.
The record is in JSON format.
FYI: Other formats of a kafka record include "avro", "protobuf"
"""

import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer


cities = ["Bengaluru", "Delhi", "Hyderabad", "Chennai", "Kolkata"]
categories = ["Electornics", "Books", "Clothing", "Grocery"]

producer = KafkaProducer(
    bootstrap_servers=["localhost:9092"],
    acks="all",
    retries=3,
    value_serializer=lambda v:json.dumps(v).encode("utf-8")
)

print("Producing order events to 'orders-stream' topic... (Press CTRL+C to stop)")
order_id = 1
try:
    while True:
        event = {
            "order_id": order_id,
            "city": random.choice(cities),
            "category": random.choice(categories),
            "amount": round(random.uniform(1000, 100_000)),
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        }
        producer.send("orders-stream", value=event)
        print(f"Sent: {event}")
        time.sleep(random.uniform(.5, 2)) # .5s to 2s
        order_id += 1
except KeyboardInterrupt:
    producer.flush()
    producer.close()
    print()
    print("User requested to abort")
    print("Producer flushed and closed")