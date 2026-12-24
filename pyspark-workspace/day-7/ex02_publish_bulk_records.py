import json
from kafka import KafkaProducer
import random
from datetime import datetime, timezone
# import time


producer = KafkaProducer(
    bootstrap_servers=["localhost:9092", "localhost:9094", "localhost:9096"],
    acks="all",
    value_serializer=lambda v:json.dumps(v).encode("utf-8")
)

customer_ids = ["VNDKMR", "SHMSNDR", "NVNKMR", "RMSHR", "SRJSNGH"]

for order_id in range(1, 51):
    rec = {
        "order_id": order_id,
        "customer_id": random.choice(customer_ids),
        "order_amount": round(random.uniform(1500, 25000)),
        "order_date": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
    }
    producer.send("new-order", value=rec)
    # time.sleep(1)
    print(f"sending record - {rec}")

producer.flush()
producer.close()