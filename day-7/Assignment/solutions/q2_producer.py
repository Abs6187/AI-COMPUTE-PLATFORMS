from datetime import datetime, timezone
import json
import random
import time

from kafka import KafkaProducer


def main():
    bootstrap_servers = ["localhost:9092", "localhost:9094", "localhost:9096"]
    topic = "sensor-events"
    cities = ["Bengaluru", "Pune", "Mumbai", "Delhi", "Hyderabad"]

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks="all",
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    for i in range(1, 11):
        sensor_id = f"SENS-{i:03d}"
        reading = {
            "sensor_id": sensor_id,
            "temperature": round(random.uniform(26.0, 42.0), 2),
            "city": random.choice(cities),
            "event_time": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        }
        future = producer.send(topic, key=sensor_id, value=reading)
        metadata = future.get(timeout=10)
        print(
            f"[{i:02d}/10] Sent to partition={metadata.partition} "
            f"offset={metadata.offset} | {reading}"
        )
        time.sleep(0.2)

    producer.flush()
    producer.close()
    print("Q2 Producer finished sending 10 sensor readings.")


if __name__ == "__main__":
    main()
