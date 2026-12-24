import json
import os

from kafka import KafkaConsumer


def safe_json_deserializer(raw_bytes):
    if raw_bytes is None:
        return None
    text = raw_bytes.decode("utf-8", errors="replace")
    try:
        return json.loads(text)
    except json.JSONDecodeError:
        return text


def main():
    bootstrap_servers = ["localhost:9092", "localhost:9094", "localhost:9096"]
    topic = "sensor-events"
    group_id = "sensor-group-1"
    timeout_ms = int(os.getenv("CONSUMER_TIMEOUT_MS", "5000"))

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        consumer_timeout_ms=timeout_ms,
        value_deserializer=safe_json_deserializer,
    )

    print(f"Listening on '{topic}' (group_id='{group_id}')...")
    count = 0
    try:
        for msg in consumer:
            count += 1
            print(
                f"partition={msg.partition} offset={msg.offset} | value={msg.value}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        print(f"Consumer closed after reading {count} messages.")


if __name__ == "__main__":
    main()
