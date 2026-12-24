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
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    topic = "new-orders"
    group_id = "orders-consumer-group"

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        group_id=group_id,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        value_deserializer=safe_json_deserializer,
    )

    print(f"Listening on topic='{topic}' | group_id='{group_id}' | bootstrap='{bootstrap}' (Ctrl+C to stop)...")
    try:
        for msg in consumer:
            key = msg.key.decode("utf-8", errors="replace") if msg.key else None
            print(
                f"partition={msg.partition} offset={msg.offset} "
                f"key={key} | value={msg.value}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    main()
