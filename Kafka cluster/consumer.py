
import json
import time

from kafka import KafkaConsumer

BOOTSTRAP_SERVERS = [
    "localhost:19092",
    "localhost:19093",
    "localhost:19094",
]
TOPIC = "gis-leakage-events"
CONSUMER_GROUP = "gis-leakage-monitor"
INTERVAL_SECONDS = 0.5


def main():
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=CONSUMER_GROUP,
        key_deserializer=lambda key: key.decode("utf-8") if key else None,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        max_poll_records=1,
    )

    processed = 0
    print(f"Listening to topic: {TOPIC}")
    print(f"Consumer group: {CONSUMER_GROUP}")
    print(f"Processing interval: {INTERVAL_SECONDS}s")
    print("Press Ctrl+C to stop.\n")

    try:
        while True:
            # Wait up to 0.5 seconds for a message; fetch at most one.
            records = consumer.poll(timeout_ms=500, max_records=1)

            for _topic_partition, messages in records.items():
                for message in messages:
                    event = message.value
                    processed += 1

                    print(
                        f"[CONSUMED] count={processed} "
                        f"partition={message.partition} "
                        f"offset={message.offset} "
                        f"key={message.key} "
                        f"leakage={event.get('Leakage_Flag')} "
                        f"location=({event.get('Latitude')}, "
                        f"{event.get('Longitude')})"
                    )

                    # Commit only after processing the record.
                    consumer.commit()

                    # Keep the processing rate to approximately 2 records/sec.
                    time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()
        print(f"Consumer closed. Processed {processed} records.")


if __name__ == "__main__":
    main()
