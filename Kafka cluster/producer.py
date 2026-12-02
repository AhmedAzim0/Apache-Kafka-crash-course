
import csv
import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

BOOTSTRAP_SERVERS = [
    "localhost:19092",
    "localhost:19093",
    "localhost:19094",
]
TOPIC = "gis-leakage-events"
INTERVAL_SECONDS = 0.5

CSV_PATH = (
    Path(sys.argv[1]).resolve()
    if len(sys.argv) > 1
    else Path(__file__).with_name("location_aware_gis_leakage_dataset.csv")
)

FLOAT_COLUMNS = {
    "Pressure", "Flow_Rate", "Temperature", "Vibration", "RPM",
    "Latitude", "Longitude",
}
INTEGER_COLUMNS = {"Operational_Hours", "Leakage_Flag"}


def convert_value(column, value):
    """Preserve numeric CSV fields as JSON numbers, not strings."""
    if value == "":
        return None
    if column in FLOAT_COLUMNS:
        return float(value)
    if column in INTEGER_COLUMNS:
        return int(value)
    return value


def main():
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"CSV file not found: {CSV_PATH}")

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=lambda key: key.encode("utf-8") if key else None,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=10,
        linger_ms=5,
    )

    sent = 0
    print(f"Sending rows from: {CSV_PATH}")
    print(f"Topic: {TOPIC} | Interval: {INTERVAL_SECONDS}s")
    print("Press Ctrl+C to stop.\n")

    try:
        with CSV_PATH.open("r", newline="", encoding="utf-8") as csv_file:
            reader = csv.DictReader(csv_file)

            for row_number, raw_row in enumerate(reader, start=1):
                record = {
                    column: convert_value(column, value)
                    for column, value in raw_row.items()
                }

                # Use Location_Code as the Kafka key so records for the same
                # location are routed to the same partition.
                message_key = record.get("Location_Code")

                try:
                    metadata = producer.send(
                        TOPIC,
                        key=message_key,
                        value=record,
                    ).get(timeout=10)
                except KafkaError:
                    print(f"[ERROR] Failed to send CSV row {row_number}")
                    raise

                sent += 1
                print(
                    f"[PRODUCED] row={row_number} "
                    f"partition={metadata.partition} "
                    f"offset={metadata.offset} "
                    f"location={message_key} "
                    f"leakage={record.get('Leakage_Flag')}"
                )

                time.sleep(INTERVAL_SECONDS)

    except KeyboardInterrupt:
        print("\nStopping producer...")
    finally:
        producer.flush()
        producer.close()
        print(f"Producer closed. Successfully sent {sent} records.")


if __name__ == "__main__":
    main()
