import csv
import json
import random
import time
from datetime import datetime, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from settings import ALERTS_TOPIC, DATA_FILE, KAFKA_SERVER, SECONDS_BETWEEN_TRIPS, TRIPS_TOPIC


def create_topics():
    # Creating both topics with 3 partitions if they are missing
    admin = AdminClient({"bootstrap.servers": KAFKA_SERVER})
    existing_topics = admin.list_topics(timeout=10).topics
    new_topics = []
    for name in [TRIPS_TOPIC, ALERTS_TOPIC]:
        if name not in existing_topics:
            new_topics.append(NewTopic(name, num_partitions=3, replication_factor=1))
    if new_topics:
        results = admin.create_topics(new_topics)
        for name, result in results.items():
            result.result()
            print(f"Created topic {name}")


def delivery_report(error, message):
    # Printing a message only if Kafka did not receive the trip
    if error is not None:
        print(f"Delivery failed: {error}")


def make_event(row, round_number):
    # Turning one row of the file into a trip event happening now
    return {
        "trip_id": f"{row['trip_id']}-R{round_number}",
        "event_time": datetime.now(timezone.utc).isoformat(),
        "original_pickup_time": row["pickup_time"],
        "pickup_borough": row["pickup_borough"],
        "pickup_zone": row["pickup_zone"],
        "dropoff_borough": row["dropoff_borough"],
        "dropoff_zone": row["dropoff_zone"],
        "passenger_count": int(row["passenger_count"]),
        "trip_distance": float(row["trip_distance"]),
        "trip_minutes": float(row["trip_minutes"]),
        "payment_type": row["payment_type"],
        "fare_amount": float(row["fare_amount"]),
        "tip_amount": float(row["tip_amount"]),
        "total_amount": float(row["total_amount"]),
    }


def main():
    create_topics()
    producer = Producer({"bootstrap.servers": KAFKA_SERVER})
    round_number = 1
    sent = 0
    print(f"Sending trips to topic {TRIPS_TOPIC}. Press Ctrl+C to stop.")

    try:
        while True:
            # Replaying the file from the top whenever it ends
            with open(DATA_FILE, newline="") as file:
                for row in csv.DictReader(file):
                    event = make_event(row, round_number)
                    producer.produce(
                        TRIPS_TOPIC,
                        key=event["pickup_borough"],
                        value=json.dumps(event),
                        callback=delivery_report,
                    )
                    producer.poll(0)
                    sent += 1
                    if sent % 20 == 0:
                        print(f"Sent {sent} trips. Latest: {event['pickup_borough']}, ${event['total_amount']:.2f}")

                    # Waiting a little, with some variation like real traffic
                    time.sleep(SECONDS_BETWEEN_TRIPS * random.uniform(0.5, 1.5))
            round_number += 1
    except KeyboardInterrupt:
        print("Stopping the producer")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()
