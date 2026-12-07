import json

import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

from db import create_tables, get_connection
from settings import KAFKA_SERVER, TRIPS_TOPIC

GROUP_ID = "trip-storage"
BATCH_SIZE = 200

INSERT_TRIPS = """
INSERT INTO taxi_trips (
    trip_id, event_time, original_pickup_time, pickup_borough, pickup_zone,
    dropoff_borough, dropoff_zone, passenger_count, trip_distance, trip_minutes,
    payment_type, fare_amount, tip_amount, total_amount
)
VALUES %s
ON CONFLICT (trip_id) DO NOTHING
"""


def trip_values(trip):
    # Putting the trip fields in the same order as the table columns
    return (
        trip["trip_id"],
        trip["event_time"],
        trip["original_pickup_time"],
        trip["pickup_borough"],
        trip["pickup_zone"],
        trip["dropoff_borough"],
        trip["dropoff_zone"],
        trip["passenger_count"],
        trip["trip_distance"],
        trip["trip_minutes"],
        trip["payment_type"],
        trip["fare_amount"],
        trip["tip_amount"],
        trip["total_amount"],
    )


def save_trips(connection, rows):
    # Saving a whole batch of trips in one trip to the database
    cursor = connection.cursor()
    execute_values(cursor, INSERT_TRIPS, rows)
    cursor.close()


def main():
    create_tables()
    connection = get_connection()

    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TRIPS_TOPIC])
    stored = 0
    print(f"Consumer group {GROUP_ID} is saving trips to the taxi_trips table. Press Ctrl+C to stop.")

    try:
        while True:
            # Reading up to 200 trips at once, waiting at most 1 second
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            rows = []
            for message in messages:
                if message.error():
                    print(f"Kafka error: {message.error()}")
                    continue
                trip = json.loads(message.value())
                rows.append(trip_values(trip))

            if not rows:
                continue

            # Saving the batch, and reconnecting once if the database dropped the connection
            try:
                save_trips(connection, rows)
            except psycopg2.OperationalError:
                print("Database connection lost, reconnecting")
                connection = get_connection()
                save_trips(connection, rows)

            stored += len(rows)
            print(f"Stored {len(rows)} new trips ({stored} in total). Latest: {rows[-1][0]}")
    except KeyboardInterrupt:
        print("Stopping the consumer")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
