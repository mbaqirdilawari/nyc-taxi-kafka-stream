import json
from datetime import datetime

import psycopg2
from confluent_kafka import Consumer
from psycopg2.extras import execute_values

from db import create_tables, get_connection
from settings import KAFKA_SERVER, TRIPS_TOPIC

GROUP_ID = "trip-minute-stats"
BATCH_SIZE = 200

# Adding each batch to the running totals for its minute and borough
UPDATE_STATS = """
INSERT INTO borough_minute_stats (
    minute_start, pickup_borough, trip_count, total_fare, total_revenue, avg_fare
)
VALUES %s
ON CONFLICT (minute_start, pickup_borough) DO UPDATE SET
    trip_count = borough_minute_stats.trip_count + EXCLUDED.trip_count,
    total_fare = borough_minute_stats.total_fare + EXCLUDED.total_fare,
    total_revenue = borough_minute_stats.total_revenue + EXCLUDED.total_revenue,
    avg_fare = (borough_minute_stats.total_fare + EXCLUDED.total_fare)
        / (borough_minute_stats.trip_count + EXCLUDED.trip_count),
    updated_at = NOW()
"""


def minute_of(trip):
    # Rounding the event time down to the start of its minute
    event_time = datetime.fromisoformat(trip["event_time"])
    return event_time.replace(second=0, microsecond=0)


def batch_totals(trips):
    # Adding up trips, fares and revenue for each minute and borough in the batch
    totals = {}
    for trip in trips:
        key = (minute_of(trip), trip["pickup_borough"])
        if key not in totals:
            totals[key] = {"trips": 0, "fare": 0.0, "revenue": 0.0}
        totals[key]["trips"] += 1
        totals[key]["fare"] += trip["fare_amount"]
        totals[key]["revenue"] += trip["total_amount"]

    rows = []
    for (minute_start, borough), total in totals.items():
        avg_fare = total["fare"] / total["trips"]
        rows.append((minute_start, borough, total["trips"], total["fare"], total["revenue"], avg_fare))
    return rows


def save_totals(connection, rows):
    # Updating every minute and borough of the batch in one trip to the database
    cursor = connection.cursor()
    execute_values(cursor, UPDATE_STATS, rows)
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
    processed = 0
    print(f"Consumer group {GROUP_ID} is updating the borough_minute_stats table. Press Ctrl+C to stop.")

    try:
        while True:
            # Reading up to 200 trips at once, waiting at most 1 second
            messages = consumer.consume(num_messages=BATCH_SIZE, timeout=1.0)
            trips = []
            for message in messages:
                if message.error():
                    print(f"Kafka error: {message.error()}")
                    continue
                trips.append(json.loads(message.value()))

            if not trips:
                continue

            rows = batch_totals(trips)

            # Saving the totals, and reconnecting once if the database dropped the connection
            try:
                save_totals(connection, rows)
            except psycopg2.OperationalError:
                print("Database connection lost, reconnecting")
                connection = get_connection()
                save_totals(connection, rows)

            processed += len(trips)
            print(f"Updated minute totals for {len(trips)} new trips ({processed} in total)")
    except KeyboardInterrupt:
        print("Stopping the processor")
    finally:
        consumer.close()
        connection.close()


if __name__ == "__main__":
    main()
