import json
import statistics
from collections import deque

import psycopg2
from confluent_kafka import Consumer, Producer

from db import create_tables, get_connection
from settings import ALERTS_TOPIC, KAFKA_SERVER, TRIPS_TOPIC

GROUP_ID = "fare-anomaly-detector"
WINDOW_SIZE = 200
MIN_TRIPS = 30
Z_LIMIT = 3.0

INSERT_ALERT = """
INSERT INTO fare_alerts (
    trip_id, event_time, pickup_borough, pickup_zone, dropoff_zone,
    trip_distance, total_amount, recent_average, recent_std, z_score
)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (trip_id) DO NOTHING
"""


def alert_values(alert):
    # Putting the alert fields in the same order as the table columns
    return (
        alert["trip_id"],
        alert["event_time"],
        alert["pickup_borough"],
        alert["pickup_zone"],
        alert["dropoff_zone"],
        alert["trip_distance"],
        alert["total_amount"],
        alert["recent_average"],
        alert["recent_std"],
        alert["z_score"],
    )


def main():
    create_tables()
    connection = get_connection()
    alert_producer = Producer({"bootstrap.servers": KAFKA_SERVER})

    consumer = Consumer({
        "bootstrap.servers": KAFKA_SERVER,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([TRIPS_TOPIC])

    # The last 200 total amounts seen for each pickup borough
    recent_totals = {}
    checked = 0
    alerts = 0
    print(f"Consumer group {GROUP_ID} is looking for unusually high fares. Press Ctrl+C to stop.")

    try:
        while True:
            message = consumer.poll(1.0)
            if message is None:
                continue
            if message.error():
                print(f"Kafka error: {message.error()}")
                continue

            trip = json.loads(message.value())
            borough = trip["pickup_borough"]
            amount = trip["total_amount"]

            if borough not in recent_totals:
                recent_totals[borough] = deque(maxlen=WINDOW_SIZE)
            history = recent_totals[borough]

            # Comparing this trip with the recent trips from the same borough
            if len(history) >= MIN_TRIPS:
                average = statistics.mean(history)
                std = statistics.stdev(history)
                if std > 0:
                    z_score = (amount - average) / std
                    if z_score >= Z_LIMIT:
                        alert = {
                            "trip_id": trip["trip_id"],
                            "event_time": trip["event_time"],
                            "pickup_borough": borough,
                            "pickup_zone": trip["pickup_zone"],
                            "dropoff_zone": trip["dropoff_zone"],
                            "trip_distance": trip["trip_distance"],
                            "total_amount": amount,
                            "recent_average": round(average, 2),
                            "recent_std": round(std, 2),
                            "z_score": round(z_score, 2),
                        }

                        # Saving the alert, and reconnecting once if the database dropped the connection
                        try:
                            cursor = connection.cursor()
                            cursor.execute(INSERT_ALERT, alert_values(alert))
                            cursor.close()
                        except psycopg2.OperationalError:
                            print("Database connection lost, reconnecting")
                            connection = get_connection()
                            cursor = connection.cursor()
                            cursor.execute(INSERT_ALERT, alert_values(alert))
                            cursor.close()

                        # Sending the alert to its own topic
                        alert_producer.produce(ALERTS_TOPIC, key=borough, value=json.dumps(alert))
                        alert_producer.poll(0)
                        alerts += 1
                        print(f"ALERT: {borough} trip of ${amount:.2f} (recent average ${average:.2f}, z = {z_score:.1f})")

            history.append(amount)
            checked += 1
            if checked % 50 == 0:
                print(f"Checked {checked} trips, {alerts} alerts so far")
    except KeyboardInterrupt:
        print("Stopping the anomaly detector")
    finally:
        consumer.close()
        alert_producer.flush()
        connection.close()


if __name__ == "__main__":
    main()
