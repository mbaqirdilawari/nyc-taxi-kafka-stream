# NYC Taxi Trips: Real-Time Streaming with Apache Kafka

**Live dashboard:** the link will be added here after deployment.

## Story

A taxi company wants to see what is happening on the road right now, not in a report the next morning. Which boroughs are busy this minute? Is the average fare going up? Did a trip just cost far more than usual? This project answers those questions with a real-time pipeline. Every taxi trip is sent as an event through Apache Kafka, stored in PostgreSQL, summarized minute by minute and shown on a Streamlit dashboard that refreshes by itself.

## Data source

The events are real New York City yellow taxi trips from January 2019, published by the NYC Taxi and Limousine Commission. I used the same 2019 dataset in an earlier batch project with PySpark. Here it is used in a different way, as a live stream.

This is a "real and replayed" source. `make_sample.py` takes the first 30,000 clean trips of January 2019, adds borough and zone names from the taxi zone lookup table, and saves them to `data/taxi_trips_sample.csv`. The producer then sends the file row by row, about two trips per second, as if each trip were happening now. 30,000 trips last about four hours. When the file ends, the producer starts it again with new trip ids, so the stream never stops by itself.

Each event has 14 fields.

| Field | Type | Example |
|---|---|---|
| `trip_id` (unique id) | text | `JAN19-000123-R1` |
| `event_time` (timestamp) | timestamp | `2026-12-08T03:15:02+00:00` |
| `original_pickup_time` | timestamp | `2019-01-01 00:21:40` |
| `pickup_borough` (category) | text | `Manhattan` |
| `pickup_zone` | text | `Upper East Side North` |
| `dropoff_borough` | text | `Queens` |
| `dropoff_zone` | text | `JFK Airport` |
| `passenger_count` | integer | `1` |
| `trip_distance` (numeric, miles) | number | `2.4` |
| `trip_minutes` | number | `11.5` |
| `payment_type` (category) | text | `Credit card` |
| `fare_amount` (numeric, dollars) | number | `10.5` |
| `tip_amount` | number | `2.36` |
| `total_amount` | number | `14.16` |

`event_time` is the moment the producer sends the trip. `original_pickup_time` keeps the real 2019 pickup time.

## System architecture

```mermaid
flowchart LR
    A["Taxi trips file<br/>data/taxi_trips_sample.csv"] --> B["producer.py"]
    B -->|"key = pickup borough"| C[("Kafka topic<br/>nyc-taxi-trips<br/>3 partitions")]
    C --> D["consumer.py<br/>group: trip-storage"]
    C --> E["processor.py<br/>group: trip-minute-stats"]
    C --> F["anomaly_detector.py<br/>group: fare-anomaly-detector"]
    D --> G[("PostgreSQL<br/>taxi_trips")]
    E --> H[("PostgreSQL<br/>borough_minute_stats")]
    F --> I[("PostgreSQL<br/>fare_alerts")]
    F --> J[("Kafka topic<br/>nyc-taxi-fare-alerts")]
    G --> K["Streamlit dashboard<br/>refreshes every 5 seconds"]
    H --> K
    I --> K
```

Kafka runs in Docker on my laptop. The database is PostgreSQL on Supabase, so the dashboard on Streamlit Community Cloud can read it from anywhere. For a fully local run, `docker-compose.yml` also starts a PostgreSQL container.

### Kafka design

- **Topic.** `nyc-taxi-trips` holds every trip, in 3 partitions. A second topic, `nyc-taxi-fare-alerts`, holds the trips flagged as unusually expensive.
- **Message key.** The key is the pickup borough, so all trips from one borough go to the same partition and stay in time order, which the per-borough minute totals and the per-borough fare check rely on.
- **Consumer groups.** Each consumer has its own group, so each one receives every trip and keeps its own place in the topic. Stopping the dashboard tables or the anomaly detector does not affect the others.

### Database tables

- `taxi_trips` has one column per event field and one row per trip.
- `borough_minute_stats` is the derived table. It has one row per minute and pickup borough, with the trip count, total fare, total revenue and average fare.
- `fare_alerts` stores each flagged trip with the recent average and its z-score.

### Stream processing

`processor.py` reads every trip as it arrives, rounds its event time down to the minute, and adds the trip to that minute's row for its borough in `borough_minute_stats`. It updates the trip count, the totals and the average fare in the same statement. The dashboard draws its two per-minute charts from this table.

### Additional functionality: anomaly detection

`anomaly_detector.py` looks for trips with an unusually high total amount. For each pickup borough, it remembers the last 200 total amounts. Once a borough has at least 30 trips, each new trip is compared with that history. If its total is 3 or more standard deviations above the recent average (z-score of 3 or higher), the trip is saved to `fare_alerts` and sent to the `nyc-taxi-fare-alerts` topic. The history moves with the stream, so "unusual" always means unusual compared with the most recent trips.

## Project files

| File | What it does |
|---|---|
| `docker-compose.yml` | Starts Kafka, Kafka UI (port 8080) and a local PostgreSQL |
| `make_sample.py` | Builds the sample file from the 2019 Parquet file (run once) |
| `data/taxi_trips_sample.csv` | The 30,000 trips the producer replays |
| `producer.py` | Creates the topics and sends trips to Kafka |
| `consumer.py` | Saves every trip to `taxi_trips` |
| `processor.py` | Updates the per-minute totals in `borough_minute_stats` |
| `anomaly_detector.py` | Flags unusually high fares |
| `dashboard.py` | The Streamlit dashboard |
| `schema.sql`, `db.py`, `settings.py` | Table definitions, database connection and settings |

## How to run it

You need Docker Desktop and Python 3.10 or newer.

1. Clone the repository and create a virtual environment.
   ```bash
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. Copy the settings file. The default settings use the local PostgreSQL container.
   ```bash
   cp .env.example .env
   ```
3. Start Kafka, Kafka UI and PostgreSQL.
   ```bash
   docker compose up -d
   ```
4. Start each part in its own terminal window (with the virtual environment active in each).
   ```bash
   python producer.py
   ```
   ```bash
   python consumer.py
   ```
   ```bash
   python processor.py
   ```
   ```bash
   python anomaly_detector.py
   ```
   The consumers create the tables on their first run.
5. Open the dashboard.
   ```bash
   streamlit run dashboard.py
   ```
6. Optional: watch the topics and consumer groups in Kafka UI at http://localhost:8080.

The sample file is already in the repository. To rebuild it from the original data, download `yellow_tripdata_2019-01.parquet` and `taxi_zone_lookup.csv` from the NYC TLC website into `~/spark-data/a12/` and run `python make_sample.py`.

### Using Supabase for the online dashboard

Put the Supabase **Session pooler** connection string in `.env` as `DATABASE_URL`, and add the same value as a secret named `DATABASE_URL` in the Streamlit Community Cloud app settings. The password stays in `.env` and in Streamlit secrets, never in the repository.

## Outcome

Results will be added after the full run.
