# NYC Taxi Trips: Real-Time Streaming with Apache Kafka

**Live dashboard:** https://mbaqir-nyc-taxi-stream.streamlit.app/

A real-time data pipeline that replays real New York City taxi trips through Apache Kafka. Each trip is stored in PostgreSQL, summarized minute by minute, checked for unusually high fares and shown on a Streamlit dashboard that refreshes every 5 seconds.

![Live dashboard](screenshots/dashboard_live.png)

## Story

A taxi operator in New York wants to know what is happening on the road right now. Which boroughs are busy this minute? Is the average fare in Queens going up? Did a trip just cost far more than the trips around it? A report the next morning cannot answer these questions in time. This project answers them as the trips happen. Every trip becomes an event in Kafka, and three independent consumers store it, summarize it and check it for anomalies within a few seconds.

## Data source

The events are real yellow taxi trips from January 2019, published by the NYC Taxi and Limousine Commission (TLC). I had used the same 2019 dataset in an earlier batch project with PySpark. Here it is used as a live stream instead.

This is a real, replayed source. `make_sample.py` reads the January 2019 Parquet file, keeps realistic trips (positive fare, 1 to 6 passengers, 1 to 180 minutes long, at most 100 miles), adds borough and zone names from the TLC zone lookup table, and saves the first 30,000 trips in pickup order to `data/taxi_trips_sample.csv`. These are the first trips of New Year's Day 2019, starting just after midnight. The producer sends them one by one, about two per second with a small random gap, as if each trip were happening now. 30,000 trips last about four hours. When the file ends, the producer starts it again with new trip ids, so the stream never stops by itself.

Most trips in the sample start in Manhattan (27,882 of 30,000), followed by Brooklyn (1,158), Queens (859) and the Bronx (101). This matches the real pattern of yellow taxi pickups in New York.

Each event has 14 fields.

| Field | Type | Example |
|---|---|---|
| `trip_id` (unique id) | text | `JAN19-000123-R1` |
| `event_time` (timestamp) | timestamp with time zone | `2026-12-07 22:43:42+00:00` |
| `original_pickup_time` | timestamp | `2019-01-01 00:00:01` |
| `pickup_borough` (category) | text | `Manhattan` |
| `pickup_zone` | text | `Yorkville West` |
| `dropoff_borough` | text | `Queens` |
| `dropoff_zone` | text | `JFK Airport` |
| `passenger_count` | integer | `1` |
| `trip_distance` (numeric, miles) | number | `2.4` |
| `trip_minutes` | number | `11.5` |
| `payment_type` (category) | text | `Credit card` |
| `fare_amount` (numeric, dollars) | number | `10.5` |
| `tip_amount` | number | `2.36` |
| `total_amount` | number | `14.16` |

`event_time` is the moment the producer sends the trip, and `original_pickup_time` keeps the real 2019 pickup time.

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

Kafka, Kafka UI and the Python scripts run on my laptop, with Kafka in Docker. The database is PostgreSQL hosted on Supabase, so the dashboard on Streamlit Community Cloud can read it from anywhere. For a fully local run, `docker-compose.yml` also starts a PostgreSQL container, and the default settings in `.env.example` point to it.

### Kafka design

The producer writes every trip to the topic `nyc-taxi-trips`, which has 3 partitions. A second topic, `nyc-taxi-fare-alerts`, receives the trips that the anomaly detector flags.

The message key is the pickup borough, because all trips from one borough then go to the same partition and stay in time order, which the per-borough minute totals and the per-borough fare check depend on.

Each consumer has its own consumer group (`trip-storage`, `trip-minute-stats` and `fare-anomaly-detector`). Every group receives every trip and keeps its own position in the topic, so one consumer can stop or restart without affecting the other two. When a consumer restarts, it carries on from where its group stopped.

### Database tables

| Table | One row per | Written by |
|---|---|---|
| `taxi_trips` | trip, with one column for each event field | `consumer.py` |
| `borough_minute_stats` | minute and pickup borough, with trip count, total fare, total revenue and average fare | `processor.py` |
| `fare_alerts` | flagged trip, with the recent average and the z-score | `anomaly_detector.py` |

The full table definitions are in `schema.sql`. The consumers create the tables on their first run.

### Stream processing

`processor.py` reads the trips as they arrive. It rounds each trip's event time down to the start of its minute and adds the trip to the row for that minute and borough in `borough_minute_stats`. The trip count, total fare and total revenue grow with each trip, and the average fare is recalculated in the same database statement. The two per-minute charts on the dashboard read from this table.

### Additional functionality: anomaly detection

`anomaly_detector.py` flags trips with an unusually high total amount. For each pickup borough, it keeps the last 200 total amounts in memory. Once a borough has at least 30 trips, each new trip is compared with that history using a z-score, which is the number of standard deviations the trip is above the recent average. A trip with a z-score of 3 or more is saved to `fare_alerts` and sent to the `nyc-taxi-fare-alerts` topic. The history moves with the stream, so a trip is judged against the most recent trips from its own borough, not against a fixed limit.

## Results

I ran the full pipeline for about 40 minutes, starting at 22:43 UTC on 7 December 2026. At 23:17 UTC the dashboard showed these numbers.

| Measure | Value |
|---|---|
| Trips stored | 3,856 |
| Total revenue | $61,812 |
| Average fare | $12.87 |
| Average tip on card payments | 23.0% of the fare |
| High-fare alerts | 68 |

A few minutes later, Kafka UI showed 4,200 messages in `nyc-taxi-trips` and 72 in `nyc-taxi-fare-alerts`, and the `taxi_trips` table in Supabase held 4,536 rows. All three consumer groups were stable, with a lag of only 5 to 10 messages. Each consumer was keeping up with the producer, a few seconds behind at most.

![Per-minute charts](screenshots/dashboard_charts_2.png)

The per-minute charts show a steady stream. Manhattan had about 105 to 120 trips per minute, while Queens, Brooklyn and the Bronx had fewer than 10 each. Manhattan's average fare stayed close to $12 every minute. Queens had the highest and most changeable average fare, often $30 to $60, because the Queens zones include JFK and LaGuardia airports, and trips that start there are long. The last point on each line is lower because that minute was still in progress when the screenshot was taken.

![All trips charts](screenshots/dashboard_charts_1.png)

Across all stored trips, Manhattan brought in most of the revenue. About 62% of trips were paid by credit card and most of the rest in cash. The busiest pickup zones were Midtown Center, East Village and Clinton East.

### Anomaly detection results

![Fare alerts](screenshots/dashboard_alerts_1.png)

Most flagged trips were long rides from Manhattan to the outer boroughs. For example, a 22-mile trip from Lincoln Square East to Manhattan Beach cost $66.30, when the recent Manhattan average was $13.92 (z-score 7.66). In Brooklyn, a 22.94-mile trip from Park Slope to Rockaway Park cost $87.96, against a recent average of $18.58 (z-score 5.24). These are real but rare trips, and an operator might want to know about them as they happen.

The detector also flagged some very short trips with high totals, such as a 0.11-mile trip from Union Square to Flatiron that cost $60.30 (z-score 4.81). A total like that for a trip of a few blocks may point to a recording error or a negotiated fare, which is the kind of record worth checking.

The method has limits. It compares only the total amount, so a long airport trip and a suspicious short trip get the same kind of alert. Comparing the fare per mile, or the fare against the fare expected for the trip's distance, would separate the two cases. It also needs 30 trips from a borough before it can judge, so boroughs with few pickups, such as the Bronx, are checked only later in the stream.

### Problems found while running it

Two problems showed up during the first run, and both are fixed in the code.

1. When the three consumers started at the same moment, they all tried to create the tables at once, and two of them stopped with a "duplicate key" error from PostgreSQL. `db.py` now catches this error and carries on, because the tables exist by then.
2. The database is in Oregon and the consumers ran in Lahore, so each insert took about a third of a second. Saving one trip at a time, the consumer could store only about one trip per second while the producer sent two, and the dashboard fell several minutes behind. The consumer and the processor now read up to 200 trips at a time and save each batch in one database statement. After this change, the lag stayed below 10 messages.

## Pipeline running

| Kafka topics | Consumer groups |
|---|---|
| ![Kafka topics](screenshots/kafka_topics.png) | ![Consumer groups](screenshots/kafka_consumer_groups.png) |

| Producer output | Rows in Supabase |
|---|---|
| ![Producer running](screenshots/terminals_running.png) | ![Supabase taxi_trips table](screenshots/supabase_tables.png) |

## Project files

| File | What it does |
|---|---|
| `docker-compose.yml` | Starts Kafka, Kafka UI (port 8080) and a local PostgreSQL (port 5433) |
| `make_sample.py` | Builds the sample file from the 2019 Parquet file (run once) |
| `data/taxi_trips_sample.csv` | The 30,000 trips the producer replays |
| `producer.py` | Creates both topics and sends trips to Kafka |
| `consumer.py` | Saves every trip to `taxi_trips` |
| `processor.py` | Updates the per-minute totals in `borough_minute_stats` |
| `anomaly_detector.py` | Flags unusually high fares |
| `dashboard.py` | The Streamlit dashboard |
| `schema.sql` | Table definitions |
| `db.py`, `settings.py` | Database connection and settings |
| `.env.example` | Example settings, copied to `.env` |
| `.github/workflows/keep_database_awake.yml` | Reads the database every 3 days so the free Supabase project is not paused |

## How to run it

You need Docker Desktop and Python 3.10 or newer.

1. Clone the repository and install the packages in a virtual environment.
   ```bash
   git clone https://github.com/mbaqirdilawari/nyc-taxi-kafka-stream.git
   cd nyc-taxi-kafka-stream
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
4. Start each part in its own terminal tab. In each new tab, go to the project folder and run `source .venv/bin/activate` first.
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
5. Open the dashboard. It appears at http://localhost:8501.
   ```bash
   streamlit run dashboard.py
   ```
6. To watch the topics and consumer groups, open Kafka UI at http://localhost:8080.

Press Ctrl+C in each tab to stop a script, and run `docker compose down` to stop the containers.

The sample file is already in the repository. To rebuild it, download `yellow_tripdata_2019-01.parquet` and `taxi_zone_lookup.csv` from the NYC TLC trip record data page into `~/spark-data/a12/trips/` and `~/spark-data/a12/`, then run `python make_sample.py`.

### Using Supabase for the online dashboard

To make the dashboard public, the database has to be reachable from the internet. I created a Supabase project, copied its Session pooler connection string into `.env` as `DATABASE_URL`, and added the same value as a secret named `DATABASE_URL` in the Streamlit Community Cloud app settings. The password stays in `.env` and in the Streamlit secrets. `.env` is listed in `.gitignore`, so it is never committed.

Supabase pauses free projects after a week without database activity, which would stop the online dashboard. A GitHub Actions job in `.github/workflows/keep_database_awake.yml` counts the rows in `taxi_trips` every 3 days to keep the project active. It reads the connection string from a repository secret named `DATABASE_URL`.
