# NYC Taxi Trips: Real-Time Streaming with Apache Kafka

**Live dashboard:** https://mbaqir-nyc-taxi-stream.streamlit.app/

A real-time data pipeline that replays real New York City taxi trips through Apache Kafka. Each trip is stored in PostgreSQL, summarized minute by minute, checked for unusually high fares and shown on a Streamlit dashboard that refreshes every 5 seconds.

![Live dashboard](screenshots/dashboard_live.png)

## Contents

1. [Project at a glance](#1-project-at-a-glance)
2. [Story](#2-story)
3. [Data source](#3-data-source)
4. [System architecture](#4-system-architecture)
5. [Kafka design](#5-kafka-design)
6. [Database design](#6-database-design)
7. [Stream processing](#7-stream-processing)
8. [Extension: sequential modeling for anomaly detection](#8-extension-sequential-modeling-for-anomaly-detection)
9. [Dashboard](#9-dashboard)
10. [Results](#10-results)
11. [Engineering challenges](#11-engineering-challenges)
12. [Repository structure](#12-repository-structure)
13. [How to run it](#13-how-to-run-it)
14. [Deployment](#14-deployment)
15. [Limitations and next steps](#15-limitations-and-next-steps)

## 1. Project at a glance

| Part | What this project uses |
|---|---|
| Data source | Real NYC yellow taxi trips from 1 January 2019, replayed row by row |
| Producer | `producer.py`, about 2 trips per second, started with one command |
| Kafka topic | `nyc-taxi-trips` (3 partitions), plus `nyc-taxi-fare-alerts` for flagged trips |
| Message key | Pickup borough |
| Consumers | 3 consumers, each in its own consumer group |
| Database | PostgreSQL (Supabase online, or a local Docker container) |
| Stream processing | Trips, revenue and average fare per borough for every minute |
| Extension | Sequential modeling, detecting unusually high fares with a rolling z-score per borough |
| Dashboard | Streamlit, deployed on Streamlit Community Cloud, refreshes every 5 seconds |

### Tech stack

| Tool | Role |
|---|---|
| Apache Kafka 3.9 (KRaft mode, Docker) | Message broker |
| Kafka UI (kafbat) | Viewing topics, messages and consumer groups |
| Python 3 with `confluent-kafka` | Producer and consumers |
| PostgreSQL 16 / Supabase | Storage for trips and derived results |
| `psycopg2` | Database connection from Python |
| Streamlit and Plotly | Live dashboard and charts |
| pandas and PyArrow | Building the trip sample from the original Parquet file |
| Docker Compose | Starting Kafka, Kafka UI and PostgreSQL with one command |
| GitHub Actions | Keeping the free Supabase database active |

## 2. Story

A taxi operator in New York wants to know what is happening on the road right now. Which boroughs are busy this minute? Is the average fare in Queens going up? Did a trip just cost far more than the trips around it? A report the next morning cannot answer these questions in time.

This project answers them as the trips happen. Every trip becomes an event in Kafka, and three independent consumers store it, summarize it and check it for anomalies within a few seconds. The operator watches the result on a dashboard that anyone can open in a browser.

## 3. Data source

The events are real yellow taxi trips published by the NYC Taxi and Limousine Commission (TLC). I had used the same 2019 dataset in an earlier batch project with PySpark. Here it is used as a live stream instead.

| Item | Detail |
|---|---|
| Kind of source | Real and replayed |
| Original files | `yellow_tripdata_2019-01.parquet` and `taxi_zone_lookup.csv` from the NYC TLC |
| Sample file | `data/taxi_trips_sample.csv`, 30,000 trips |
| Time covered | 1 January 2019, from 00:00 to 02:11 (the first hours of New Year's Day) |
| Replay speed | About 2 trips per second, with a small random gap between trips |
| Length of one pass | About 4 hours |
| After the last row | The producer starts the file again with new trip ids, so the stream never stops by itself |

### How the sample is built

`make_sample.py` runs once and prepares the file that the producer replays.

1. It reads the first 200,000 rows of the January 2019 Parquet file, to keep memory use low.
2. It keeps realistic trips only (pickup in January 2019, distance above 0 and at most 100 miles, positive fare and total, 1 to 6 passengers, 1 to 180 minutes long).
3. It joins the zone lookup table twice, to add borough and zone names for pickup and drop-off, and removes trips with unknown zones.
4. It turns payment codes into names (credit card, cash, no charge, dispute).
5. It sorts the trips by pickup time, keeps the first 30,000 and gives each one a unique id.

### What the sample contains

| Pickup borough | Trips | Share |
|---|---|---|
| Manhattan | 27,882 | 92.9% |
| Brooklyn | 1,158 | 3.9% |
| Queens | 859 | 2.9% |
| Bronx | 101 | 0.3% |

About two thirds of the trips were paid by credit card (19,756) and one third in cash (10,082). The average trip in the sample is 3.0 miles long and costs $15.98 in total. Most pickups are in Manhattan, which matches the real pattern of yellow taxi trips in New York.

### Event fields

Each event has 14 fields.

| Field | Type | Example | Required field type |
|---|---|---|---|
| `trip_id` | text | `JAN19-000123-R1` | Unique id |
| `event_time` | timestamp with time zone | `2026-12-07 22:43:42+00:00` | Timestamp |
| `original_pickup_time` | timestamp | `2019-01-01 00:00:01` | |
| `pickup_borough` | text | `Manhattan` | Category |
| `pickup_zone` | text | `Yorkville West` | |
| `dropoff_borough` | text | `Queens` | |
| `dropoff_zone` | text | `JFK Airport` | |
| `passenger_count` | integer | `1` | |
| `trip_distance` | number (miles) | `2.4` | |
| `trip_minutes` | number | `11.5` | |
| `payment_type` | text | `Credit card` | Category |
| `fare_amount` | number (dollars) | `10.5` | Numeric |
| `tip_amount` | number (dollars) | `2.36` | |
| `total_amount` | number (dollars) | `14.16` | Numeric |

`event_time` is the moment the producer sends the trip. `original_pickup_time` keeps the real 2019 pickup time. The suffix on `trip_id` (`-R1`, `-R2` and so on) counts how many times the file has been replayed, so ids stay unique on every pass.

## 4. System architecture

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

The data moves in one direction, from the file to the dashboard.

| Component | File | Reads from | Writes to |
|---|---|---|---|
| Producer | `producer.py` | `data/taxi_trips_sample.csv` | Topic `nyc-taxi-trips` |
| Storage consumer | `consumer.py` | Topic `nyc-taxi-trips` | Table `taxi_trips` |
| Stream processor | `processor.py` | Topic `nyc-taxi-trips` | Table `borough_minute_stats` |
| Anomaly detector | `anomaly_detector.py` | Topic `nyc-taxi-trips` | Table `fare_alerts` and topic `nyc-taxi-fare-alerts` |
| Dashboard | `dashboard.py` | All three tables | Web page |

### Where each part runs

| Part | Runs on |
|---|---|
| Kafka and Kafka UI | Docker on my laptop |
| Producer and the three consumers | Python on my laptop |
| Database | Supabase (hosted PostgreSQL, US West) |
| Dashboard | Streamlit Community Cloud |

Because the database and the dashboard are both online, the dashboard stays available when the laptop is off. It then shows everything stored so far, with a note that the stream is paused.

## 5. Kafka design

### Topics

| Topic | Partitions | Content | Written by |
|---|---|---|---|
| `nyc-taxi-trips` | 3 | Every trip event, as JSON | `producer.py` |
| `nyc-taxi-fare-alerts` | 3 | Every trip flagged as unusually expensive, as JSON | `anomaly_detector.py` |

The producer creates both topics when it starts, if they do not exist yet.

### Message key

The key is the pickup borough, because all trips from one borough then go to the same partition and stay in time order, which the per-borough minute totals and the per-borough fare check depend on.

### Consumer groups

| Consumer group | Script | Job |
|---|---|---|
| `trip-storage` | `consumer.py` | Save every trip |
| `trip-minute-stats` | `processor.py` | Update the per-minute totals |
| `fare-anomaly-detector` | `anomaly_detector.py` | Flag unusually high fares |

Each group receives every trip and keeps its own position in the topic. One consumer can stop or restart without affecting the other two, and when it restarts it carries on from where its group stopped, so no trip is lost.

## 6. Database design

The three tables are defined in `schema.sql`. The consumers create them on their first run.

| Table | One row per | Primary key | Written by |
|---|---|---|---|
| `taxi_trips` | Trip | `trip_id` | `consumer.py` |
| `borough_minute_stats` | Minute and pickup borough | `minute_start`, `pickup_borough` | `processor.py` |
| `fare_alerts` | Flagged trip | `trip_id` | `anomaly_detector.py` |

<details>
<summary><b>Columns of <code>taxi_trips</code></b></summary>

| Column | Type |
|---|---|
| `trip_id` | `TEXT` (primary key) |
| `event_time` | `TIMESTAMPTZ` |
| `original_pickup_time` | `TIMESTAMP` |
| `pickup_borough` | `TEXT` |
| `pickup_zone` | `TEXT` |
| `dropoff_borough` | `TEXT` |
| `dropoff_zone` | `TEXT` |
| `passenger_count` | `INTEGER` |
| `trip_distance` | `DOUBLE PRECISION` |
| `trip_minutes` | `DOUBLE PRECISION` |
| `payment_type` | `TEXT` |
| `fare_amount` | `DOUBLE PRECISION` |
| `tip_amount` | `DOUBLE PRECISION` |
| `total_amount` | `DOUBLE PRECISION` |
| `stored_at` | `TIMESTAMPTZ` (set by the database) |

</details>

<details>
<summary><b>Columns of <code>borough_minute_stats</code></b></summary>

| Column | Type |
|---|---|
| `minute_start` | `TIMESTAMPTZ` |
| `pickup_borough` | `TEXT` |
| `trip_count` | `INTEGER` |
| `total_fare` | `DOUBLE PRECISION` |
| `total_revenue` | `DOUBLE PRECISION` |
| `avg_fare` | `DOUBLE PRECISION` |
| `updated_at` | `TIMESTAMPTZ` |

</details>

<details>
<summary><b>Columns of <code>fare_alerts</code></b></summary>

| Column | Type |
|---|---|
| `trip_id` | `TEXT` (primary key) |
| `event_time` | `TIMESTAMPTZ` |
| `pickup_borough` | `TEXT` |
| `pickup_zone` | `TEXT` |
| `dropoff_zone` | `TEXT` |
| `trip_distance` | `DOUBLE PRECISION` |
| `total_amount` | `DOUBLE PRECISION` |
| `recent_average` | `DOUBLE PRECISION` |
| `recent_std` | `DOUBLE PRECISION` |
| `z_score` | `DOUBLE PRECISION` |
| `detected_at` | `TIMESTAMPTZ` |

</details>

Inserts into `taxi_trips` and `fare_alerts` use `ON CONFLICT DO NOTHING`, so a trip read twice after a restart is not stored twice.

## 7. Stream processing

`processor.py` turns the raw stream into per-minute totals while the trips arrive.

1. It reads up to 200 new trips at a time from `nyc-taxi-trips`.
2. It rounds each trip's event time down to the start of its minute.
3. It adds up the trips, fares and revenue for each minute and borough in that batch.
4. It writes the batch to `borough_minute_stats` with one `INSERT ... ON CONFLICT DO UPDATE` statement. A new minute gets a new row, and an existing minute has the new trips added to its totals.
5. The average fare is recalculated in the same statement, as total fare divided by trip count.

The two per-minute charts on the dashboard read from this table, so they change every few seconds while the stream runs.

## 8. Extension: sequential modeling for anomaly detection

Of the two suggested extensions, this project adds sequential modeling. `anomaly_detector.py` looks at the sequence of fares from each borough and flags a trip whose total amount is unusually high compared with the trips just before it.

1. For each pickup borough, it keeps the last 200 total amounts in memory.
2. Once a borough has at least 30 trips, it works out the average and standard deviation of that history.
3. For each new trip, it calculates the z-score, which is how many standard deviations the trip's total is above the recent average.
4. If the z-score is 3 or more, the trip is saved to `fare_alerts` and sent to the `nyc-taxi-fare-alerts` topic.
5. The trip is then added to the history, and the oldest one drops out.

| Setting | Value | Reason |
|---|---|---|
| Window size | Last 200 trips per borough | Long enough for a stable average, short enough to follow changes in the stream |
| Minimum history | 30 trips | Avoids judging a trip against too few others |
| Alert limit | z-score of 3 or more | A common limit for values far outside the usual range |

Because the history moves with the stream, a trip is judged against the most recent trips from its own borough, not against a fixed dollar limit. The results are in [section 10](#anomaly-detection-results).

## 9. Dashboard

The dashboard is at https://mbaqir-nyc-taxi-stream.streamlit.app/. It refreshes every 5 seconds with no button to click, and reuses one database connection between refreshes.

| Section | What it shows | Source table |
|---|---|---|
| Status bar | Whether the stream is live, and how long ago the last trip arrived | `taxi_trips` |
| Summary numbers | Trips stored, total revenue, average fare, average card tip, number of alerts | `taxi_trips`, `fare_alerts` |
| Trips per minute by pickup borough (line chart) | Derived result from the stream processor | `borough_minute_stats` |
| Average fare per minute by pickup borough (line chart) | Derived result from the stream processor | `borough_minute_stats` |
| Revenue by pickup borough (bar chart) | All stored trips | `taxi_trips` |
| Trips by payment type (bar chart) | All stored trips | `taxi_trips` |
| Top 10 pickup zones (bar chart) | All stored trips | `taxi_trips` |
| Unusually high fares (table) | The 15 most recent alerts | `fare_alerts` |
| Latest trips (table) | The 10 most recent trips | `taxi_trips` |

Each borough keeps the same colour in every chart, so Manhattan is always blue and Queens is always green.

## 10. Results

I ran the full pipeline for about 45 minutes, from 22:43 to about 23:29 UTC on 7 December 2026.

### Headline numbers

| Measure | At 23:17 UTC (screenshots) | End of the run |
|---|---|---|
| Trips stored | 3,856 | 5,519 |
| Total revenue | $61,812 | $87,793 |
| Average fare | $12.87 | $12.76 |
| Average tip on card payments | 23.0% of the fare | 23.0% of the fare |
| High-fare alerts | 68 | 93 |

5,519 trips in about 46 minutes is close to 2 trips per second, the producer's target speed.

### Pipeline health

| Check | Result |
|---|---|
| Messages in `nyc-taxi-trips` (Kafka UI, around 23:20 UTC) | 4,200 |
| Messages in `nyc-taxi-fare-alerts` | 72 |
| Rows in `taxi_trips` (Supabase, a minute later) | 4,536 |
| Consumer group state | All three stable |
| Consumer lag | 5 to 10 messages per group, a few seconds at most |

| Kafka topics | Consumer groups |
|---|---|
| ![Kafka topics](screenshots/kafka_topics.png) | ![Consumer groups](screenshots/kafka_consumer_groups.png) |

| Producer output | Rows in Supabase |
|---|---|
| ![Producer running](screenshots/terminals_running.png) | ![Supabase taxi_trips table](screenshots/supabase_tables.png) |

### What the charts show

![Per-minute charts](screenshots/dashboard_charts_2.png)

- **Trips per minute.** Manhattan had about 105 to 120 trips every minute, while Queens, Brooklyn and the Bronx each had fewer than 10.
- **Average fare per minute.** Manhattan's average fare stayed close to $12. Queens had the highest and most changeable average, often $30 to $60, because the Queens zones include JFK and LaGuardia airports and trips that start there are long.
- **The last point on each line** is lower because that minute was still in progress when the screenshot was taken.

![All trips charts](screenshots/dashboard_charts_1.png)

- **Revenue.** Manhattan brought in most of the revenue, followed by Queens.
- **Payment type.** About 62% of the stored trips were paid by credit card and most of the rest in cash.
- **Busiest pickup zones.** Midtown Center, East Village and Clinton East.

### Anomaly detection results

![Fare alerts](screenshots/dashboard_alerts_1.png)

| Pickup | Drop-off | Distance | Total | Recent average | z-score |
|---|---|---|---|---|---|
| Lincoln Square East (Manhattan) | Manhattan Beach | 22.00 miles | $66.30 | $13.92 | 7.66 |
| Union Sq (Manhattan) | Richmond Hill | 15.08 miles | $58.06 | $14.71 | 5.45 |
| Park Slope (Brooklyn) | Rockaway Park | 22.94 miles | $87.96 | $18.58 | 5.24 |
| Union Sq (Manhattan) | Flatiron | 0.11 miles | $60.30 | $15.58 | 4.81 |
| Lincoln Square East (Manhattan) | Upper West Side South | 0.70 miles | $52.80 | $14.93 | 4.46 |

The alerts on the dashboard fell into two main groups.

1. **Long trips to the outer boroughs.** Most were rides of about 8 to 23 miles from Manhattan or Brooklyn to Queens, Brooklyn or the Bronx. They are real but rare, and an operator might want to know about them as they happen.
2. **Very short trips with high totals.** A 0.11-mile trip that cost $60.30 is hard to explain. It may be a recording error or a negotiated fare, which makes it the kind of record worth checking.

## 11. Engineering challenges

| Problem | Cause | Fix |
|---|---|---|
| Two consumers stopped at start-up with a "duplicate key" error | All three consumers tried to create the same tables at the same moment | `db.py` now catches this error and carries on, because the tables exist by then |
| The dashboard fell several minutes behind the producer | The database is in Oregon and the consumers ran in Lahore, so each single-row insert took about a third of a second, allowing only about one trip per second | The consumer and the processor now read up to 200 trips at a time and save each batch in one statement. Lag stayed below 10 messages after this |
| The local dashboard stayed faded while refreshing | Each refresh opened a new connection to Oregon and ran 8 queries, which took almost the whole 5 seconds | The dashboard now keeps one connection open between refreshes |
| The free Supabase project would pause after a week without activity | Supabase pauses inactive free projects | A GitHub Actions job reads the database every 3 days |

## 12. Repository structure

```
nyc-taxi-kafka-stream/
├── .github/workflows/
│   └── keep_database_awake.yml   # Reads the database every 3 days
├── data/
│   └── taxi_trips_sample.csv     # 30,000 trips replayed by the producer
├── screenshots/                  # Screenshots used in this README
├── docker-compose.yml            # Kafka, Kafka UI and local PostgreSQL
├── make_sample.py                # Builds the sample from the 2019 Parquet file
├── producer.py                   # Creates the topics and sends trips to Kafka
├── consumer.py                   # Saves trips to taxi_trips
├── processor.py                  # Updates borough_minute_stats
├── anomaly_detector.py           # Flags unusually high fares
├── dashboard.py                  # Streamlit dashboard
├── schema.sql                    # Table definitions
├── db.py                         # Database connection and table creation
├── settings.py                   # Settings read from .env
├── requirements.txt              # Python packages
├── .env.example                  # Example settings
└── .gitignore                    # Keeps .env and .venv out of git
```

## 13. How to run it

### Requirements

- Docker Desktop
- Python 3.10 or newer

### Steps

1. Clone the repository and install the packages in a virtual environment.
   ```bash
   git clone https://github.com/mbaqirdilawari/nyc-taxi-kafka-stream.git
   cd nyc-taxi-kafka-stream
   python3 -m venv .venv
   source .venv/bin/activate
   pip install -r requirements.txt
   ```
2. Copy the settings file. The default settings use the local PostgreSQL container, so no account is needed.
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

To stop, press Ctrl+C in each tab, then run `docker compose down`.

### Settings

| Setting in `.env` | Default | Meaning |
|---|---|---|
| `KAFKA_SERVER` | `localhost:9092` | Address of the Kafka broker |
| `DATABASE_URL` | `postgresql://taxi:taxi@localhost:5433/taxi` | PostgreSQL connection string |
| `SECONDS_BETWEEN_TRIPS` | `0.5` | Average gap between trips sent by the producer |

### Rebuilding the sample (optional)

The sample file is already in the repository. To rebuild it, download `yellow_tripdata_2019-01.parquet` and `taxi_zone_lookup.csv` from the NYC TLC trip record data page into `~/spark-data/a12/trips/` and `~/spark-data/a12/`, then run `python make_sample.py`.

## 14. Deployment

| Piece | Where | How it is set up |
|---|---|---|
| Database | Supabase, free plan | I copied the project's Session pooler connection string into `.env` as `DATABASE_URL` |
| Dashboard | Streamlit Community Cloud | Deployed from this repository with `dashboard.py` as the main file. The same `DATABASE_URL` is stored in the app's secrets |
| Keep-alive job | GitHub Actions | `.github/workflows/keep_database_awake.yml` counts the rows in `taxi_trips` every 3 days, using a repository secret named `DATABASE_URL` |

The password stays in `.env`, in the Streamlit secrets and in the GitHub secret. `.env` is listed in `.gitignore`, so it is never committed.

## 15. Limitations and next steps

- **The anomaly check only looks at the total amount.** A long airport trip and a suspicious short trip get the same kind of alert. Comparing the fare per mile, or the fare against the fare expected for the trip's distance, would separate the two cases.
- **Small boroughs are checked late.** The detector needs 30 trips from a borough before it can judge, so the Bronx, with few pickups, is checked only later in the stream.
- **The detector's history is kept in memory.** If it restarts, it needs 30 new trips per borough before it flags anything again.
- **The replay covers about two hours of one night.** A longer sample, or a live feed, would show daily patterns such as rush hours.
- **Windowed aggregation could move to Apache Flink.** The per-minute totals are tumbling windows written by a Python consumer, and Flink would handle late events and larger volumes better.
