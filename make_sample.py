import os

import pandas as pd
import pyarrow.parquet as pq

# Files from the 2019 NYC taxi download
TRIPS_FILE = os.path.expanduser("~/spark-data/a12/trips/yellow_tripdata_2019-01.parquet")
ZONES_FILE = os.path.expanduser("~/spark-data/a12/taxi_zone_lookup.csv")
OUTPUT_FILE = "data/taxi_trips_sample.csv"
SAMPLE_SIZE = 30000

COLUMNS = [
    "tpep_pickup_datetime",
    "tpep_dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "PULocationID",
    "DOLocationID",
    "payment_type",
    "fare_amount",
    "tip_amount",
    "total_amount",
]

PAYMENT_NAMES = {1: "Credit card", 2: "Cash", 3: "No charge", 4: "Dispute"}

# Reading only the first 200,000 rows to keep memory use low
parquet_file = pq.ParquetFile(TRIPS_FILE)
first_rows = next(parquet_file.iter_batches(batch_size=200000, columns=COLUMNS))
trips = first_rows.to_pandas()

# Working out trip length in minutes
trips["trip_minutes"] = (
    trips["tpep_dropoff_datetime"] - trips["tpep_pickup_datetime"]
).dt.total_seconds() / 60

# Keeping realistic trips only
trips = trips[
    (trips["tpep_pickup_datetime"] >= "2019-01-01")
    & (trips["tpep_pickup_datetime"] < "2019-02-01")
    & (trips["trip_distance"] > 0)
    & (trips["trip_distance"] <= 100)
    & (trips["fare_amount"] > 0)
    & (trips["total_amount"] > 0)
    & (trips["passenger_count"] >= 1)
    & (trips["passenger_count"] <= 6)
    & (trips["trip_minutes"] >= 1)
    & (trips["trip_minutes"] <= 180)
]

# Adding borough and zone names for pickup and drop-off
zones = pd.read_csv(ZONES_FILE)
pickup_zones = zones.rename(
    columns={"LocationID": "PULocationID", "Borough": "pickup_borough", "Zone": "pickup_zone"}
)[["PULocationID", "pickup_borough", "pickup_zone"]]
dropoff_zones = zones.rename(
    columns={"LocationID": "DOLocationID", "Borough": "dropoff_borough", "Zone": "dropoff_zone"}
)[["DOLocationID", "dropoff_borough", "dropoff_zone"]]
trips = trips.merge(pickup_zones, on="PULocationID")
trips = trips.merge(dropoff_zones, on="DOLocationID")

# Removing trips with unknown zones
known_borough = ~trips["pickup_borough"].isin(["Unknown", "N/A"]) & ~trips["dropoff_borough"].isin(["Unknown", "N/A"])
trips = trips[known_borough].dropna(subset=["pickup_borough", "pickup_zone", "dropoff_borough", "dropoff_zone"])

# Naming payment types
trips["payment_type"] = trips["payment_type"].map(PAYMENT_NAMES).fillna("Other")

# Keeping the earliest trips in pickup order
trips = trips.sort_values("tpep_pickup_datetime").head(SAMPLE_SIZE).reset_index(drop=True)

# Giving each trip a unique id
trips["trip_id"] = ["JAN19-" + str(number).zfill(6) for number in range(1, len(trips) + 1)]

sample = pd.DataFrame({
    "trip_id": trips["trip_id"],
    "pickup_time": trips["tpep_pickup_datetime"].dt.strftime("%Y-%m-%d %H:%M:%S"),
    "pickup_borough": trips["pickup_borough"],
    "pickup_zone": trips["pickup_zone"],
    "dropoff_borough": trips["dropoff_borough"],
    "dropoff_zone": trips["dropoff_zone"],
    "passenger_count": trips["passenger_count"].astype(int),
    "trip_distance": trips["trip_distance"].round(2),
    "trip_minutes": trips["trip_minutes"].round(1),
    "payment_type": trips["payment_type"],
    "fare_amount": trips["fare_amount"].round(2),
    "tip_amount": trips["tip_amount"].round(2),
    "total_amount": trips["total_amount"].round(2),
})

# Saving the sample
os.makedirs("data", exist_ok=True)
sample.to_csv(OUTPUT_FILE, index=False)
print(f"Saved {len(sample)} trips to {OUTPUT_FILE}")
print(sample["pickup_borough"].value_counts())
