import os

from dotenv import load_dotenv

# Reading settings from the .env file
load_dotenv()

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://taxi:taxi@localhost:5433/taxi")
DATA_FILE = os.getenv("DATA_FILE", "data/taxi_trips_sample.csv")
SECONDS_BETWEEN_TRIPS = float(os.getenv("SECONDS_BETWEEN_TRIPS", "0.5"))

TRIPS_TOPIC = "nyc-taxi-trips"
ALERTS_TOPIC = "nyc-taxi-fare-alerts"
