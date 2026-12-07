import os
from datetime import datetime, timezone

import pandas as pd
import plotly.express as px
import psycopg2
import streamlit as st
from dotenv import load_dotenv

st.set_page_config(page_title="NYC Taxi Live Stream", layout="wide")
load_dotenv()

REFRESH_SECONDS = 5

# Fixed colours so each borough keeps its colour in every chart
BOROUGH_COLOURS = {
    "Manhattan": "#257de0",
    "Brooklyn": "#f47230",
    "Queens": "#00b894",
    "Bronx": "#f2a600",
    "Staten Island": "#ee7fac",
    "EWR": "#008a17",
}
PAYMENT_COLOURS = {
    "Credit card": "#257de0",
    "Cash": "#f47230",
    "No charge": "#00b894",
    "Dispute": "#f2a600",
    "Other": "#6a4ce2",
}
SINGLE_COLOUR = "#257de0"

QUERIES = {
    "summary": """
        SELECT
            COUNT(*) AS trips,
            COALESCE(SUM(total_amount), 0) AS revenue,
            COALESCE(AVG(fare_amount), 0) AS avg_fare,
            COALESCE(AVG(CASE WHEN payment_type = 'Credit card' THEN tip_amount / fare_amount * 100 END), 0) AS avg_tip_percent,
            MAX(event_time) AS last_trip_time
        FROM taxi_trips
    """,
    "alert_count": "SELECT COUNT(*) AS alerts FROM fare_alerts",
    "minute_stats": """
        SELECT minute_start, pickup_borough, trip_count, total_revenue, avg_fare
        FROM borough_minute_stats
        WHERE minute_start >= (SELECT MAX(minute_start) FROM borough_minute_stats) - INTERVAL '30 minutes'
        ORDER BY minute_start
    """,
    "borough_revenue": """
        SELECT pickup_borough, COUNT(*) AS trips, SUM(total_amount) AS revenue
        FROM taxi_trips
        GROUP BY pickup_borough
        ORDER BY revenue DESC
    """,
    "payments": """
        SELECT payment_type, COUNT(*) AS trips
        FROM taxi_trips
        GROUP BY payment_type
        ORDER BY trips DESC
    """,
    "top_zones": """
        SELECT pickup_zone, COUNT(*) AS trips
        FROM taxi_trips
        GROUP BY pickup_zone
        ORDER BY trips DESC
        LIMIT 10
    """,
    "alerts": """
        SELECT event_time, pickup_borough, pickup_zone, dropoff_zone, trip_distance,
               total_amount, recent_average, z_score
        FROM fare_alerts
        ORDER BY event_time DESC
        LIMIT 15
    """,
    "latest_trips": """
        SELECT event_time, pickup_borough, pickup_zone, dropoff_zone, passenger_count,
               trip_distance, payment_type, total_amount
        FROM taxi_trips
        ORDER BY event_time DESC
        LIMIT 10
    """,
}


def get_database_url():
    # Using the .env file locally and Streamlit secrets online
    url = os.getenv("DATABASE_URL")
    if url:
        return url
    return st.secrets["DATABASE_URL"]


@st.cache_resource
def get_connection():
    # Opening one database connection and keeping it for every refresh
    connection = psycopg2.connect(get_database_url())
    connection.autocommit = True
    return connection


def run_queries(connection):
    # Running every query through the same connection
    cursor = connection.cursor()
    results = {}
    for name, sql in QUERIES.items():
        cursor.execute(sql)
        columns = [column[0] for column in cursor.description]
        results[name] = pd.DataFrame(cursor.fetchall(), columns=columns)
    cursor.close()
    return results


def load_data():
    # Reconnecting once if the saved connection was closed
    try:
        return run_queries(get_connection())
    except psycopg2.Error:
        get_connection.clear()
        return run_queries(get_connection())


# Keeping the page fully visible while it refreshes
st.markdown(
    "<style>[data-stale='true'] {opacity: 1 !important; transition: none !important;}</style>",
    unsafe_allow_html=True,
)

st.title("NYC Taxi Trips: Live Stream")
st.caption(
    "Real January 2019 yellow taxi trips, replayed through Apache Kafka one trip at a time "
    "and stored in PostgreSQL. This page refreshes every 5 seconds."
)


@st.fragment(run_every=REFRESH_SECONDS)
def live_dashboard():
    try:
        data = load_data()
    except Exception as error:
        st.error(f"Could not reach the database: {error}")
        return

    summary = data["summary"].iloc[0]
    if summary["trips"] == 0:
        st.info("No trips stored yet. Start the producer and the consumers to fill the dashboard.")
        return

    # Showing whether new trips are still arriving
    seconds_since_last = (datetime.now(timezone.utc) - summary["last_trip_time"]).total_seconds()
    if seconds_since_last <= 60:
        st.success(f"Stream is live. Last trip arrived {seconds_since_last:.0f} seconds ago.")
    else:
        minutes_since_last = int(seconds_since_last // 60)
        # Writing the time since the last trip in minutes, hours or days
        if minutes_since_last <= 1:
            time_text = "1 minute ago"
        elif minutes_since_last < 120:
            time_text = f"{minutes_since_last} minutes ago"
        elif minutes_since_last < 48 * 60:
            time_text = f"{minutes_since_last // 60} hours ago"
        else:
            time_text = f"{minutes_since_last // (24 * 60)} days ago"
        st.warning(
            f"Stream is paused. Last trip arrived {time_text}. "
            "The numbers below show everything stored so far."
        )

    # Summary numbers
    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric("Trips stored", f"{int(summary['trips']):,}")
    col2.metric("Total revenue", f"${summary['revenue']:,.0f}")
    col3.metric("Average fare", f"${summary['avg_fare']:.2f}")
    col4.metric("Average card tip", f"{summary['avg_tip_percent']:.1f}%")
    col5.metric("High-fare alerts", f"{int(data['alert_count'].iloc[0]['alerts']):,}")

    # Derived result from the stream processor
    st.subheader("Per-minute totals from the stream processor")
    minute_stats = data["minute_stats"]
    left, right = st.columns(2)
    trips_chart = px.line(
        minute_stats,
        x="minute_start",
        y="trip_count",
        color="pickup_borough",
        color_discrete_map=BOROUGH_COLOURS,
        markers=True,
        labels={"minute_start": "Minute (UTC)", "trip_count": "Trips", "pickup_borough": "Pickup borough"},
        title="Trips per minute by pickup borough",
    )
    left.plotly_chart(trips_chart, width="stretch")
    fare_chart = px.line(
        minute_stats,
        x="minute_start",
        y="avg_fare",
        color="pickup_borough",
        color_discrete_map=BOROUGH_COLOURS,
        markers=True,
        labels={"minute_start": "Minute (UTC)", "avg_fare": "Average fare ($)", "pickup_borough": "Pickup borough"},
        title="Average fare per minute by pickup borough",
    )
    right.plotly_chart(fare_chart, width="stretch")

    # Charts from all stored trips
    st.subheader("All trips stored so far")
    left, middle, right = st.columns(3)
    revenue_chart = px.bar(
        data["borough_revenue"],
        x="pickup_borough",
        y="revenue",
        color="pickup_borough",
        color_discrete_map=BOROUGH_COLOURS,
        labels={"pickup_borough": "Pickup borough", "revenue": "Revenue ($)"},
        title="Revenue by pickup borough",
    )
    revenue_chart.update_layout(showlegend=False)
    left.plotly_chart(revenue_chart, width="stretch")
    payment_chart = px.bar(
        data["payments"],
        x="payment_type",
        y="trips",
        color="payment_type",
        color_discrete_map=PAYMENT_COLOURS,
        labels={"payment_type": "Payment type", "trips": "Trips"},
        title="Trips by payment type",
    )
    payment_chart.update_layout(showlegend=False)
    middle.plotly_chart(payment_chart, width="stretch")
    zones_chart = px.bar(
        data["top_zones"].sort_values("trips"),
        x="trips",
        y="pickup_zone",
        orientation="h",
        color_discrete_sequence=[SINGLE_COLOUR],
        labels={"trips": "Trips", "pickup_zone": "Pickup zone"},
        title="Top 10 pickup zones",
    )
    right.plotly_chart(zones_chart, width="stretch")

    # Anomaly detection results
    st.subheader("Unusually high fares (anomaly detection)")
    st.caption(
        "A trip is flagged when its total amount is at least 3 standard deviations above "
        "the last 200 trips from the same pickup borough."
    )
    st.dataframe(data["alerts"], width="stretch", hide_index=True)

    st.subheader("Latest trips")
    st.dataframe(data["latest_trips"], width="stretch", hide_index=True)


live_dashboard()
