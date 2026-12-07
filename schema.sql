-- Every taxi trip event, one row per trip
CREATE TABLE IF NOT EXISTS taxi_trips (
    trip_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    original_pickup_time TIMESTAMP NOT NULL,
    pickup_borough TEXT NOT NULL,
    pickup_zone TEXT NOT NULL,
    dropoff_borough TEXT NOT NULL,
    dropoff_zone TEXT NOT NULL,
    passenger_count INTEGER NOT NULL,
    trip_distance DOUBLE PRECISION NOT NULL,
    trip_minutes DOUBLE PRECISION NOT NULL,
    payment_type TEXT NOT NULL,
    fare_amount DOUBLE PRECISION NOT NULL,
    tip_amount DOUBLE PRECISION NOT NULL,
    total_amount DOUBLE PRECISION NOT NULL,
    stored_at TIMESTAMPTZ DEFAULT NOW()
);

-- Trips and fares per pickup borough for each minute of the stream
CREATE TABLE IF NOT EXISTS borough_minute_stats (
    minute_start TIMESTAMPTZ NOT NULL,
    pickup_borough TEXT NOT NULL,
    trip_count INTEGER NOT NULL,
    total_fare DOUBLE PRECISION NOT NULL,
    total_revenue DOUBLE PRECISION NOT NULL,
    avg_fare DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (minute_start, pickup_borough)
);

-- Trips whose total amount is far above the recent trips from the same borough
CREATE TABLE IF NOT EXISTS fare_alerts (
    trip_id TEXT PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    pickup_borough TEXT NOT NULL,
    pickup_zone TEXT NOT NULL,
    dropoff_zone TEXT NOT NULL,
    trip_distance DOUBLE PRECISION NOT NULL,
    total_amount DOUBLE PRECISION NOT NULL,
    recent_average DOUBLE PRECISION NOT NULL,
    recent_std DOUBLE PRECISION NOT NULL,
    z_score DOUBLE PRECISION NOT NULL,
    detected_at TIMESTAMPTZ DEFAULT NOW()
);
