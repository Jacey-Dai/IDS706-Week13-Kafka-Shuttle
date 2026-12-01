"""Shared event schema and SQLite connection helpers."""

import os
from contextlib import closing
from pathlib import Path
import sqlite3

TOPIC = "campus-shuttle-telemetry"
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
DB_PATH = Path(os.getenv("DB_PATH", "shuttles.sqlite"))
CROWDING_THRESHOLD = 0.85

SCHEMA = """
CREATE TABLE IF NOT EXISTS shuttle_events (
    event_id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL,
    vehicle_id TEXT NOT NULL,
    route TEXT NOT NULL,
    stop TEXT NOT NULL,
    passengers INTEGER NOT NULL,
    capacity INTEGER NOT NULL,
    battery_pct REAL NOT NULL,
    speed_kph REAL NOT NULL,
    CHECK (capacity > 0 AND passengers BETWEEN 0 AND capacity)
);
CREATE INDEX IF NOT EXISTS shuttle_events_time ON shuttle_events(observed_at);
CREATE TABLE IF NOT EXISTS analytics_processed (
    event_id TEXT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS route_minute_metrics (
    minute_utc TEXT NOT NULL,
    route TEXT NOT NULL,
    observations INTEGER NOT NULL,
    occupancy_sum REAL NOT NULL,
    crowded_observations INTEGER NOT NULL,
    PRIMARY KEY (minute_utc, route)
);
"""


def connect(readonly=False):
    if readonly:
        uri = DB_PATH.resolve().as_uri() + "?mode=ro"
        return sqlite3.connect(uri, uri=True, timeout=15)
    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    return sqlite3.connect(DB_PATH, timeout=15)


def initialize():
    with closing(connect()) as connection:
        connection.execute("PRAGMA journal_mode=WAL")
        connection.executescript(SCHEMA)
