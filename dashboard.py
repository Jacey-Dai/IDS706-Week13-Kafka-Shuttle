"""Read-only dashboard for the campus shuttle pipeline."""

from contextlib import closing
from datetime import datetime, timedelta, timezone
import sqlite3

import altair as alt
import pandas as pd
import streamlit as st

from storage import connect

st.set_page_config(page_title="Campus Shuttle Watch", page_icon="🚌", layout="wide")
st.title("Campus Shuttle Watch")
st.caption("Simulated electric shuttle telemetry · Refreshes every 2 seconds")


@st.fragment(run_every="2s")
def live_dashboard():
    now = datetime.now(timezone.utc)
    try:
        with closing(connect(readonly=True)) as db:
            db.execute("BEGIN")
            total, freshest = db.execute(
                "SELECT count(*), max(observed_at) FROM shuttle_events"
            ).fetchone()
            fleet = pd.read_sql_query("""
                SELECT route, vehicle_id, stop, passengers, capacity, battery_pct, speed_kph,
                       round(100.0 * passengers / capacity, 1) AS occupancy
                FROM (
                  SELECT *, row_number() OVER (
                    PARTITION BY vehicle_id ORDER BY observed_at DESC, event_id DESC
                  ) AS position
                  FROM shuttle_events WHERE observed_at >= ?
                ) WHERE position = 1 ORDER BY route, vehicle_id
            """, db, params=[(now - timedelta(seconds=45))
                            .isoformat(timespec="milliseconds")])
            metrics = pd.read_sql_query("""
                SELECT minute_utc, route, observations,
                       round(100.0 * occupancy_sum / observations, 1) AS mean_occupancy,
                       round(100.0 * crowded_observations / observations, 1) AS crowded_share
                FROM route_minute_metrics WHERE minute_utc >= ?
                ORDER BY minute_utc
            """, db, params=[(now - timedelta(minutes=15))
                            .replace(second=0, microsecond=0).isoformat()], parse_dates=["minute_utc"])
    except sqlite3.OperationalError as error:
        if "unable to open database file" not in str(error) and "no such table" not in str(error):
            raise
        st.info("Waiting for the consumers to initialize the database.")
        return

    if freshest is None:
        st.info("Waiting for the first Kafka event.")
        return

    age = max(0, (datetime.now(timezone.utc) - datetime.fromisoformat(freshest)).total_seconds())
    columns = st.columns(4)
    columns[0].metric("Archived observations", f"{total:,}")
    columns[1].metric("Reporting shuttles", len(fleet))
    mean_load = "—" if fleet.empty else f"{fleet.occupancy.mean():.1f}%"
    columns[2].metric("Mean current occupancy", mean_load)
    columns[3].metric("Newest observation age", f"{age:.1f} s")

    if age > 15:
        st.warning("Telemetry is delayed. Check the Kafka producer and archive consumer.")

    if not metrics.empty:
        st.subheader("Occupancy and crowding by route")
        st.caption("UTC event-minute averages. A reading is crowded at 85% capacity or above.")
        plotted = metrics.melt(
            id_vars=["minute_utc", "route", "observations"],
            value_vars=["mean_occupancy", "crowded_share"],
            var_name="measure", value_name="percent",
        )
        plotted["measure"] = plotted["measure"].map({
            "mean_occupancy": "Mean occupancy", "crowded_share": "Crowded readings",
        })
        chart = alt.Chart(plotted).mark_line(point=True).encode(
            x=alt.X("minute_utc:T", title="Event minute (UTC)",
                    scale=alt.Scale(type="utc"), axis=alt.Axis(format="%H:%M")),
            y=alt.Y("percent:Q", title="Percent", scale=alt.Scale(domain=[0, 100])),
            color=alt.Color("route:N", title="Route"),
            strokeDash=alt.StrokeDash("measure:N", title="Measure"),
            tooltip=[
                alt.Tooltip("route:N", title="Route"),
                alt.Tooltip("measure:N", title="Measure"),
                alt.Tooltip("utchoursminutes(minute_utc):T", title="UTC minute", format="%H:%M"),
                alt.Tooltip("percent:Q", title="Percent", format=".1f"),
                alt.Tooltip("observations:Q", title="Readings"),
            ],
        )
        st.altair_chart(chart, use_container_width=True)

    if fleet.empty:
        st.info("No shuttles have reported within the last 45 seconds.")
        return

    left, right = st.columns(2)
    for column, field, title in [
        (left, "occupancy", "Occupancy by shuttle"),
        (right, "battery_pct", "Battery charge by shuttle"),
    ]:
        with column:
            st.subheader(title)
            chart = alt.Chart(fleet).mark_bar().encode(
                x=alt.X(f"{field}:Q", title="Percent", scale=alt.Scale(domain=[0, 100])),
                y=alt.Y("vehicle_id:N", title="Shuttle"),
                color=alt.Color("route:N", title="Route"),
                tooltip=["vehicle_id", "route", "stop", "passengers", "capacity", "battery_pct"],
            )
            st.altair_chart(chart, use_container_width=True)

    st.subheader("Latest vehicle readings")
    st.dataframe(fleet.rename(columns={
        "route": "Route", "vehicle_id": "Shuttle", "stop": "Location",
        "passengers": "Passengers", "capacity": "Capacity",
        "battery_pct": "Battery (%)", "speed_kph": "Speed (km/h)", "occupancy": "Occupied (%)",
    }), hide_index=True, width="stretch")


live_dashboard()
