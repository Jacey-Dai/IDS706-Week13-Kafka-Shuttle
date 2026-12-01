"""Archive telemetry and independently aggregate UTC route-minute occupancy."""

import argparse
from contextlib import closing
from datetime import datetime
import json
import signal

from confluent_kafka import Consumer, KafkaError, KafkaException

from storage import BOOTSTRAP, CROWDING_THRESHOLD, TOPIC, connect, initialize


def archive(connection, event):
    connection.execute(
        """
        INSERT INTO shuttle_events VALUES (
          :event_id, :observed_at, :vehicle_id, :route, :stop,
          :passengers, :capacity, :battery_pct, :speed_kph
        ) ON CONFLICT(event_id) DO NOTHING
        """,
        event,
    )


def analytics(connection, event):
    inserted = connection.execute(
        "INSERT INTO analytics_processed VALUES (?) ON CONFLICT(event_id) DO NOTHING",
        (event["event_id"],),
    )
    if inserted.rowcount == 0:
        return
    minute = datetime.fromisoformat(event["observed_at"]).replace(second=0, microsecond=0)
    occupancy = event["passengers"] / event["capacity"]
    connection.execute(
        """
        INSERT INTO route_minute_metrics VALUES (?, ?, 1, ?, ?)
        ON CONFLICT (minute_utc, route) DO UPDATE SET
          observations = observations + excluded.observations,
          occupancy_sum = occupancy_sum + excluded.occupancy_sum,
          crowded_observations = crowded_observations + excluded.crowded_observations
        """,
        (minute.isoformat(), event["route"], occupancy, int(occupancy >= CROWDING_THRESHOLD)),
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("archive", "analytics"))
    mode = parser.parse_args().mode
    store = archive if mode == "archive" else analytics
    initialize()
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"shuttle-{mode}-v1",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    stopping = False

    def stop(_signal, _frame):
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    consumer.subscribe([TOPIC])
    count = 0
    try:
        with closing(connect()) as connection:
            while not stopping:
                message = consumer.poll(1)
                if message is None:
                    continue
                if message.error():
                    if message.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                        continue  # Producer creates the topic on first start.
                    raise KafkaException(message.error())
                event = json.loads(message.value())
                with connection:
                    store(connection, event)
                offsets = consumer.commit(message=message, asynchronous=False)
                for offset in offsets:
                    if offset.error is not None:
                        raise KafkaException(offset.error)
                count += 1
                if count == 1 or count % 15 == 0:
                    print(f"{mode}: committed {count} events; latest {event['observed_at']}")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
