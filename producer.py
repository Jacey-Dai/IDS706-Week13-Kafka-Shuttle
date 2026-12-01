"""Simulate an electric shuttle fleet and deliver each observation to Kafka."""

import json
import math
import os
import random
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import count
from uuid import uuid4

from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

from storage import BOOTSTRAP, TOPIC

ROUTES = {
    "East–West": ("East Campus", "Swift Avenue", "Chapel Drive", "West Campus"),
    "Research Loop": ("Science Drive", "Research Drive", "Medical Center", "Bryan Center"),
    "Central Loop": ("Smith Warehouse", "Campus Drive", "Arts Center", "Gardens"),
}
DEMAND = {"East–West": 0.73, "Research Loop": 0.53, "Central Loop": 0.34}


@dataclass
class Shuttle:
    vehicle_id: str
    route: str
    phase: int
    capacity: int = 32
    passengers: int = 10
    battery_pct: float = 90.0
    speed_kph: float = 0.0

    def observe(self):
        self.phase += 1
        leg, step = divmod(self.phase, 8)
        stops = ROUTES[self.route]
        at_stop = step == 0
        stop = stops[leg % len(stops)]
        demand = DEMAND[self.route] + 0.20 * math.sin(self.phase / 7)
        if at_stop:
            target = round(self.capacity * (demand + random.gauss(0, 0.09)))
            self.passengers = max(0, min(self.capacity, target))
            self.speed_kph = 0.0
        else:
            self.speed_kph = max(5, min(34, random.gauss(23, 4)))
            self.battery_pct -= self.speed_kph * 0.0015
            if self.battery_pct < 18:
                self.battery_pct = 96.0  # Simulated replacement with a charged vehicle.
        return {
            "event_id": str(uuid4()),
            "observed_at": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "vehicle_id": self.vehicle_id,
            "route": self.route,
            "stop": stop if at_stop else f"Toward {stops[(leg + 1) % len(stops)]}",
            "passengers": self.passengers,
            "capacity": self.capacity,
            "battery_pct": round(self.battery_pct, 2),
            "speed_kph": round(self.speed_kph, 1),
        }


def main():
    interval = float(os.getenv("EVENT_INTERVAL", "1"))
    if not math.isfinite(interval) or interval <= 0:
        raise ValueError("EVENT_INTERVAL must be a finite positive number")

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP})
    try:
        admin.create_topics([NewTopic(TOPIC, 3, 1)], request_timeout=15)[TOPIC].result()
    except KafkaException as error:
        if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
            raise
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "delivery.timeout.ms": 15000,
    })
    fleet = [Shuttle(f"EV-{i+1:02}", route, i * 3)
             for i, route in enumerate(list(ROUTES) * 2)]

    for sequence in count(1):
        started = time.monotonic()
        event = fleet[(sequence - 1) % len(fleet)].observe()
        delivery_errors = []

        def delivered(error, _message):
            if error is not None:
                delivery_errors.append(error)

        producer.produce(TOPIC, key=event["vehicle_id"], value=json.dumps(event),
                         on_delivery=delivered)
        if producer.flush(16) or delivery_errors:
            raise RuntimeError(f"Delivery failed for {event['event_id']}: {delivery_errors}")
        if sequence == 1 or sequence % 15 == 0:
            print(f"Kafka acknowledged {sequence} events; latest {event['observed_at']}")
        time.sleep(max(0, interval - (time.monotonic() - started)))


if __name__ == "__main__":
    main()
