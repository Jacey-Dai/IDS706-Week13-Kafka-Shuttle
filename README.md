# Campus Shuttle Watch

**[Open the live Streamlit dashboard on Render](https://ids706-kafka-shuttle.onrender.com)**

## Story

A campus transit dispatcher needs to know which routes experience crowding and which electric shuttles may soon need charging. Campus Shuttle Watch simulates six electric shuttles across three routes and makes their occupancy, battery charge, and latest reports visible within seconds.

## Start the pipeline

You need Docker with Compose. From the repository root, launch everything with one command:

```sh
docker compose up --build -d
```

Open [localhost:8503](http://localhost:8503). The first build downloads dependencies. Once Kafka is healthy, the producer creates its topic and sends one observation per second by default. The fleet keeps producing until shutdown. If port 8503 is in use, copy `.env.example` to `.env` and set `DASHBOARD_PORT`.

```sh
docker compose logs -f producer archive analytics
docker compose down
```

Named Docker volumes preserve the event database and Kafka state across a normal shutdown. Stop following logs with Ctrl+C before running the shutdown command.

## Data and architecture

```mermaid
flowchart LR
    S[Six simulated shuttles] --> P[Python producer]
    P --> K["Kafka: campus-shuttle-telemetry"]
    K --> A["Archive group: shuttle-archive-v1"]
    K --> M["Analytics group: shuttle-analytics-v1"]
    A --> E[("SQLite: shuttle_events")]
    M --> D[("SQLite: route_minute_metrics")]
    E --> B[Streamlit dashboard]
    D --> B
```

The source cycles through six simulated vehicles. Passenger counts change when the shuttle stops and vary by route and a cyclical demand signal. Between stops, speed fluctuates and the battery drains in proportion to speed. When battery drops below 18%, the simulator represents a swap to a charged vehicle with the same fleet slot.

| Field | Meaning |
| --- | --- |
| `event_id` | UUID for a single observation |
| `observed_at` | UTC observation timestamp with millisecond precision |
| `vehicle_id` | Shuttle identifier and Kafka key |
| `route` | Route category |
| `stop` | Current stop or next stop while traveling |
| `passengers` | Onboard passenger count |
| `capacity` | Passenger capacity |
| `battery_pct` | Battery charge as a percentage |
| `speed_kph` | Vehicle speed in km/h |

**Kafka key**. The producer keys messages by `vehicle_id` so consecutive events from one shuttle are delivered in order within its partition. The topic has three partitions and one replica on the demo broker.

## Stream processing

Both consumer groups receive the full stream independently. The archive consumer stores all nine input fields as columns in `shuttle_events`. The analytics consumer assigns each event to a UTC minute using its event timestamp, then upserts `route_minute_metrics` by minute and route. The table accumulates the number of observations, the sum of their passenger-to-capacity ratios, and the count at or above 85% occupancy. The dashboard divides each sum or count by the observation count, so it displays the mean occupancy and fraction of crowded readings. The current minute updates as samples arrive. These rates describe shuttle readings, not individual passengers or trips.

Consumers commit offsets after their SQLite transaction succeeds. A replay is harmless: the archive uses the event UUID as a primary key, and analytics records the UUID and updates the aggregate atomically. SQLite uses write-ahead logging so the two writers and the dashboard can share the database in a single deployment.

## Outcome

The dashboard queries SQLite every two seconds. Four metrics summarize archived observations, reporting shuttles, average current occupancy, and event freshness. The three charts show route-minute occupancy and crowding, current occupancy by shuttle, and battery charge by shuttle. A vehicle table shows the newest records.

In a local end-to-end run, SQLite archived 301 observations over 300.4 seconds without manual input. The maximum gap between consecutive observation timestamps was 1.02 seconds. All 18 route-minute aggregates matched a separate recomputation from the archived events.

For the live demo, leave the dashboard open and watch the archive count and event age update. The current minute changes as readings arrive, then a new minute appears without a page reload.

## Hosting

`Dockerfile.hosted` packages the same pipeline for a single Docker web service. Kafka listens only on loopback, and Streamlit listens on the platform's `PORT` (8501 by default). Point the health check at `/_stcore/health`. For a local check of this hosting image:

```sh
docker build -f Dockerfile.hosted -t shuttle-hosted .
docker run --rm --init -p 127.0.0.1:8504:8501 shuttle-hosted
```

Open [localhost:8504](http://localhost:8504). The public demo runs on a Render Free web service. Render wakes the service when a visitor opens the link after idle shutdown. Allow time for the simulator and Kafka to start. Hosted data resets when an ephemeral container is replaced.
