# Real-Time Clickstream Pipeline (Kafka/Redpanda Streaming)

Simulates a clickstream from an e-commerce site, streams events through
Kafka (Redpanda, a lightweight Kafka-API-compatible broker), and computes
real-time metrics using tumbling windows — the same concept used in
Spark Structured Streaming / Flink jobs, implemented here in plain Python
so it's easy to run and understand locally.

```
producer.py (simulated events) --> Redpanda topic --> consumer.py (windowed aggregation) --> CSV / console
```

## Stack
- **Broker:** Redpanda (Kafka API compatible, single container, no Zookeeper)
- **Producer/Consumer:** Python (`kafka-python`)
- **UI:** Redpanda Console (Kafka UI) at `localhost:8081`

## Project structure
```
streaming-pipeline/
├── producer/
│   ├── producer.py        # simulates clickstream events
│   └── requirements.txt
├── consumer/
│   ├── consumer.py        # tumbling-window aggregation
│   └── requirements.txt
└── docker-compose.yml
```

## How to run it in VS Code

### 1. Prerequisites
- Docker Desktop running
- VS Code with the **Docker** and **Python** extensions

### 2. Open the project
```bash
cd streaming-pipeline
code .
```

### 3. Start Redpanda
In the VS Code terminal:
```bash
docker compose up -d
```
This starts:
- Redpanda broker on `localhost:9092`
- Redpanda Console (Kafka UI) on http://localhost:8081 — you can watch
  messages arrive on the `clickstream_events` topic here.

### 4. Set up Python environments
You can use one shared venv for both scripts:
```bash
python -m venv .venv
source .venv/bin/activate        # on Windows: .venv\Scripts\activate
pip install -r producer/requirements.txt -r consumer/requirements.txt
```

### 5. Run producer and consumer side by side
Open **two terminals** in VS Code (split terminal with the icon in the
top-right of the terminal panel, or `` Ctrl+Shift+5 ``):

**Terminal 1 — producer:**
```bash
source .venv/bin/activate
python producer/producer.py
```

**Terminal 2 — consumer:**
```bash
source .venv/bin/activate
python consumer/consumer.py
```

You'll see events being sent in terminal 1, and every 10 seconds terminal 2
prints an aggregated window (event counts per page/event type). Results also
accumulate in `consumer/window_metrics.csv`.

### 6. (Optional) Watch it in Redpanda Console
Open http://localhost:8081 → Topics → `clickstream_events` to see raw
messages flowing through the broker in real time.

### 7. Shut down
```bash
docker compose down
```

## What this project demonstrates
- Event-driven / streaming architecture (producer–broker–consumer)
- Kafka-compatible topic design and message serialization (JSON)
- Windowed stream aggregation (tumbling windows)
- Local, reproducible infra via Docker Compose
- Clean separation of producer and consumer as independent services —
  mirrors how these run as separate deployments in production

## Possible extensions (nice talking points in interviews)
- Swap the hand-rolled windowing for **Spark Structured Streaming** or
  **Faust** for exactly-once semantics and fault tolerance
- Add a schema registry + Avro/Protobuf instead of raw JSON
- Sink aggregated windows into Postgres or a data lake (Parquet on MinIO/S3)
  instead of CSV
- Add sliding windows (not just tumbling) and late-event handling with watermarks
