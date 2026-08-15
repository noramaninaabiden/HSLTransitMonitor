# HSL Real-Time Transit Pipeline

A real-time streaming data pipeline tracking live HSL (Helsinki) public transit vehicles — ingesting a public MQTT feed, processing it through Kafka and Spark Structured Streaming, and serving live results through a FastAPI endpoint with an interactive map.

**Live demo:** (https://hsltransitmonitor.onrender.com/)
*(free tier — first load after inactivity may take 30–60s to wake up)*

<img width="929" height="459" alt="HSLTransitMonitor.gif" src="https://github.com/user-attachments/assets/c09f7037-1727-4fb8-918a-012716c4744d" />

## Architecture

```mermaid
graph LR
    A[HSL MQTT Feed] --> B[Python MQTT Bridge]
    B --> C[Kafka]
    C --> D[Spark Structured Streaming]
    D --> E[(Postgres<br/>bronze / gold / alerts)]
    D --> F[(BigQuery)]
    F --> G[FastAPI]
    G --> H[Live Map]
```

## What it does

- Subscribes to HSL's public real-time vehicle position feed (no auth required)
- Bridges MQTT → Kafka for durable, decoupled ingestion
- Spark Structured Streaming does windowed (1-minute) aggregation per route, with a watermark to bound state
- Writes both raw pings (bronze) and aggregates (gold) to Postgres and BigQuery in parallel
- Flags routes running more than 3 minutes behind schedule into a dedicated alerts table
- Serves current status and vehicle positions through a FastAPI endpoint, visualized on a live Leaflet map

## Tech stack

Python · Kafka (KRaft mode) · Apache Spark (Structured Streaming) · PostgreSQL · BigQuery · FastAPI · Docker Compose · Leaflet.js

## Running it locally

Requires Docker Desktop and a GCP project with a BigQuery dataset.

```
docker compose up -d --build
python mqtt_to_kafka.py          # in its own terminal
docker exec -it spark /opt/spark/bin/spark-submit \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.4.0,org.postgresql:postgresql:42.7.13 \
  /workspace/stream_processor.py
python -m uvicorn api:app --reload --port 8000
```

Then open `http://localhost:8000`.

You'll need a GCP service account with **BigQuery Data Editor** and **BigQuery Job User** roles, saved locally as `gcp-credentials.json` (gitignored).

## Known limitations

- The streaming stack (Kafka/Spark/MQTT bridge) only runs locally — it isn't deployed anywhere 24/7, since that's genuinely expensive infrastructure to keep running continuously. Only the FastAPI read layer is deployed.
- Some vehicle pings arrive without a GPS fix (status-only updates) — handled, but means not every vehicle appears on the map at every refresh.
