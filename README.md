# Industrial IoT Sensor Pipeline

> Built real-time IoT sensor pipeline ingesting 10k+ events/min across 10 simulated
> industrial machines; streaming anomaly detection via Kafka + TimescaleDB with
> automated alerting and live Grafana monitoring.

## Live dashboard

![IoT Sensor Dashboard](dashboard.png)

## Architecture

```
Python Sensor Simulator
(10 machines × 3 sensors × 1 reading/sec)
           │
           ▼
     Kafka topic: sensor-data
           │
           ▼
      consumer.py
    ┌──────┴──────────────────┐
    │                         │
    ▼                         ▼
sensor_readings          anomaly detection
(TimescaleDB hypertable)  (rolling z-score)
                               │
                               ▼
                        anomaly_alerts table
                               │
                               ▼
                     Grafana live dashboard
```

## Why TimescaleDB?

TimescaleDB converts Postgres tables into **hypertables** — they auto-partition by time,
making queries like "last 5 minutes of readings for machine_03" 10-100x faster than
plain Postgres. For industrial sensor data you're *always* querying by time window.
This is the exact database Siemens-style IoT platforms use.

## Anomaly detection method

Rolling window z-score:
- Keep the last 30 readings per machine/sensor
- Compute rolling mean + standard deviation
- If `(current_value - mean) / std > 2.0` → anomaly alert

Statistical methods are preferred over ML here: interpretable, no training data needed,
works from day 1. ML models need labelled fault data that usually doesn't exist.

## Stack
- **Python + NumPy** — sensor simulation + anomaly detection
- **Apache Kafka** — real-time event streaming
- **TimescaleDB** — time-series optimised PostgreSQL
- **Grafana** — live monitoring dashboard
- **Docker** — full stack runs with one command

## How to run

```bash
# 1. Start everything
docker compose up -d

# 2. Terminal 1 — start the sensor simulator
python3 simulator.py

# 3. Terminal 2 — start the consumer + anomaly detector
python3 consumer.py

# 4. Open Grafana: http://localhost:3001 (admin / admin)
#    Add TimescaleDB as PostgreSQL data source on port 5433
```

## Stop everything
```bash
docker compose down
```
