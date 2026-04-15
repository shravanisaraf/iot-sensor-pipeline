"""
consumer.py
-----------
Reads sensor events from Kafka and does two things:
  1. Writes every reading to TimescaleDB (sensor_readings table)
  2. Runs anomaly detection — if a reading is more than 2 standard deviations
     above the rolling average, it writes an alert to the anomaly_alerts table

Anomaly detection method: rolling window z-score
  - Keep the last WINDOW_SIZE readings per (machine, sensor)
  - Compute mean + std of that window
  - If current value > mean + (THRESHOLD * std) → anomaly
"""

import json
import psycopg2
from collections import deque
from kafka import KafkaConsumer
import numpy as np

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BROKER  = "localhost:9093"
TOPIC         = "sensor-data"

DB_CONFIG = {
    "host":     "localhost",
    "port":     5433,          # TimescaleDB runs on 5433 (not 5432 — that's Project 1)
    "dbname":   "iot_db",
    "user":     "iot",
    "password": "iot123",
}

WINDOW_SIZE = 30    # look at last 30 readings to compute rolling stats
THRESHOLD   = 2.0   # flag if reading is >2 standard deviations above the mean
# ─────────────────────────────────────────────────────────────────────────────

INSERT_READING = """
    INSERT INTO sensor_readings (machine_id, sensor, value)
    VALUES (%s, %s, %s)
"""

INSERT_ALERT = """
    INSERT INTO anomaly_alerts (machine_id, sensor, value, mean, std_dev, deviation)
    VALUES (%s, %s, %s, %s, %s, %s)
"""


def main():
    print("Starting consumer — connecting to Kafka and TimescaleDB...")

    conn   = psycopg2.connect(**DB_CONFIG)
    cursor = conn.cursor()
    print("TimescaleDB connected.")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="latest",   # only process new messages (not historical backlog)
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )
    print(f"Kafka connected — listening on '{TOPIC}'. Press Ctrl+C to stop.\n")

    # Rolling window: stores last WINDOW_SIZE values per (machine_id, sensor)
    # deque automatically drops oldest values when it hits maxlen
    windows: dict[tuple, deque] = {}

    total_readings = 0
    total_alerts   = 0

    for message in consumer:
        data       = message.value
        machine_id = data["machine_id"]
        sensor     = data["sensor"]
        value      = data["value"]

        # 1. Save reading to TimescaleDB
        cursor.execute(INSERT_READING, (machine_id, sensor, value))

        # 2. Update rolling window
        key = (machine_id, sensor)
        if key not in windows:
            windows[key] = deque(maxlen=WINDOW_SIZE)
        windows[key].append(value)

        # 3. Run anomaly detection (only once we have enough data in the window)
        if len(windows[key]) >= WINDOW_SIZE:
            arr    = np.array(windows[key])
            mean   = float(np.mean(arr))
            std    = float(np.std(arr))

            if std > 0:  # avoid division by zero on startup
                deviation = (value - mean) / std

                if deviation > THRESHOLD:
                    cursor.execute(INSERT_ALERT, (
                        machine_id, sensor, value,
                        round(mean, 4), round(std, 4), round(deviation, 4)
                    ))
                    total_alerts += 1
                    print(f"  🚨 ALERT  {machine_id}  {sensor:<12}  "
                          f"value={value:.3f}  mean={mean:.3f}  "
                          f"deviation={deviation:.1f}σ")

        conn.commit()
        total_readings += 1

        if total_readings % 100 == 0:
            print(f"  [{total_readings} readings saved  |  {total_alerts} alerts fired]")


if __name__ == "__main__":
    main()
