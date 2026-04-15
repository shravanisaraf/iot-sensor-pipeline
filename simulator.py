"""
simulator.py
------------
Simulates 10 industrial machines, each with 3 sensors:
  - temperature  (normal: 65–75 °C)
  - pressure     (normal: 105–115 PSI)
  - vibration    (normal: 0.2–0.4 mm/s)

Every second, each machine sends a reading for each sensor to Kafka.
Occasionally (1 in 40 readings) a machine "misbehaves" — a spike is injected
to simulate a real fault. This is what the anomaly detector catches.
"""

import json
import time
import random
import numpy as np
from kafka import KafkaProducer

# ── Config ────────────────────────────────────────────────────────────────────
KAFKA_BROKER   = "localhost:9093"
TOPIC          = "sensor-data"
NUM_MACHINES   = 10
INTERVAL_SECS  = 1   # send readings every second
ANOMALY_CHANCE = 0.025  # 2.5% chance of a spike on any given reading
# ─────────────────────────────────────────────────────────────────────────────

# Normal operating ranges per sensor
SENSOR_CONFIG = {
    "temperature": {"mean": 70.0,  "std": 3.0,  "spike_multiplier": 3.0},
    "pressure":    {"mean": 110.0, "std": 2.5,  "spike_multiplier": 2.5},
    "vibration":   {"mean": 0.3,   "std": 0.05, "spike_multiplier": 4.0},
}

MACHINES = [f"machine_{i:02d}" for i in range(1, NUM_MACHINES + 1)]
# → ["machine_01", "machine_02", ..., "machine_10"]


def generate_reading(sensor: str, is_anomaly: bool) -> float:
    """Generate a single sensor reading — normal or spiked."""
    cfg = SENSOR_CONFIG[sensor]
    value = np.random.normal(cfg["mean"], cfg["std"])

    if is_anomaly:
        # Spike upward by 3-4x the standard deviation
        spike = cfg["std"] * cfg["spike_multiplier"] * random.uniform(2.5, 4.0)
        value += spike

    return round(float(value), 4)


def main():
    print("Starting sensor simulator — connecting to Kafka...")

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Connected! Simulating {NUM_MACHINES} machines. Press Ctrl+C to stop.\n")

    tick = 0
    while True:
        tick += 1
        anomaly_count = 0

        for machine in MACHINES:
            for sensor in SENSOR_CONFIG:
                is_anomaly = random.random() < ANOMALY_CHANCE

                message = {
                    "machine_id": machine,
                    "sensor":     sensor,
                    "value":      generate_reading(sensor, is_anomaly),
                    "is_anomaly": is_anomaly,  # ground truth label (for testing)
                }

                producer.send(TOPIC, value=message)

                if is_anomaly:
                    anomaly_count += 1
                    print(f"  ⚠️  ANOMALY  {machine}  {sensor:<12}  {message['value']}")

        producer.flush()

        # Print a summary line every 10 ticks so output isn't overwhelming
        if tick % 10 == 0:
            print(f"  tick {tick:>5}  |  {NUM_MACHINES * len(SENSOR_CONFIG)} readings sent  |  {anomaly_count} anomalies this tick")

        time.sleep(INTERVAL_SECS)


if __name__ == "__main__":
    main()
